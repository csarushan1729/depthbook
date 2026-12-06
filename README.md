**Name:** Shreehitha Arushan Cheekoti
**Email:** *csarushan1729@gmail.com*

# depthbook: a low-latency Binance order book in Rust

A component that consumes Binance's spot depth stream (REST snapshot + `depthUpdate`
diffs), keeps every level of both sides in price order with O(1) best bid/ask, and is
optimised for latency and memory. The core library has **no dependencies**. Every
instruction on the hot path is code in this repo.

| | all measured on my laptop (Intel Core i5-1235U), on Windows 11 and on Linux (Ubuntu under WSL2), pinned to one performance core; see [§9](#9-reproducing-the-numbers) |
|---|---|
| **Book update** | **10–26 ns per price level** at every book size from 10 to 100,000 levels per side, dense or sparse price grid, and under adversarial access, on both OSes; p99 per message ≤ 0.95 µs. |
| **Full pipeline** | JSON text → parse → sequence checks → book: **~430–500 ns per message** (p99 ~0.9–1.0 µs), about **2.0–2.3 M messages/s on one core**. |
| **Allocations** | Zero heap allocations per message while updates stay inside the ladder's window (proved by a test with a counting allocator on a 2,000-level book). New levels deep in the B-tree tail occasionally allocate: ~7–10 allocations per 1,000 messages on sparse 5k–20k books. |
| **How it was chosen** | 7 data structures (9 configurations) × 13 workloads, measured for throughput, latency percentiles, exact heap, resident memory and allocations ([§4](#4-how-i-compared-and-chose-the-data-structure)). |
| **Real data** | Live sessions on BTCUSDT (10 min, sparse price grid) and ETHUSDT (5 min, dense grid): **8,989 of 8,989 comparable checks matched Binance's own top-20 book exactly**, with 0 gaps and 0 resyncs. Replaying those feeds, the chosen store is **2.0–2.6× faster on average than `BTreeMap` and the best sorted vector**, and faster at every percentile ([§4.7](#47-checking-the-choice-against-real-data-btcusdt-and-ethusdt)). |
| **Correctness** | 35 tests: every structure checked against an oracle after **every single operation**, the sync protocol under a simulated lossy network, and parsers fuzzed against reference implementations. The live client also continuously cross-checks the book against Binance's own top-20 stream ([§5](#5-correctness)). |

---

## Contents

1. [Quick start](#1-quick-start)
2. [Architecture](#2-architecture)
3. [The problem, precisely](#3-the-problem-precisely)
4. [How I compared and chose the data structure](#4-how-i-compared-and-chose-the-data-structure) ← the main write-up
5. [Correctness](#5-correctness)
6. [Parsing and number representation](#6-parsing-and-number-representation)
7. [The Binance sync protocol](#7-the-binance-sync-protocol)
8. [Live client (bonus)](#8-live-client-bonus)
9. [Reproducing the numbers](#9-reproducing-the-numbers)
10. [Limitations and what I would do next](#10-limitations-and-what-i-would-do-next)
11. [Repository layout](#11-repository-layout) · [References](#references)

---

## 1. Quick start

Requires a recent stable Rust (developed and tested on 1.97, the current release at the
time of writing). The core library, tests and benchmarks build **offline**.

```bash
cargo test --release                              # 35 tests (≈5 s)

cargo run --release -p bench                      # full suite: stores, pipeline, recentre, memory (≈10–15 min)
cargo run --release -p bench -- --quick           # same, 10× fewer messages (≈1 min)
cargo run --release -p bench -- stores sparse     # only scenarios whose name contains "sparse"
cargo run --release -p bench -- pipeline          # number parsing, JSON parsing, end-to-end
cargo run --release -p bench -- memory            # heap vs resident memory per structure
cargo run --release -p bench -- recentre          # worst-case window recentre cost
cargo run --release -p bench -- stores --csv out  # also write out/stores.csv

# For steadier numbers, pin to one core (Linux and Windows):  cargo run --release -p bench -- --pin 2

# Live (bonus, needs network; Binance blocks some regions, e.g. the US)
cd crates/live && cargo run --release -- --symbol BTCUSDT --duration 600 --record btc.capture
cd ../.. && cargo run --release -p bench -- replay  crates/live/btc.capture   # audit + latency on real data
             cargo run --release -p bench -- profile crates/live/btc.capture  # where real updates land
# No network? Replay the captures in bench-results/real-data/ (§4.7), or generate a synthetic one:
cargo run --release -p bench -- make-capture syn.capture && cargo run --release -p bench -- replay syn.capture
```

Full benchmark output from my laptop:
[`bench-results/RESULTS-windows.md`](bench-results/RESULTS-windows.md) and
[`bench-results/RESULTS-linux.md`](bench-results/RESULTS-linux.md) (raw data:
[`bench-results/stores-linux.csv`](bench-results/stores-linux.csv)).

---

## 2. Architecture

```
  Binance WS, one combined stream                    REST GET /api/v3/depth
  ├── btcusdt@depth@100ms    (diffs)                        │
  └── btcusdt@depth20@100ms  (top-20, for auditing)         │
             │ text frame                                   │ snapshot
             ▼                                              ▼
   ┌──────────────────────────────────────────────────────────────────┐
   │ Parser            zero-alloc, field-order independent, SWAR      │  parse.rs, fixed.rs
   │   "96123.45000000" ──► 9_612_345 (integer ticks, never f64)      │
   └──────────────┬───────────────────────────────────┬───────────────┘
                  ▼ DepthMsg (reused buffers)         ▼ depth20 partial
   ┌─────────────────────────────────┐     ┌────────────────────────────┐
   │ BookSync   sans-IO state machine│     │ Auditor   compares our top │  sync.rs, audit.rs
   │ buffer → snapshot → replay →    │────►│ 20 with Binance's whenever │
   │ live; gap ⇒ discard + resync    │     │ update ids coincide        │
   └──────────────┬──────────────────┘     └────────────────────────────┘
                  ▼
   ┌──────────────────────────────────────────────────────────────────┐
   │ OrderBook<S: LevelStore>    bids: S  key = !price                │  lib.rs
   │                             asks: S  key =  price                │
   │ S = Ladder<16, BTreeStore>:  64k-tick dense window + bitmap      │  store/ladder.rs
   │                              + B-tree for levels beyond it       │
   └──────────────────────────────────────────────────────────────────┘
```

Three design choices shape everything else:

- **One trait, many stores.** `LevelStore` is one side of the book as an ordered map
  `key → qty`. Six store types sit behind it (seven structures, counting the ladder's
  two overflow choices), and every test and benchmark is
  generic over it. That makes the comparison in §4 cheap and fair, and swapping the
  production store is a one-line change (`DefaultStore` in `lib.rs`).
- **Key normalisation.** Each store sees keys where *the smallest key is the best
  price*. Asks use `key = price`; bids use `key = !price`, since bitwise NOT reverses
  unsigned order. So each structure is written once, with no `if side == Bid`
  branches, and both sides run identical machine code.
- **Sans-IO protocol.** The Binance sync logic (`BookSync`) never touches the network.
  It consumes events and snapshots and returns what to do next (`NeedSnapshot(reason)`,
  `Applied`, …). The live client, the replay tool and the tests all drive the same
  code, so every unhappy path is unit-tested.

---

## 3. The problem, precisely

From the brief and Binance's spec, "correct" means:

1. **Absolute quantities.** A diff level `[price, qty]` *sets* the quantity. `qty = 0`
   removes the level, and removing a level that doesn't exist is allowed and is a no-op.
2. **Order.** Bids strictly descending, asks strictly ascending, no zero quantities.
3. **Best price.** O(1) access to the best bid and best ask at all times.
4. **Sequencing.** Events apply only on top of a snapshot they continue, in order,
   without gaps. Anything else must be detected and recovered from (§7).

And "fast" means both **latency** (per message, including tails) and **memory**,
across **different book sizes**.

What actually determines the best data structure is not in the brief: it's the shape
of the order flow. Three properties matter:

| property | why it matters | how I handle it |
|---|---|---|
| **Locality.** How far from the best price do updates land? | Search and shift costs of sorted arrays scale with that distance `d`, not with book size `n`. | Generator knob `top_bias`; adversarial "uniform-access" scenario; `bench profile` measures it on real captures. Real BTCUSDT and ETHUSDT turned out to be much *less* concentrated than I first assumed ([§4.7](#47-checking-the-choice-against-real-data-btcusdt-and-ethusdt)). |
| **Grid density.** How many ticks between adjacent levels? | Decides whether a tick-indexed array is compact or mostly empty. BTCUSDT has a $0.01 tick at a price of ~$45,000, so its book is **sparse** on the tick grid (measured: 23 ticks between adjacent levels, §4.7). | Dense (every tick filled) vs sparse (1–40 ticks apart) scenarios. |
| **Depth.** How many levels per side? | The live client requests 5,000-level snapshots, and diffs add levels beyond them, so a long-running book keeps growing. | Sizes 10 → 100,000 per side. |

---

## 4. How I compared and chose the data structure

### 4.1 Candidates, and what I expected of each *before* measuring

`n` = levels on the side, `d` = number of levels better than the one being updated.

| store | layout | find | insert / delete | expectation |
|---|---|---|---|---|
| `btree` | `std::collections::BTreeMap` | O(log n) | O(log n), may allocate | Solid baseline, pointer chasing, allocations on insert. Also the **test oracle**. |
| `vec-best-first` | sorted `Vec<(key,qty)>`, best at **index 0** | binary O(log n) | memmove of everything *after*: **O(n − d)** | The layout most people write first. Since most updates are near the top, almost every insert/delete shifts nearly the whole book. Expected to lose badly. |
| `vec-binary` | sorted `Vec`, best at the **end** | binary O(log n) | memmove of the *better* levels: **O(d)** | Same data, flipped: near-top updates shift only a few elements. |
| `vec-gallop` | as above | **galloping from the end**: O(log d) | O(d) | Search cost depends on distance from the top, not on book size. |
| `soa-scan-gallop` | keys and qtys in **separate** arrays | branchless scan of top 8 keys (one cache line), then gallop | O(d) on two arrays | Searches touch only keys (8 per line instead of 4); no branch mispredictions near the top. |
| `ladder-W` | **dense array indexed by tick** over a `W`-tick window + 3-level bitmap; sorted vec beyond the window | `slot = key − base`: **O(1)** | O(1); best = 3 × `tzcnt` | Ideal while levels fit in the window; memory is O(W), not O(n). Weak spot: levels outside the window. |
| `ladder-W+btree` | same, with a **B-tree** for levels beyond the window | O(1) near the top, O(log n) deep | O(1) / O(log n) | The hybrid: O(1) where the activity is, no large memmoves anywhere. |

The ladder in detail (`store/ladder.rs`): `qty[slot]` holds quantities. Bitmap `l0` has
one bit per slot, `l1` one bit per non-empty `l0` word, `l2` one bit per non-empty
`l1` word. So the best level is three `trailing_zeros` instructions, and ordered
iteration skips empty regions 64 or 4,096 slots at a time. The window is anchored a
quarter-window in front of the best price. It is *recentred* (rare, cost measured in §4.8) when a
better price arrives above the window, or when the best drifts past 3/4 of it. That
W/2 hysteresis band stops thrashing when the price oscillates.

### 4.2 Methodology

- **Workloads** (`gen.rs`): a deterministic generator keeps its own model of the book
  and emits a valid Binance-style snapshot plus diff stream. It never crosses the book,
  uses each price at most once per side per event, keeps ids contiguous, and averages
  ~10 levels per event. Ranks of touched levels: 80% from the top few (exponential,
  mean 3), 15% uniform in the top 200, 5% uniform over the whole book. *This
  locality mix was my assumption; §4.7 checks it against real data, and the real
  feed is less concentrated, with ~70 levels per event.* **13 scenarios**:
  6 book sizes (10 … 100k levels/side) × {dense: every tick occupied, sparse: 1–40
  ticks apart}, plus **uniform-access** (every rank equally likely), where locality
  can't be exploited.
- **Throughput:** pre-parsed messages applied in a tight loop; median of 3 runs. A
  2-second budget per run stops pathological stores early (marked in the raw output).
- **Latency:** `rdtsc` around every message, with frequency calibrated against
  `Instant` and the measured read overhead subtracted. I report p50/p99/p99.9/max.
  `Instant::now()` goes through the OS clock, which is heavier to wrap around ~100 ns events.
- **Memory:** a counting global allocator gives *exact* heap bytes (not `size_of`
  estimates), plus resident memory (RSS on Linux, working set on Windows) measured in a
  **fresh process per row**. Sequential in-process RSS measurement gave zeros, because
  freed pages get reused; that's how I caught it.
- **Allocations** counted during the timed loop.
- Same input bytes for every store; `black_box` against dead-code elimination; one thread.

### 4.3 Results

Tables below are from Windows 11 on my laptop, pinned to a performance core. The Linux
run on the same laptop ([`RESULTS-linux.md`](bench-results/RESULTS-linux.md)) shows the
same picture, with most numbers within about ±15%: the ladder variants lead every
scenario (their order among themselves on small books is within noise), and only the
hybrid stays fast on deep sparse books. Full tables (including
p50/p99.9/max, heap, allocations and snapshot-load time) are in
[`RESULTS-windows.md`](bench-results/RESULTS-windows.md). **Bold** = best in column.

**ns per level update, dense grid**

| store | dense 10 | dense 100 | dense 1000 | dense 5000 | dense 20000 | dense 100000 |
|---|---:|---:|---:|---:|---:|---:|
| btree | 35.6 | 39.3 | 41.7 | 43.3 | 50.0 | 55.2 |
| vec-best-first | 19.0 | 29.5 | 96.0 | 673 | 2,834¹ | 50,076¹ |
| vec-binary | 18.3 | 24.7 | 33.8 | 55.0 | 123 | 932 |
| vec-gallop | 22.6 | 30.3 | 30.3 | 47.2 | 120 | 884 |
| soa-scan-gallop | 21.7 | 28.9 | 31.5 | 52.6 | 122 | 880 |
| ladder-4k | 10.2 | 11.6 | **9.7** | 14.6 | 75.8 | 794 |
| ladder-64k | 10.0 | **10.5** | 9.8 | 10.9 | 10.5 | 158 |
| ladder-16k+btree | 10.0 | 10.8 | 9.8 | 10.1 | 12.4 | 22.6 |
| ladder-64k+btree | **9.7** | 10.8 | 10.4 | **10.0** | **10.3** | **17.1** |

**ns per level update, sparse grid, and uniform access**

| store | sparse 10 | sparse 100 | sparse 1000 | sparse 5000 | sparse 20000 | sparse 100000 | uniform-access 5000 |
|---|---:|---:|---:|---:|---:|---:|---:|
| btree | 40.1 | 41.5 | 49.5 | 53.1 | 58.1 | 71.0 | 97.8 |
| vec-best-first | 21.7 | 32.6 | 141 | 770 | 3,146¹ | 50,116¹ | 390 |
| vec-binary | 20.2 | 26.9 | 47.5 | 62.2 | 170 | 1,093 | 418 |
| vec-gallop | 24.3 | 28.9 | 39.5 | 52.8 | 136 | 1,083 | 396 |
| soa-scan-gallop | 25.4 | 33.4 | 46.6 | 59.0 | 138 | 1,089 | 418 |
| ladder-4k | 11.7 | 11.4 | 14.1 | 34.1 | 110 | 1,063 | 341 |
| ladder-64k | 11.2 | 11.3 | 12.5 | 18.0 | 90.0 | 982 | **11.0** |
| ladder-16k+btree | 10.9 | 11.0 | 13.3 | 15.8 | 17.6 | **22.7** | 52.4 |
| ladder-64k+btree | **10.7** | **10.6** | **11.8** | **13.8** | **16.8** | 23.1 | **11.0** |

**p99 latency per message (ns), sparse grid, and uniform access**

| store | sparse 10 | sparse 100 | sparse 1000 | sparse 5000 | sparse 20000 | sparse 100000 | uniform-access 5000 |
|---|---:|---:|---:|---:|---:|---:|---:|
| btree | 843 | 948 | 1,100 | 1,121 | 1,280 | 1,713 | 2,026 |
| vec-best-first | 493 | 750 | 3,135 | 17,897 | 73,734¹ | 1,305,867¹ | 11,839 |
| vec-binary | 479 | 643 | 1,143 | 2,564 | 9,486 | 88,220 | 12,035 |
| vec-gallop | 575 | 655 | 981 | 2,453 | 8,973 | 88,728 | 12,057 |
| soa-scan-gallop | 545 | 767 | 1,175 | 3,018 | 8,946 | 93,440 | 13,791 |
| ladder-4k | 282 | 291 | 425 | 2,021 | 8,196 | 87,000 | 9,716 |
| ladder-64k | 268 | 294 | 321 | 830 | 6,992 | 84,216 | **350** |
| ladder-16k+btree | 272 | 290 | 366 | 489 | 575 | **820** | 1,423 |
| ladder-64k+btree | **267** | **276** | **305** | **449** | **562** | 834 | 357 |

¹ Ran out of its 2 s budget partway through (10–73% of the messages; see the raw output).

**Memory** after snapshot + 20k updates, both sides (each row in a fresh process)

| store | depth | grid | heap KiB (allocated) | resident KiB, Linux | resident KiB, Windows | heap bytes / level |
|---|---:|---|---:|---:|---:|---:|
| btree | 5000 | sparse | 320 | 500 | 304 | 32.7 |
| soa-scan-gallop | 5000 | sparse | 312 | 392 | 188 | 32.0 |
| ladder-64k+btree | 5000 | dense | 1196 | 340 | 1116 | 122.5 |
| ladder-64k+btree | 5000 | sparse | 1342 | 1148 | 1232 | 137.5 |
| ladder-16k+btree | 5000 | sparse | 668 | 736 | 552 | 68.4 |
| btree | 100000 | sparse | 6696 | 8844 | 7552 | 34.3 |
| soa-scan-gallop | 100000 | sparse | 6250 | 6336 | 3248 | 32.0 |
| ladder-64k+btree | 100000 | sparse | 10669 | 11240 | 11460 | 54.6 |

Heap bytes are exact (counting allocator). Resident memory is the change in RSS (Linux)
or working set (Windows) and includes allocator and page-granularity overhead, so it can
exceed the heap figure for small structures.

### 4.4 What the numbers say

1. **Orientation matters more than the search algorithm.** The same sorted vector with
   the best level at the front instead of the back is **~12× slower at 5k levels and
   ~20× slower at 20k**. With best-first, nearly every update near the top shifts the
   whole book. This is the cheapest big win in the project, and it's a one-line
   decision.
2. **Galloping and SoA help, but only a little.** `vec-binary`, `vec-gallop` and
   `soa-scan-gallop` are within ~25% of each other, and which one wins varies by
   scenario. The vector family's real cost is the **5% tail of deep inserts/deletes**:
   a memmove of thousands of elements, which dominates the mean and creates the
   2–90 µs p99s. Making the *search* cleverer doesn't touch that.
3. **`BTreeMap` is the most predictable non-ladder option**: a flat ~35–70 ns at every
   size, with a good p99. But it is never fastest, and it **allocates ~270–740 times per
   1,000 messages** (node splits and merges), which shows up in tail latency on a
   busy system.
4. **The ladder is ~2–4× faster than everything else when levels fit in its window**
   (10–15 ns/level, constant in book size). It **collapses when they don't**: sparse
   100k levels span ~2M ticks, most levels land in the sorted-vector overflow, and
   it's back to O(d) memmoves (982 ns/level, 84 µs p99).
5. **The hybrid fixes exactly that failure mode.** Use the ladder for the window
   around the touch, where the activity is, and a B-tree for the deep tail, where
   updates are rare and must not cost a memmove. **Best or within ~7% of best in all 13
   scenarios, p99 ≤ 834 ns everywhere**, including adversarial uniform access (Linux:
   p99 ≤ 946 ns).
6. **Window size** (16k vs 64k ticks) only matters when activity spreads beyond the
   smaller window: uniform access, 52 vs 11 ns/level. 64k ticks = $655 for BTCUSDT.
   On the real BTC feed the difference shows up as recentres (§4.7).

### 4.5 Decision and trade-offs

**`DefaultStore = Ladder<16, BTreeStore>`**: a 64k-tick window, B-tree overflow.

The cost is **memory**. The window is allocated up front: 2 × 512 KiB for quantities
plus 16 KiB of bitmaps, whatever the book size. I think that's the right trade here,
for three reasons:

- **On Linux, a dense book leaves most of it non-resident.** The allocation comes from
  `mmap` zero pages, so only 4 KiB pages that ever held a level take physical memory:
  340 KiB resident of 1,196 KiB allocated on a dense 5k book. A sparse book spreads its
  levels over most of the window's pages (1,148 of 1,342 KiB resident on a sparse 5k
  book), and Windows counts the whole window in the working set either way (1,116 of
  1,196 KiB dense). So for BTC-like books the honest figure is the full ~1.2 MB.
- **The hot part is tiny.** The bitmaps (16 KiB) and the slots around the best price
  stay in L1/L2, and the whole structure fits in a typical L2.
- **It scales with the book.** At 100k levels the hybrid costs ~55 B/level against
  ~33 B/level for the leanest structures, while its p99 is ~100× better than the
  compact vector stores' and 1.5–2× better than the B-tree's.

If memory were the binding constraint, the same code supports `Ladder<14, BTreeStore>`
(a quarter of the window; within ~30% of the 64k version in the synthetic matrix
except under uniform access, but it recentres often on real BTC data, §4.7), or
`SoaGallopStore`: 16 bytes of data per level, the floor for a 64-bit price and a
64-bit quantity (32 B measured, the rest is `Vec` growth headroom). That one only
competes when updates are concentrated near the top, which real order flow is not
(2.6× slower than the hybrid on BTC, §4.7). Either is a one-line change in `lib.rs`.

### 4.6 Things I tried that did not work (kept as negative results)

- **Inline small-shift insert/remove** for the vector stores, instead of
  `Vec::insert`'s `memmove` call: no measurable change. The memmove *call* isn't the
  cost; the deep shifts are. Reverted.
- **Ladder with a sorted-vector overflow** (`ladder-4k`, `ladder-64k` in the tables):
  great until the book outgrows the window, then as bad as a plain vector. That's what
  led to the hybrid.
- **SoA + branchless top-8 scan** over plain galloping: no consistent gain on my laptop
  (about 5% better on the smallest books, up to ~12% worse at 5k levels). The extra array to shift on
  every insert cancels what the cheaper search saves. It is kept as the compact-memory
  reference (16 bytes of data per level), not because it's fast.

### 4.7 Checking the choice against real data (BTCUSDT and ETHUSDT)

The synthetic matrix rests on an assumption about locality, so I tested it. I
recorded the live feeds with `live --record`, then ran `bench profile` and
`bench replay` on the captures. Raw outputs and the compressed captures themselves
(recorded by me on 5 December 2026 from Binance's public spot streams) are in
[`bench-results/real-data/`](bench-results/real-data/), so these results can be
re-run without recording new data:

```bash
tar -xzf bench-results/real-data/btcusdt-capture.tar.gz -C bench-results/real-data
cargo run --release -p bench -- replay  bench-results/real-data/btc.capture
cargo run --release -p bench -- profile bench-results/real-data/btc.capture
# same for ethusdt-capture.tar.gz -> eth.capture
```

The two symbols happen to cover both grid regimes of the synthetic matrix:

| | BTCUSDT | ETHUSDT |
|---|---:|---:|
| session | 10 min, 5,994 diff events | 5 min, 2,995 diff events |
| levels per side | ~5,200 | ~5,000 |
| tick gap between adjacent top-100 levels | **23.4 ticks (sparse)** | **1.4 ticks (dense)** |
| levels per event (mean / max) | 70 / 781 | 40 / 426 |
| inserts / updates / deletes / deletes of absent levels | 37 / 16 / 36 / 11 % | 16 / 63 / 16 / 4 % |

"Deletes of absent levels" are the case Binance's docs warn about. They are handled as
no-ops.

**Where real updates land** (cumulative share of level updates):

| within … of the best | BTC: levels | BTC: ticks | ETH: levels | ETH: ticks |
|---|---:|---:|---:|---:|
| 0 (the best itself) | 6.3% | 5.4% | 6.3% | 5.8% |
| 6 | 18.4% | 6.2% | 21.5% | 15.5% |
| 62 | 63.6% | 8.0% | 72.0% | 67.5% |
| 510 | 93.6% | 31.1% | 97.3% | 94.7% |
| 4,094 | 97.1% | 80.6% | 99.4% | 98.6% |
| 16,382 (16k window) | 100% | 93.5% | 100% | 99.4% |
| 65,534 (64k window) | 100% | **95.0%** | 100% | **99.9%** |

**What this changes.** My synthetic workload puts ~64% of updates in the top 7 levels
(measured by running `bench profile` on a synthetic capture). In reality it's **18–22%**, and about half land deeper than 20–30 levels. That is
the worst case for the sorted-vector stores (cost grows with depth `d`) and irrelevant
to the ladder (O(1) anywhere in its window). On BTC, 95% of updates fall inside the
64k-tick window and the other 5% go to the B-tree, where they cost O(log n) instead of
a memmove. On ETH, 99.9% fall inside the window.

**Replay of the real captures** (parse + sync + apply per diff event, back to back;
laptop: Intel Core i5-1235U, Windows 11, pinned to one performance core):

| store | BTC mean | BTC p50 | BTC p99 | BTC p99.9 | ETH mean | ETH p50 | ETH p99 | ETH p99.9 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **ladder-64k+btree** (chosen) | **3.1 µs** | **2.0 µs** | **15.8 µs** | **30.5 µs** | **1.5 µs** | **1.1 µs** | **6.9 µs** | **12.7 µs** |
| ladder-16k+btree | 3.9 µs | 2.2 µs | 19.3 µs | 105.9 µs | 1.5 µs | 1.1 µs | 7.3 µs | 14.6 µs |
| btree | 6.7 µs | 4.2 µs | 35.0 µs | 60.2 µs | 3.4 µs | 2.2 µs | 17.9 µs | 34.8 µs |
| soa-scan-gallop | 8.1 µs | 5.5 µs | 40.9 µs | 80.9 µs | 3.0 µs | 2.0 µs | 17.8 µs | 41.6 µs |

Every store matched Binance's top-20 on every comparable event in both replays
(5,994/5,994 and 2,995/2,995).

- **The hybrid wins on real data, on both grid types:** on mean latency it is 2.2×
  faster than the B-tree and 2.6× faster than the best vector on BTC, and 2.3× and
  2.0× on ETH, and it is faster at every percentile. The real feeds widened the gap
  compared with the synthetic workload, where the same comparison (end to end,
  including parsing: §6's pipeline benchmark) gives ~1.7–1.9× on the same laptop.
- **Real data settles the window size.** On BTC the 16k window (≈ $164) **recentred 12
  times** in 10 minutes, and its tail is 3.5× worse (p99.9 106 µs, max 1.1 ms). The 64k
  window (≈ $655) **never recentred**. On ETH neither recentred, since its activity is
  much closer to the touch in ticks. So 64k stays the default: the extra 768 KiB buys
  freedom from recentres on BTC-like markets.

**Live vs replay latency.** In the live sessions the same work measured ~12–14 µs at
p50, against 1–2 µs in replay. The difference is not the book. Live, only ~10 events
arrive per second, so between events the CPU drops to a low-power state and other
processes evict the book from cache, and each event starts cold. Replay runs the same
events back to back, warm. A production feed handler avoids this by pinning a core and
busy-polling instead of sleeping (see §10).

### 4.8 Worst case: the window recentre

Apart from O(log n) updates in the B-tree tail, the ladder has one operation that can
touch many levels at once: re-anchoring its window when the price moves far enough (a
new best above the window, or the best drifting past 3/4 of it). `bench recentre` forces the worst case, a new best one full window above the old
one on a full book, and times it.

My first version rebuilt the whole book on every recentre, including the deep levels
in the B-tree that don't move, so its cost grew with the size of the entire book
(milliseconds at 100k levels). I rewrote it so only levels that cross the window
boundary move (`Ladder::recenter`). Measured on the final code:

| book (levels per side) | grid | Windows | Linux |
|---:|---|---:|---:|
| 1,000 | sparse | 24 µs | 18 µs |
| 5,000 | sparse | 77 µs | 45 µs |
| 5,000 | dense | 155 µs | 91 µs |
| 100,000 | sparse | 119 µs | 51 µs |

(ladder-64k+btree, p50 of 25 runs.) The cost no longer grows with the depth of the
book: a 100k-level book costs about 50–120 µs, in the same range as a 5k one, not
milliseconds. What remains is re-slotting
the levels already inside the window, which is why the dense book is the worst case:
all 5,000 of its levels are in the window. A circular window (index = key mod W) would
remove that too (§10). How often it happens: with the 64k window, BTCUSDT's best price has
to improve by about $164 (W/4 ticks) or worsen by about $328 (W/2) from where the window
was last anchored; the 16k window needs only $41 or $82. In the real sessions (§4.7) the
64k window recentred **0 times** on BTC and ETH, while the 16k window recentred 12
times in 10 minutes on BTC.

---

## 5. Correctness

`cargo test --release` runs **35 tests** (`crates/depthbook/tests/` and unit tests in
each module):

| suite | what it proves |
|---|---|
| `differential.rs` · **chaos** | 40 seeds × 3,000 random `set`s per store, covering removals of absent levels, sudden jumps across the key space, keys near 0 and near `u64::MAX`. After **every** operation: return value, length, best and point lookup equal the `BTreeMap` oracle's. Full contents compared periodically. Includes ladders with tiny windows (64 ticks) that recentre constantly. |
| `differential.rs` · **realistic** | Generated workloads (dense/sparse, up to 5k levels) through `OrderBook`. Best bid/ask compared after every event, invariants checked periodically. The final book must equal the **generator's own independent model**, so the oracle is itself checked. |
| `differential.rs` · **load** | Snapshot loading with unsorted input, duplicates and zeros has exactly the semantics of sequential updates. |
| `sync.rs` | Every path through the protocol: buffered start, snapshot too old, snapshot exactly one id before the first event, an event straddling the snapshot id, gap while live, gap inside the buffer, duplicates, reordering, a late stale snapshot, a crossed book. Plus a **randomised lossy-network simulation**: 25 seeds of drops, duplicates, reorders and stale snapshots. Whenever the sync says the book is live, it must equal the oracle state at that exact update id. And a full JSON → parse → sync → book run. |
| `zero_alloc.rs` | A counting allocator proves the steady-state hot path (parse + sync + apply) performs **zero** heap allocations for the ladder, hybrid and vector stores. It also documents that `BTreeMap` does allocate. |
| unit tests | Decimal parser edge cases and overflow at `u64::MAX`. **The SWAR fast path checked against the scalar parser on 400k random and corrupted inputs.** JSON parser: field order, unknown fields, combined-stream wrapper, the brief's own samples, every quote position relative to the 8-byte scan. Search helpers checked exhaustively against linear scan. The generator never crosses the book and keeps its target depth. |

**Bugs the tests caught during development** (also in `AI_USAGE.md`): bulk-load
semantics disagreeing with sequential updates for `[(p,5),(p,0)]`; a ladder underflow
when a removal recentred the window mid-load; and a generator bias that slowly
shrank "depth = 2,000" books to ~1,100 levels, which would have mislabelled every
benchmark.

**Live verification.** On real data, the live client subscribes to Binance's
`@depth20@100ms` stream on the same connection. Whenever our book's update id equals
the partial book's `lastUpdateId`, the top 20 levels of both sides must match exactly
(`audit.rs`). This turns "I believe it's correct" into a measured match rate on the
real feed, and catches a missed removal or an off-by-one in sync within 100 ms.
**Result: 5,994 of 5,994 comparable checks matched exactly on BTCUSDT (10 minutes)
and 2,995 of 2,995 on ETHUSDT (5 minutes), 0 mismatches.** In each session one check
was not comparable because it arrived after the book had already moved past its
update id.

---

## 6. Parsing and number representation

**Integers, never floating point.** Prices are stored as integer ticks: with
BTCUSDT's tick of 0.01, `"96123.45000000"` becomes `9_612_345`. Quantities are
integers in step-size units, and the scale comes from `exchangeInfo`. `f64` would be
slower and wrong: on 8-decimal quantities spanning 10⁻⁷ to 10⁹ units (BTC-sized to
meme-coin-sized), **5.6% of `f64` conversions give the wrong value** (`bench pipeline`). Two strings for the same
price can also round to different doubles, creating phantom duplicate levels. Integer
ticks are also what makes the tick-indexed ladder possible. Any digit beyond the
configured precision is an error (`TooPrecise`), never silently truncated.

**Once the book is fast, parsing is the bottleneck.** In the end-to-end benchmark
(depth 5k, sparse, ~10 levels / 412 bytes per message) parsing is **71–74% of the
time** even after optimising it, and the book update only 26–29%. So I spent the
optimisation effort there:

- **SWAR decimal parsing.** Binance always prints 8 fractional digits, so the fast
  path reads the integer part and the kept fractional digits as one 8-byte word each
  and converts them with 3 multiplications (Lemire), instead of a loop of dependent
  multiply-adds. Checking that the dropped digits are all `'0'` is one masked compare,
  with no division. Any other shape falls back to the scalar parser; both are tested
  against each other on 400k random and corrupted inputs.
- **SWAR quote search.** The remaining JSON overhead was finding the closing `"` of
  each number byte by byte. It now scans 8 bytes at a time with the "has zero byte"
  trick.

Both parsers are still in the code, so they can be compared directly
(`bench pipeline`, ns per number):

| input | SWAR (used) | scalar | `str::parse::<f64>` |
|---|---:|---:|---:|
| price `"96123.45000000"`, Windows / Linux | **6.0 / 5.6** | 18.9 / 15.5 | 26.6 / 26.2 |
| quantity, 8 dp, Windows / Linux | **6.6 / 6.4** | 20.9 / 20.3 | 28.4 / 27.0 |

About 3× faster than the scalar parser and 4× faster than going through `f64`, and
exact. JSON throughput is 1.1–1.3 GB/s. The parser doesn't assume field order, skips
unknown fields, handles the combined-stream wrapper, and writes into reused buffers.

---

## 7. The Binance sync protocol

`sync.rs` implements Binance's "How to manage a local order book correctly" as a state
machine with two states (`Buffering`, `Live`):

1. Buffer diff events; the first one triggers `NeedSnapshot(Initial)`.
2. On a snapshot (`lastUpdateId = L`): if `L + 1 < U` of the first buffered event, the
   snapshot is too old, so ask for another. Otherwise load it, drop buffered events
   with `u ≤ L`, apply the rest, and go `Live`.
3. While live: `u ≤ local` → stale or duplicate, ignore. `U > local + 1` → **gap**:
   discard the book, start buffering from this event, ask for a snapshot. Otherwise
   apply and set `local = u`.
4. If an event leaves the book **crossed** (best bid ≥ best ask), which a correctly
   synced book never shows, treat it as corruption and resync.

**Three places where I implement a precise version of the documented wording**
(each with a test):

- The docs say a snapshot is too old if `L < U`. But `L = U − 1` is exactly contiguous
  with the first event, so the literal rule would throw away a valid snapshot. I only
  refetch when `L + 1 < U`.
- The docs say the first applied event should contain `L` in `[U, u]`. The precise
  condition is `U ≤ L + 1 ≤ u`.
- The docs ignore events with `u < local`. I also ignore `u = local` (a duplicate of
  the event just applied).

**A caveat the docs mention:** a snapshot holds at most a few thousand levels per
side. Levels deeper than that are unknown until they change, so far from the touch
the local book is a *subset* of the real one. The audit checks the top 20 levels,
where this never applies.

---

## 8. Live client (bonus)

`crates/live` (kept outside the workspace so the core builds offline). It needs
`tungstenite` for WebSocket and pure-Rust TLS, and `ureq` for REST.

- **Connection handling.** Connect and read timeouts (10 s of silence on a 100 ms
  stream = dead), exponential back-off from 1 s to 60 s, pong replies to Binance's
  20 s pings, a proactive reconnect before Binance's 24 h cut-off and on
  `serverShutdown`.
- **Snapshot sync and gap recovery** are entirely `BookSync`'s decisions. The client
  only performs the I/O it asks for. Snapshot fetches are rate-limited (≥ 3 s apart;
  a 5,000-level snapshot costs 250 of the 6,000/min request weight). While a snapshot
  is fetched, WebSocket frames queue in the kernel and are processed afterwards,
  exactly as the protocol needs.
- **Price scale** from `exchangeInfo` (`tickSize`/`stepSize`), so any symbol works.
- **Self-audit** against `@depth20@100ms`, plus a full invariant check, every report.
- **`--record FILE`** writes every frame and snapshot with receive timestamps. `bench
  replay` re-runs it deterministically (correctness audit + latency on real data),
  and `bench profile` reports where real updates land (rank and tick distance from
  the best, op mix, grid occupancy). That data is what should tune `top_bias` and the
  window size.

Final status report of the 10-minute BTCUSDT session (`--duration 600`). The ETHUSDT
session ended the same way: `LIVE`, `invariants ok`, `2995 match, 0 MISMATCH`.

```
[  600.1s] BTCUSDT LIVE | id 104530760468 | 5368 bids / 5200 asks | best bid 44692.60 x 1.13443 | best ask 44692.61 x 0.91295 | invariants ok
           20.0 frames/s | parse+sync+apply p50 14.3µs p99 51.3µs max 64.3µs | gaps 0 resyncs 0 reconnects 0 parse errors 0 | audit vs depth20: 5994 match, 0 MISMATCH, 1 n/a
             ask         44693.75            0.00034
             ask         44693.34            0.01018
             ask         44693.33            0.00024
             ask         44692.62            0.01018
             ask         44692.61            0.91295
             bid         44692.60            1.13443
             bid         44692.26            0.00024
             bid         44692.25            0.15012
             bid         44689.93            0.00024
             bid         44689.92            0.82657
```

(20 frames/s = 10 diff events + 10 depth20 partials per second. Latency here is the
cold-cache figure explained in §4.7.)

---

## 9. Reproducing the numbers

Everything was measured on one laptop: **Intel Core i5-1235U, 16 GB RAM**, with
`cargo run --release -p bench -- --pin 2`, on two operating systems:

- **Windows 11**, native: [`bench-results/RESULTS-windows.md`](bench-results/RESULTS-windows.md).
  The real-data captures and replays (§4.7) were also run here.
- **Linux (Ubuntu under WSL2)**: [`bench-results/RESULTS-linux.md`](bench-results/RESULTS-linux.md),
  raw data in [`stores-linux.csv`](bench-results/stores-linux.csv). WSL2 runs Linux in a
  lightweight virtual machine, so `--pin` pins to a virtual CPU and Windows chooses the
  physical core; expect slightly more noise than the native run.

Both runs lead to the same conclusions (§4.3).

Notes:
- **The `max` column is dominated by the environment** (interrupts and scheduling:
  spikes of tens to hundreds of µs hit every structure equally), so judge tails by
  p99/p99.9.
- **On laptops with performance and efficiency cores** (Intel 12th gen and later),
  the OS can move a benchmark between fast and slow cores mid-run, and a 15 W chip
  throttles under sustained load. Use `--pin <cpu>` (e.g. `--pin 2`, a performance
  core on most Intel hybrid laptops), plug in, and select the "Best performance"
  power mode. My first, unpinned run was distorted by exactly this.
- Relative rankings were stable across runs; absolute numbers move ±10–15%.

---

## 10. Limitations and what I would do next

Ranked by what I'd expect to matter most for a production feed handler:

1. **Circular ladder window.** Index slots by `key mod W` instead of `key − base`, so
   moving the window only touches levels entering or leaving it. That removes the last
   O(window) stall (~90–155 µs on a dense 5k book, §4.8), leaving no operation whose
   cost depends on book size.
2. **Live latency is mostly cold caches, not the book.** It's ~12–14 µs live vs 1–2 µs
   in replay (§4.7). The fix is in the feed handler, not the data structure: pin the
   thread to an isolated core and busy-poll the socket instead of sleeping between
   the ~10 events per second.
3. **Parsing is now the largest cost** (71–74% end to end, §6). Binance's binary SBE
   market-data streams would remove most of it. Short of that, the next step is a
   SIMD scan over a whole level array instead of one number at a time.
4. **Recalibrate the generator to real order flow.** §4.7 showed the synthetic
   locality (80/15/5 mix, ~10 levels per event) is too concentrated. Driving the
   generator from the measured distributions, or replaying hours of captures across
   several symbols, would make the synthetic matrix match reality.
5. **Many symbols:** one book per pinned core, fed by single-producer/single-consumer
   rings from a reader thread per connection. The book itself needs no changes.

Smaller gaps: **futures** use a different continuity rule (`pu` = previous `u`), so
`BookSync` would need a variant. **Non-power-of-ten tick sizes** (e.g. 0.5) work but
leave unused ladder slots; dividing by the tick would fix that. **Window memory**
could shrink with 32-bit quantity slots plus an escape table for rare huge
quantities.

---

## 11. Repository layout

```
crates/depthbook/            the library (no dependencies)
  src/lib.rs                 OrderBook, Level, key normalisation, invariants, DefaultStore
  src/store/                 LevelStore trait + btree.rs, vec.rs (4 variants), ladder.rs
  src/fixed.rs               decimal string -> integer (SWAR fast path + scalar)
  src/parse.rs               JSON -> DepthMsg (depthUpdate, snapshot, combined stream)
  src/sync.rs                Binance sync state machine (sans-IO)
  src/audit.rs               cross-check against the depth20 stream
  src/capture.rs             record/replay file format
  src/gen.rs, src/rng.rs     deterministic workload generator
  tests/                     differential.rs, sync.rs, zero_alloc.rs
crates/bench/                benchmark harness (stores, pipeline, memory, recentre, replay, profile)
crates/live/                 live Binance client (bonus; needs network crates)
bench-results/               RESULTS-windows.md, RESULTS-linux.md, stores-linux.csv,
                             real-data/ (replay + profile of BTCUSDT and ETHUSDT)
AI_USAGE.md · CV.pdf
```

## References

- Binance Spot API docs: *WebSocket Streams → How to manage a local order book
  correctly*; *Diff. Depth Stream*; *Partial Book Depth Streams*.
- D. Lemire, "Fast integer parsing" / simdjson: the 8-digit SWAR parse and
  digit-validation trick in `fixed.rs`.
- "Determine if a word has a zero byte": *Bit Twiddling Hacks* (S. Anderson) /
  *Hacker's Delight* (H. Warren): the quote search in `parse.rs`.
- J. Bentley & A. Yao (1976), *An almost optimal algorithm for unbounded searching*:
  galloping (exponential) search.
- AI assistance is described in [AI_USAGE.md](AI_USAGE.md).
