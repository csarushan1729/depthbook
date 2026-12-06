# AI usage

**Tool:** Claude (Anthropic), used as a coding assistant.

## How I used it

I designed the architecture: one `LevelStore` trait with many implementations,
key normalisation (`key = !price` for bids) so both sides share the same code, a core
library with zero dependencies, a sans-IO sync state machine, and a comparison of
several data structures before choosing one.

I wrote the structure of the code: the traits, types and function signatures. Then I
gave Claude the algorithms I wanted, asked its opinion and review and asked it to fill 
them in. That is how the first versions of the data structures, the parsers, the sync
logic, the workload generator, the tests and the benchmark harness were written.

Claude also helped me write explanatory comments in the code, to prepare a detailed README, and
find mistakes in the files I wrote. The checking went both ways: it caught mistakes
in my code, and I caught mistakes in its code.

## What I did after the first versions

The first versions were not up to the mark. They did not compile at first because of
small mistakes that were not obvious, and they had bugs and wrong choices. I reworked
them. I fixed the compile errors and the bugs, rewrote the parts that were weak, ran
the tests and the benchmarks myself, and made the final decisions: the production
store (`Ladder<16, BTreeStore>`), the window size, and which stores to keep only for
comparison.

The files at the core of the project, `lib.rs`, `sync.rs` and `store/ladder.rs`, are
the ones I wrote the structure of and reworked the most. I also recorded the live
BTCUSDT and ETHUSDT data, ran the live client, checked my book against Binance's own
top-20 stream. The conclusions are written
from those results.

## Where it went wrong, and how I fixed it

1. **Recentre rebuilt the whole book.** The first version rebuilt the entire book on
   every window move, which took milliseconds at 100k levels per side (about 2.6 ms
   in an early run that I did not repeat). The tests passed, so I only found it when
   I measured the worst case with `bench recentre`. I reworked it so only the levels
   that cross the window edge move. It now takes about 51 µs on Linux and 119 µs on
   Windows at 100k levels. My first version of that benchmark was also wrong: it
   reused one book, so every recentre after the first was trivially cheap. It now
   starts each run from a full book.
2. **Bulk-load bug.** The first `LevelStore::load` dropped zero quantities before
   resolving duplicate prices, so `[(p, 5), (p, 0)]` kept the level, while applying
   the same updates one by one removes it. The differential test
   `load_semantics_all_stores` caught it. Fixing it exposed a second bug: the ladder
   could empty its window in the middle of a load and then underflow `key - base`.
   The same test caught that too. I fixed both.
3. **A benchmark that would have lied.** The workload generator turned a failed
   insert into a delete, so "depth=2000" books slowly shrank to about 1,100 levels.
   I fixed it, and `book_size_stays_near_target_depth` now guards it.
4. **A measurement that would have lied.** Resident memory measured one after
   another in one process showed 0 KiB for several stores, because the allocator
   reused pages freed by the previous book. Each memory row now runs in a fresh
   process.
5. **An optimisation that did not work.** Replacing `Vec::insert`'s `memmove` with an
   inline loop for short shifts made no measurable difference. I reverted it and
   listed it in the README's negative results.
6. **A wrong assumption about the market.** My synthetic workload put about 64% of
   updates in the top 7 levels, with about 10 levels per event. Real BTCUSDT data
   showed only about 18%, with about 70 levels per event. The design choice still
   held (the real replay favours it even more), but I corrected the README and show
   the real distribution (§4.7).