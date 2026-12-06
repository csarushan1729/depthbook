//! Real-data tools: replay a capture recorded by the live client, and profile
//! the order flow in it (which is what should drive the data-structure choice).

use crate::timing::{percentiles, ticks, Clock};
use depthbook::audit::Auditor;
use depthbook::capture::{parse_record, read_header, RecordKind};
use depthbook::store::*;
use depthbook::sync::{Action, BookSync};
use depthbook::{DepthMsg, MsgKind, OrderBook, Parser, Side};
use std::io::{BufRead, BufReader};

pub struct Capture {
    pub parser: Parser,
    pub symbol: String,
    pub lines: Vec<String>,
}

pub fn load(path: &str) -> std::io::Result<Capture> {
    let mut r = BufReader::new(std::fs::File::open(path)?);
    let h = read_header(&mut r)?;
    let lines: Vec<String> = r.lines().collect::<Result<_, _>>()?;
    Ok(Capture {
        parser: Parser::new(h.scale),
        symbol: h.symbol,
        lines,
    })
}

/// Replay through sync + auditor (correctness), then time parse+apply per frame.
pub fn replay<S: LevelStore>(cap: &Capture, clock: &Clock) {
    let mut sync = BookSync::<S>::new(8_192);
    let mut audit = Auditor::new();
    let mut msg = DepthMsg::default();
    let (mut frames, mut snaps, mut other, mut bad) = (0u64, 0u64, 0u64, 0u64);
    let mut samples = Vec::with_capacity(cap.lines.len());
    for line in &cap.lines {
        let Some(rec) = parse_record(line) else {
            bad += 1;
            continue;
        };
        match rec.kind {
            RecordKind::Snapshot => {
                snaps += 1;
                if cap.parser.parse(rec.payload, &mut msg).is_ok() {
                    sync.on_snapshot(&msg);
                    audit.check(&sync.book, sync.is_live());
                }
            }
            RecordKind::Frame => {
                frames += 1;
                let t0 = ticks();
                let kind = match cap.parser.parse(rec.payload, &mut msg) {
                    Ok(k) => k,
                    Err(_) => {
                        bad += 1;
                        continue;
                    }
                };
                match kind {
                    MsgKind::DepthUpdate => {
                        let a = sync.on_update(&msg);
                        samples.push(ticks() - t0);
                        if a == Action::Applied {
                            audit.check(&sync.book, true);
                        }
                    }
                    MsgKind::Snapshot => audit.on_partial(&msg, &sync.book, sync.is_live()),
                    MsgKind::Other => other += 1,
                }
            }
        }
    }
    let p = percentiles(clock, &mut samples);
    println!(
        "\n### Replay of {} capture with `{}`\n",
        cap.symbol,
        S::NAME
    );
    println!("- records: {frames} frames, {snaps} REST snapshots, {other} other events, {bad} unparseable");
    println!("- sync: {:?}", sync.stats);
    println!(
        "- audit vs Binance depth20: {} matched, {} mismatched, {} not comparable{}",
        audit.stats.matched,
        audit.stats.mismatched,
        audit.stats.unmatched,
        audit
            .last_mismatch
            .as_deref()
            .map(|m| format!(" (last: {m})"))
            .unwrap_or_default()
    );
    println!(
        "- final book: {} bids / {} asks, best {:?} / {:?}, invariants {:?}",
        sync.book.bid_len(),
        sync.book.ask_len(),
        sync.book.best_bid(),
        sync.book.best_ask(),
        sync.book.check_invariants()
    );
    println!(
        "- parse+sync+apply per depth frame: mean {:.0} ns, p50 {:.0}, p99 {:.0}, p99.9 {:.0}, max {:.0}",
        p.mean, p.p50, p.p99, p.p999, p.max
    );
    if S::NAME.starts_with("ladder") {
        println!(
            "- window recentres (both sides, whole session): {}",
            sync.book.recenters()
        );
    }
}

/// Copy a book (used to re-seed the profiling mirror after a (re)sync).
fn copy_book<S: LevelStore>(from: &OrderBook<S>) -> OrderBook<BTreeStore> {
    let mut to: OrderBook<BTreeStore> = OrderBook::default();
    for side in [Side::Bid, Side::Ask] {
        from.visit(side, |l| {
            to.set(side, l.price, l.qty);
            true
        });
    }
    to.last_update_id = from.last_update_id;
    to
}

/// Characterise the order flow: where in the book do updates land?
///
/// A mirror book is updated level by level so that each update's position
/// (rank and tick distance from the best) is measured *before* it is applied.
pub fn profile(cap: &Capture) {
    let mut sync = BookSync::<BTreeStore>::new(0);
    let mut mirror: OrderBook<BTreeStore> = OrderBook::default();
    let mut msg = DepthMsg::default();
    let mut rank_hist = [0u64; 32]; // bucket b = floor(log2(x + 1))
    let mut tick_hist = [0u64; 64];
    let (mut ins, mut upd, mut del, mut noop) = (0u64, 0u64, 0u64, 0u64);
    let (mut events, mut level_sum, mut level_max) = (0u64, 0u64, 0u64);
    let (mut size_sum, mut size_max) = (0u64, 0u64);
    let (mut gap_sum, mut gap_n) = (0u128, 0u64);
    for line in &cap.lines {
        let Some(rec) = parse_record(line) else {
            continue;
        };
        let Ok(kind) = cap.parser.parse(rec.payload, &mut msg) else {
            continue;
        };
        match (rec.kind, kind) {
            (RecordKind::Snapshot, _) => {
                sync.on_snapshot(&msg);
                if sync.is_live() {
                    mirror = copy_book(&sync.book);
                }
            }
            (RecordKind::Frame, MsgKind::DepthUpdate) => {
                if sync.on_update(&msg) != Action::Applied {
                    continue;
                }
                events += 1;
                level_sum += msg.levels() as u64;
                level_max = level_max.max(msg.levels() as u64);
                for (side, levels) in [(Side::Bid, &msg.bids), (Side::Ask, &msg.asks)] {
                    for l in levels.iter() {
                        let best = match side {
                            Side::Bid => mirror.best_bid(),
                            Side::Ask => mirror.best_ask(),
                        };
                        // Rank = number of strictly better levels, before the update.
                        let mut rank = 0u64;
                        mirror.visit(side, |b| {
                            let better = match side {
                                Side::Bid => b.price > l.price,
                                Side::Ask => b.price < l.price,
                            };
                            rank += better as u64;
                            better
                        });
                        rank_hist[(63 - (rank + 1).leading_zeros()) as usize] += 1;
                        if let Some(b) = best {
                            let d = b.price.abs_diff(l.price);
                            tick_hist[(63 - (d + 1).leading_zeros()) as usize] += 1;
                        }
                        match mirror.set(side, l.price, l.qty) {
                            SetOutcome::Inserted => ins += 1,
                            SetOutcome::Updated => upd += 1,
                            SetOutcome::Removed => del += 1,
                            SetOutcome::NoOp => noop += 1,
                        }
                    }
                }
                let size = (mirror.bid_len() + mirror.ask_len()) as u64 / 2;
                size_sum += size;
                size_max = size_max.max(size);
                if events % 500 == 1 {
                    // Grid occupancy near the touch: mean tick gap between top-100 asks.
                    for w in mirror.top(Side::Ask, 100).windows(2) {
                        gap_sum += (w[1].price - w[0].price) as u128;
                        gap_n += 1;
                    }
                }
            }
            _ => {}
        }
    }
    let total = (ins + upd + del + noop).max(1) as f64;
    let pct = |x: u64| x as f64 * 100.0 / total;
    println!("\n### Order-flow profile of {} capture\n", cap.symbol);
    println!(
        "- {events} depth events applied; levels per event: mean {:.1}, max {level_max}",
        level_sum as f64 / events.max(1) as f64
    );
    println!(
        "- level ops: {:.1}% insert, {:.1}% update, {:.1}% delete, {:.1}% delete-of-absent",
        pct(ins),
        pct(upd),
        pct(del),
        pct(noop)
    );
    println!(
        "- levels per side: mean {:.0}, max {size_max}",
        size_sum as f64 / events.max(1) as f64
    );
    println!(
        "- mean tick gap between adjacent top-100 ask levels: {:.1} ticks",
        gap_sum as f64 / gap_n.max(1) as f64
    );
    println!("\nWhere updates land relative to the best level (bucketed by powers of two):\n");
    println!(
        "| levels better than it | share | cumulative | | ticks from best | share | cumulative |"
    );
    println!("|---|---:|---:|---|---|---:|---:|");
    let (mut cr, mut ct) = (0u64, 0u64);
    for b in 0..32usize {
        let (r, t) = (rank_hist[b], tick_hist[b]);
        if r == 0 && t == 0 {
            continue;
        }
        cr += r;
        ct += t;
        let lo = (1u64 << b) - 1;
        let hi = (1u64 << (b + 1)) - 2;
        println!(
            "| {lo}–{hi} | {:.1}% | {:.1}% | | {lo}–{hi} | {:.1}% | {:.1}% |",
            pct(r),
            pct(cr),
            pct(t),
            pct(ct)
        );
    }
}
