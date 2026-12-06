//! Worst-case cost of re-anchoring the ladder's window ("recentre").
//!
//! A recentre happens when a better price arrives above the window or the best
//! drifts deep into it. Levels crossing the window boundary move between the window
//! and the B-tree overflow; deep overflow levels are not touched. Here we force one
//! per iteration by inserting a new best one full window above the current one,
//! which is the worst case: every level in the window moves to the overflow.

use crate::timing::{percentiles, ticks, Clock};
use depthbook::gen::{generate, GenConfig};
use depthbook::store::{BTreeStore, Ladder, LevelStore};
use std::hint::black_box;

fn measure<const LOG2_W: u32>(depth: usize, gap: u64, clock: &Clock) -> (f64, f64) {
    let w = generate(&GenConfig::new(depth, gap, 0, 3));
    let window = 1u64 << LOG2_W;
    let mut samples = Vec::new();
    // Fresh full book every iteration: after one forced recentre the window is
    // almost empty, so repeating on the same book would measure an easy case.
    for _ in 0..25 {
        let mut side = Ladder::<LOG2_W, BTreeStore>::with_capacity(depth);
        side.load(&mut w.snapshot.asks.iter().map(|l| (l.price, l.qty)));
        let new_best = side.best().unwrap().0 - window;
        let t0 = ticks();
        side.set(new_best, 1);
        let t1 = ticks();
        assert_eq!(side.recenters(), 1, "expected exactly one recentre");
        samples.push(t1 - t0);
        black_box(&side);
    }
    let p = percentiles(clock, &mut samples);
    (p.p50, p.max)
}

pub fn run(clock: &Clock) {
    println!(
        "\n### Worst-case window recentre (forced: new best one full window above the old one)\n"
    );
    println!("| book (levels per side) | grid | ladder-16k+btree p50 µs | max µs | ladder-64k+btree p50 µs | max µs |");
    println!("|---:|---|---:|---:|---:|---:|");
    for &(depth, gap, grid) in &[
        (1_000usize, 40u64, "sparse"),
        (5_000, 40, "sparse"),
        (5_000, 1, "dense"),
        (100_000, 40, "sparse"),
    ] {
        let (a50, amax) = measure::<14>(depth, gap, clock);
        let (b50, bmax) = measure::<16>(depth, gap, clock);
        println!(
            "| {depth} | {grid} | {:.1} | {:.1} | {:.1} | {:.1} |",
            a50 / 1e3,
            amax / 1e3,
            b50 / 1e3,
            bmax / 1e3
        );
    }
}
