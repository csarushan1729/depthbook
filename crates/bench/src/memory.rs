//! Memory: what the allocator hands out vs what is actually resident.
//!
//! The ladder allocates its whole window up front (`vec![0; W]`). On Linux a large
//! zeroed allocation is served by `mmap` with copy-on-write zero pages, so only the
//! 4 KiB pages that ever held a level become resident; Windows counts the whole
//! window in the working set. Heap bytes alone would overstate its footprint on
//! Linux, and resident memory alone is noisy for small books, so we report both.

use crate::alloc;
use depthbook::gen::{generate, GenConfig};
use depthbook::store::*;
use depthbook::OrderBook;
use std::hint::black_box;

fn rss_bytes() -> Option<u64> {
    crate::sys::resident_bytes()
}

fn one<S: LevelStore>(depth: usize, gap: u64) -> (u64, Option<u64>) {
    let w = generate(&GenConfig::new(depth, gap, 20_000, 7));
    let h0 = alloc::current();
    let r0 = rss_bytes();
    let mut book: OrderBook<S> = OrderBook::with_capacity(depth);
    book.apply_snapshot(&w.snapshot);
    for ev in &w.updates {
        book.apply_update(ev);
    }
    let heap = alloc::current() - h0;
    let rss = match (r0, rss_bytes()) {
        (Some(a), Some(b)) => Some(b.saturating_sub(a)),
        _ => None,
    };
    black_box(&book);
    drop(book);
    (heap, rss)
}

/// Run one measurement; called in a fresh child process (`bench memory-one ...`)
/// so that pages freed by a previous measurement cannot hide this one's RSS.
pub fn one_by_index(idx: usize, depth: usize, gap: u64) -> (&'static str, u64, Option<u64>) {
    macro_rules! go {
        ($t:ty) => {{
            let (h, r) = one::<$t>(depth, gap);
            (<$t as LevelStore>::NAME, h, r)
        }};
    }
    match idx {
        0 => go!(BTreeStore),
        1 => go!(SoaGallopStore),
        2 => go!(Ladder<16>),
        3 => go!(Ladder<14, BTreeStore>),
        _ => go!(Ladder<16, BTreeStore>),
    }
}

pub fn run() {
    println!("\n### Memory after snapshot + 20k updates (both sides; each row measured in a fresh process)\n");
    println!("| store | depth | grid | heap KiB (allocated) | resident KiB (RSS / working-set delta) | heap bytes / level |");
    println!("|---|---:|---|---:|---:|---:|");
    let exe = std::env::current_exe().expect("current_exe");
    for &(depth, gap, grid) in &[
        (100usize, 40u64, "sparse"),
        (5_000, 1, "dense"),
        (5_000, 40, "sparse"),
        (100_000, 40, "sparse"),
    ] {
        for idx in 0..5 {
            let out = std::process::Command::new(&exe)
                .args([
                    "memory-one",
                    &idx.to_string(),
                    &depth.to_string(),
                    &gap.to_string(),
                ])
                .output()
                .expect("spawn");
            let line = String::from_utf8_lossy(&out.stdout);
            let f: Vec<&str> = line
                .trim()
                .rsplit('\n')
                .next()
                .unwrap_or("")
                .split(',')
                .collect();
            if f.len() != 3 {
                println!("| ? | {depth} | {grid} | measurement failed | | |");
                continue;
            }
            let heap: f64 = f[1].parse().unwrap_or(0.0);
            println!(
                "| {} | {depth} | {grid} | {:.0} | {} | {:.1} |",
                f[0],
                heap / 1024.0,
                f[2].parse::<f64>()
                    .map(|r| format!("{:.0}", r / 1024.0))
                    .unwrap_or_else(|_| "n/a".into()),
                heap / (2 * depth) as f64
            );
        }
    }
}
