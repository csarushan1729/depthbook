//! The hot path (parse JSON -> sync checks -> book update) must not touch the
//! heap once warmed up. A counting global allocator proves it.
//!
//! Counting is per-thread so that tests running in parallel do not pollute each
//! other's numbers.

use depthbook::gen::{generate, GenConfig};
use depthbook::parse::to_json;
use depthbook::store::*;
use depthbook::sync::BookSync;
use depthbook::{DepthMsg, Parser, Scale};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

struct Counting;
thread_local! {
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
}
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        ALLOCS.with(|c| c.set(c.get() + 1));
        System.alloc(l)
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        System.dealloc(p, l)
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        ALLOCS.with(|c| c.set(c.get() + 1));
        System.realloc(p, l, n)
    }
}
#[global_allocator]
static A: Counting = Counting;

fn allocs() -> u64 {
    ALLOCS.with(Cell::get)
}

/// Allocations performed while streaming the workload a second time, after a
/// first pass has warmed every reusable buffer.
fn steady_state_allocs<S: LevelStore>() -> u64 {
    let w = generate(&GenConfig::new(2_000, 3, 4_000, 3));
    let scale = Scale::new(2, 8);
    let parser = Parser::new(scale);
    let lines: Vec<String> = w
        .updates
        .iter()
        .map(|u| to_json(u, scale, "BTCUSDT"))
        .collect();
    // Capacity 2x depth: the book fluctuates around `depth`, never doubles.
    let mut sync = BookSync::<S>::new(4_000);
    let mut msg = DepthMsg::default();

    let run = |sync: &mut BookSync<S>, msg: &mut DepthMsg| {
        sync.reset();
        sync.on_update(&w.updates[0]);
        sync.on_snapshot(&w.snapshot); // snapshot load may use scratch space
        for line in &lines[1..] {
            parser.parse(line.as_bytes(), msg).unwrap();
            sync.on_update(msg);
        }
    };
    // Warm-up: buffers grow to their working size.
    run(&mut sync, &mut msg);
    // Second pass from a fresh sync; count only the streaming part.
    sync.reset();
    sync.on_update(&w.updates[0]);
    sync.on_snapshot(&w.snapshot);
    let before = allocs();
    for line in &lines[1..] {
        parser.parse(line.as_bytes(), &mut msg).unwrap();
        let _ = sync.on_update(&msg);
    }
    assert!(sync.is_live() && sync.stats.applied as usize >= 2 * (lines.len() - 1));
    allocs() - before
}

#[test]
fn hot_path_is_allocation_free() {
    assert_eq!(steady_state_allocs::<SoaGallopStore>(), 0, "soa");
    assert_eq!(steady_state_allocs::<VecGallopStore>(), 0, "vec-gallop");
    assert_eq!(steady_state_allocs::<Ladder<16>>(), 0, "ladder");
    // With 2000 levels/side and a 64k-tick window nothing reaches the B-tree
    // overflow, so the hybrid is allocation-free here too.
    assert_eq!(
        steady_state_allocs::<Ladder<16, BTreeStore>>(),
        0,
        "ladder+btree"
    );
    // The BTreeMap baseline allocates/frees nodes as levels come and go —
    // that is part of why it loses. Documented, not hidden:
    assert!(steady_state_allocs::<BTreeStore>() > 0);
}
