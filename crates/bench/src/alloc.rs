//! Counting global allocator: exact heap bytes (current / peak) and allocation
//! counts. This is how memory is measured — not estimated from `size_of`.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

pub struct Counting;

static CURRENT: AtomicU64 = AtomicU64::new(0);
static PEAK: AtomicU64 = AtomicU64::new(0);
static ALLOCS: AtomicU64 = AtomicU64::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Relaxed);
        let now = CURRENT.fetch_add(l.size() as u64, Relaxed) + l.size() as u64;
        PEAK.fetch_max(now, Relaxed);
        System.alloc(l)
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Relaxed);
        let now = CURRENT.fetch_add(l.size() as u64, Relaxed) + l.size() as u64;
        PEAK.fetch_max(now, Relaxed);
        System.alloc_zeroed(l)
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        CURRENT.fetch_sub(l.size() as u64, Relaxed);
        System.dealloc(p, l)
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        ALLOCS.fetch_add(1, Relaxed);
        if new >= l.size() {
            let now = CURRENT.fetch_add((new - l.size()) as u64, Relaxed) + (new - l.size()) as u64;
            PEAK.fetch_max(now, Relaxed);
        } else {
            CURRENT.fetch_sub((l.size() - new) as u64, Relaxed);
        }
        System.realloc(p, l, new)
    }
}

pub fn current() -> u64 {
    CURRENT.load(Relaxed)
}
pub fn allocs() -> u64 {
    ALLOCS.load(Relaxed)
}
/// Reset the peak to the current level so a following section can be measured.
pub fn reset_peak() {
    PEAK.store(CURRENT.load(Relaxed), Relaxed);
}
pub fn peak() -> u64 {
    PEAK.load(Relaxed)
}
