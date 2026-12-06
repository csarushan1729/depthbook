//! Level stores: one side of the book as an ordered map `key -> qty`.
//!
//! Every store sees *normalised keys* where the **smallest key is the best price**.
//! The [`OrderBook`](crate::OrderBook) maps asks with `key = price` and bids with
//! `key = !price` (bitwise NOT reverses unsigned order). That single trick means
//! each data structure is written once, has no `if is_bid` branches, and the
//! bid and ask sides run identical machine code.
//!
//! Implementations (see README §4 for the measured comparison):
//!
//! | store | idea | update cost |
//! |---|---|---|
//! | [`BTreeStore`] | `std::collections::BTreeMap` — the baseline and test oracle | O(log n), pointer chasing |
//! | [`NaiveVecStore`] | sorted `Vec`, best at **index 0**, binary search | O(n) memmove near the top |
//! | [`VecBinaryStore`] | sorted `Vec`, best at the **end**, binary search | O(log n) search + O(d) move |
//! | [`VecGallopStore`] | as above, galloping search from the best end | O(log d) + O(d) |
//! | [`SoaGallopStore`] | keys and qtys in separate arrays + branchless top scan | O(log d) + O(d) |
//! | [`Ladder`] | dense tick-indexed array + 3-level bitmap; sorted vec or B-tree beyond the window | O(1) in the window |
//!
//! where `n` = levels on the side and `d` = how many levels are better than the
//! one being updated. Updates are denser near the top than deep in the book, which
//! is why best-at-the-end layouts beat best-at-the-front. But real BTCUSDT/ETHUSDT
//! flow is spread much deeper than one might expect (README §4.7), which is why the
//! O(1) ladder beats every O(d) layout.

mod btree;
mod ladder;
mod vec;

pub use btree::BTreeStore;
pub use ladder::Ladder;
pub use vec::{NaiveVecStore, SoaGallopStore, VecBinaryStore, VecGallopStore};

/// What a [`LevelStore::set`] call did. Lets the caller detect best-price changes
/// without an extra lookup, and feeds statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOutcome {
    Inserted,
    Updated,
    Removed,
    /// Quantity 0 for a level that did not exist (Binance explicitly allows this).
    NoOp,
}

/// One side of an order book, ordered so that the minimum key is the best level.
pub trait LevelStore {
    /// Short name used in benchmark tables.
    const NAME: &'static str;
    /// Small numeric id (lets composite stores derive their `NAME` in a const).
    const ID: u8;

    /// Create an empty store sized for roughly `levels` entries.
    fn with_capacity(levels: usize) -> Self;

    /// Set the absolute quantity at `key`. `qty == 0` removes the level
    /// (a no-op if it does not exist).
    fn set(&mut self, key: u64, qty: u64) -> SetOutcome;

    /// Best (minimum-key) level.
    fn best(&self) -> Option<(u64, u64)>;

    /// Quantity at `key`, if present.
    fn get(&self, key: u64) -> Option<u64>;

    /// Number of levels.
    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Remove all levels, keeping allocated memory.
    fn clear(&mut self);

    /// Visit levels from best to worst until `f` returns `false`.
    fn visit<F: FnMut(u64, u64) -> bool>(&self, f: F);

    /// How many times the store re-anchored its internal window (ladder stores).
    /// Diagnostic only; 0 for stores without a window.
    fn recenters(&self) -> u64 {
        0
    }

    /// Replace the contents with `levels` (`(key, qty)`, any order). The result is
    /// exactly what sequential `set` calls on an empty store would give (later
    /// duplicates win, a zero removes). The default inserts **worst-first**:
    /// snapshots arrive best-first, so for the vec stores every insert is an append.
    fn load(&mut self, levels: &mut dyn Iterator<Item = (u64, u64)>) {
        self.clear();
        let mut tmp: Vec<(u64, u64)> = levels.collect();
        // Stable sort by key descending (worst first). Duplicate keys keep their
        // input order, so the later value wins exactly like sequential `set`s.
        tmp.sort_by_key(|e| std::cmp::Reverse(e.0));
        for (k, q) in tmp {
            self.set(k, q);
        }
    }
}
