//! Dense price ladder with a hierarchical bitmap, plus a sparse overflow.
//!
//! Prices are integers on the tick grid (see [`fixed`](crate::fixed)), so a level
//! can be addressed directly: `slot = key - base`. Within a window of `W = 2^LOG2_W`
//! ticks starting at `base`:
//!
//! * `qty[slot]` holds the quantity (0 = empty)              -> update is one store
//! * one bit per slot in `l0`, one bit per non-empty `l0` word in `l1`, one bit per
//!   non-empty `l1` word in `l2`                               -> best = 3 × `tzcnt`
//!
//! So insert / update / remove / best are all O(1) with no searching and no
//! shifting, independent of how many levels exist.
//!
//! Levels deeper than the window (`key >= base + W`) live in an overflow store `O`:
//! a sorted [`VecGallopStore`] by default, or a B-tree in the production
//! configuration `Ladder<16, BTreeStore>`. The window is re-anchored ("recentred") when the market
//! moves: if a better price than `base` arrives, or if the best drifts past 3/4 of
//! the window. Recentring moves only the levels crossing the window boundary, and the
//! W/2 hysteresis band makes it rare (README §4.8).
//!
//! **Trade-off.** Memory is O(W), not O(levels): a 64k-tick window costs 512 KiB per
//! side whether the book holds 10 levels or 10,000. And when the book is *sparse*
//! on the tick grid (BTCUSDT: tick = $0.01, levels ~23 ticks apart near the top)
//! a deep book spills far beyond the window. With a sorted-vec overflow the ladder
//! then degenerates into "sorted vec plus overhead"; with a B-tree overflow the deep
//! levels cost O(log n) instead. The benchmarks measure exactly where that matters.

use super::{LevelStore, SetOutcome, VecGallopStore};

/// Dense tick ladder for one book side. `O` is the store for levels beyond the
/// window: the default (sorted vec) is the most compact; `BTreeStore` bounds the
/// cost of deep inserts on huge sparse books (this is the production choice).
pub struct Ladder<const LOG2_W: u32, O: LevelStore = VecGallopStore> {
    /// Key held by slot 0.
    base: u64,
    qty: Box<[u64]>,
    l0: Box<[u64]>,
    l1: Box<[u64]>,
    l2: u64,
    in_window: usize,
    /// Levels with `key >= base + W`.
    overflow: O,
    /// Reused buffer for recentring so it does not allocate in steady state.
    scratch: Vec<(u64, u64)>,
    /// How many times the window has been re-anchored (reported by benchmarks).
    pub recenters: u64,
}

impl<const LOG2_W: u32, O: LevelStore> Ladder<LOG2_W, O> {
    pub const W: usize = 1 << LOG2_W;
    /// Room kept *above* the best price for it to improve without a recentre.
    const MARGIN: u64 = (Self::W / 4) as u64;
    /// If the best drifts this deep into the window, re-anchor.
    const DRIFT: usize = Self::W * 3 / 4;
    const CHECK: () = assert!(LOG2_W >= 6 && LOG2_W <= 18, "LOG2_W must be in 6..=18");

    #[inline(always)]
    fn set_bit(&mut self, s: usize) {
        let w = s >> 6;
        let was = self.l0[w];
        self.l0[w] = was | (1u64 << (s & 63));
        if was == 0 {
            let i1 = w >> 6;
            let was1 = self.l1[i1];
            self.l1[i1] = was1 | (1u64 << (w & 63));
            if was1 == 0 {
                self.l2 |= 1u64 << i1;
            }
        }
    }

    #[inline(always)]
    fn clear_bit(&mut self, s: usize) {
        let w = s >> 6;
        let now = self.l0[w] & !(1u64 << (s & 63));
        self.l0[w] = now;
        if now == 0 {
            let i1 = w >> 6;
            let now1 = self.l1[i1] & !(1u64 << (w & 63));
            self.l1[i1] = now1;
            if now1 == 0 {
                self.l2 &= !(1u64 << i1);
            }
        }
    }

    /// Lowest occupied slot. Caller guarantees `in_window > 0`.
    #[inline(always)]
    fn first_slot(&self) -> usize {
        let i1 = self.l2.trailing_zeros() as usize;
        let w = (i1 << 6) | self.l1[i1].trailing_zeros() as usize;
        (w << 6) | self.l0[w].trailing_zeros() as usize
    }

    /// Visit occupied slots in ascending order; stops when `f` returns false.
    /// Returns false if stopped early.
    #[inline]
    fn walk_window<F: FnMut(usize) -> bool>(&self, mut f: F) -> bool {
        let mut m2 = self.l2;
        while m2 != 0 {
            let i1 = m2.trailing_zeros() as usize;
            m2 &= m2 - 1;
            let mut m1 = self.l1[i1];
            while m1 != 0 {
                let w = (i1 << 6) | m1.trailing_zeros() as usize;
                m1 &= m1 - 1;
                let mut m0 = self.l0[w];
                while m0 != 0 {
                    let s = (w << 6) | m0.trailing_zeros() as usize;
                    m0 &= m0 - 1;
                    if !f(s) {
                        return false;
                    }
                }
            }
        }
        true
    }

    /// Empty the window, appending its levels (ascending) to `out` if given.
    /// Touches only occupied words, so it is O(levels), not O(W).
    fn drain_window(&mut self, mut out: Option<&mut Vec<(u64, u64)>>) {
        let mut m2 = self.l2;
        while m2 != 0 {
            let i1 = m2.trailing_zeros() as usize;
            m2 &= m2 - 1;
            let mut m1 = self.l1[i1];
            while m1 != 0 {
                let w = (i1 << 6) | m1.trailing_zeros() as usize;
                m1 &= m1 - 1;
                let mut m0 = self.l0[w];
                while m0 != 0 {
                    let s = (w << 6) | m0.trailing_zeros() as usize;
                    m0 &= m0 - 1;
                    if let Some(o) = out.as_deref_mut() {
                        o.push((self.base + s as u64, self.qty[s]));
                    }
                    self.qty[s] = 0;
                }
                self.l0[w] = 0;
            }
            self.l1[i1] = 0;
        }
        self.l2 = 0;
        self.in_window = 0;
    }

    /// Set a slot inside the window.
    #[inline(always)]
    fn set_slot(&mut self, s: usize, q: u64) -> SetOutcome {
        let old = self.qty[s];
        if q == 0 {
            if old == 0 {
                return SetOutcome::NoOp;
            }
            self.qty[s] = 0;
            self.clear_bit(s);
            self.in_window -= 1;
            if self.in_window == 0 && !self.overflow.is_empty() {
                // Window emptied but deeper levels exist: slide down to them.
                let best = self.overflow.best().unwrap().0;
                self.recenter(best);
            }
            SetOutcome::Removed
        } else {
            self.qty[s] = q;
            if old == 0 {
                self.set_bit(s);
                self.in_window += 1;
                SetOutcome::Inserted
            } else {
                SetOutcome::Updated
            }
        }
    }

    /// Re-anchor the window so `new_best` (which must be <= every stored key)
    /// sits `MARGIN` ticks from the start.
    ///
    /// Only levels that cross the window boundary move: the window's own levels are
    /// re-slotted, levels the new window no longer covers go to the overflow, and
    /// overflow levels the new window now covers are pulled in. Deep overflow
    /// levels are never touched, so the cost is O(levels in the window + levels
    /// crossing), not O(book). (A first version rebuilt the whole book, so its
    /// cost grew with book depth; see README §4.8.)
    #[cold]
    #[inline(never)]
    fn recenter(&mut self, new_best: u64) {
        self.recenters += 1;
        let new_base = new_best.saturating_sub(Self::MARGIN);
        let w = Self::W as u64;
        let mut tmp = std::mem::take(&mut self.scratch);
        tmp.clear();
        // Window levels, ascending. All of them are < old base + W.
        self.drain_window(Some(&mut tmp));
        // Overflow levels the new window now covers (only when moving to higher
        // keys). They are the overflow's smallest keys, and larger than every
        // window level, so `tmp` stays ascending.
        while let Some((k, q)) = self.overflow.best() {
            if k - new_base >= w {
                break;
            }
            self.overflow.set(k, 0);
            tmp.push((k, q));
        }
        self.base = new_base;
        // Worst-first: levels leaving the window are smaller than everything in
        // the overflow, so for a sorted-vec overflow each insert is an append.
        for &(k, q) in tmp.iter().rev() {
            debug_assert!(k >= new_base);
            let off = k - new_base;
            if off < w {
                self.qty[off as usize] = q;
                self.set_bit(off as usize);
                self.in_window += 1;
            } else {
                self.overflow.set(k, q);
            }
        }
        self.scratch = tmp;
    }
}

impl<const LOG2_W: u32, O: LevelStore> LevelStore for Ladder<LOG2_W, O> {
    const ID: u8 = 6;
    const NAME: &'static str = match (LOG2_W, O::ID) {
        (12, 4) => "ladder-4k",
        (14, 4) => "ladder-16k",
        (16, 4) => "ladder-64k",
        (18, 4) => "ladder-256k",
        (12, 1) => "ladder-4k+btree",
        (14, 1) => "ladder-16k+btree",
        (16, 1) => "ladder-64k+btree",
        (18, 1) => "ladder-256k+btree",
        _ => "ladder",
    };

    fn with_capacity(levels: usize) -> Self {
        #[allow(clippy::let_unit_value)]
        let () = Self::CHECK;
        let w = Self::W;
        Ladder {
            base: 0,
            qty: vec![0u64; w].into_boxed_slice(),
            l0: vec![0u64; w / 64].into_boxed_slice(),
            l1: vec![0u64; (w / 4096).max(1)].into_boxed_slice(),
            l2: 0,
            in_window: 0,
            overflow: O::with_capacity(levels),
            scratch: Vec::new(),
            recenters: 0,
        }
    }

    #[inline]
    fn set(&mut self, key: u64, qty: u64) -> SetOutcome {
        if key < self.base {
            if qty == 0 {
                return SetOutcome::NoOp; // nothing is stored below base
            }
            if self.is_empty() {
                self.base = key.saturating_sub(Self::MARGIN);
            } else {
                self.recenter(key); // a new best above the window
            }
        } else if qty != 0 && self.is_empty() {
            // First level after being empty: anchor around it.
            self.base = key.saturating_sub(Self::MARGIN);
        }
        let off = key - self.base;
        if off < Self::W as u64 {
            return self.set_slot(off as usize, qty);
        }
        let out = self.overflow.set(key, qty);
        if out == SetOutcome::Inserted && (self.in_window == 0 || self.first_slot() > Self::DRIFT) {
            // Activity beyond the window while the window's front is empty:
            // the market has moved away from `base`. Re-anchor on the true best.
            let best = self.best().unwrap().0;
            self.recenter(best);
        }
        out
    }

    #[inline]
    fn best(&self) -> Option<(u64, u64)> {
        if self.in_window > 0 {
            let s = self.first_slot();
            Some((self.base + s as u64, self.qty[s]))
        } else {
            self.overflow.best()
        }
    }

    fn get(&self, key: u64) -> Option<u64> {
        if key < self.base {
            return None;
        }
        let off = key - self.base;
        if off < Self::W as u64 {
            Some(self.qty[off as usize]).filter(|&q| q != 0)
        } else {
            self.overflow.get(key)
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.in_window + self.overflow.len()
    }

    fn clear(&mut self) {
        self.drain_window(None);
        self.overflow.clear();
        self.base = 0;
    }

    fn recenters(&self) -> u64 {
        self.recenters
    }

    fn visit<F: FnMut(u64, u64) -> bool>(&self, mut f: F) {
        let base = self.base;
        let qty = &self.qty;
        if self.walk_window(|s| f(base + s as u64, qty[s])) {
            self.overflow.visit(f);
        }
    }

    fn load(&mut self, levels: &mut dyn Iterator<Item = (u64, u64)>) {
        // Anchor once on the snapshot's best, instead of recentring on every
        // insert as each successively better level arrives.
        self.clear();
        let mut tmp = std::mem::take(&mut self.scratch);
        tmp.clear();
        tmp.extend(levels);
        // Stable sort: equal keys keep their input order.
        tmp.sort_by_key(|e| std::cmp::Reverse(e.0));
        // Resolve to the final value per key (last one wins) and drop zeros up
        // front, so no removal (and hence no recentre) can happen mid-load.
        let mut w = 0;
        for r in 0..tmp.len() {
            if r + 1 < tmp.len() && tmp[r + 1].0 == tmp[r].0 {
                continue; // a later entry for the same key overrides this one
            }
            if tmp[r].1 != 0 {
                tmp[w] = tmp[r];
                w += 1;
            }
        }
        tmp.truncate(w);
        if let Some(&(best, _)) = tmp.last() {
            self.base = best.saturating_sub(Self::MARGIN);
            for &(k, q) in &tmp {
                let off = k - self.base;
                if off < Self::W as u64 {
                    self.set_slot(off as usize, q);
                } else {
                    self.overflow.set(k, q);
                }
            }
        }
        self.scratch = tmp;
    }
}

impl<const LOG2_W: u32, O: LevelStore> std::fmt::Debug for Ladder<LOG2_W, O> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ladder")
            .field("W", &Self::W)
            .field("base", &self.base)
            .field("in_window", &self.in_window)
            .field("overflow", &self.overflow.len())
            .field("recenters", &self.recenters)
            .finish()
    }
}
