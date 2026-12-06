//! Sorted-array stores. All four keep levels in one contiguous allocation, which
//! is what makes them fast and compact; they differ in *orientation* (where the
//! best level lives) and *search strategy*, and those two choices turn out to be
//! worth an order of magnitude at realistic book depths.

use super::{LevelStore, SetOutcome};

// ---------------------------------------------------------------------------
// Search helpers on slices sorted by key DESCENDING (worst first, best last).
// ---------------------------------------------------------------------------

/// Plain binary search over the whole slice: O(log n) regardless of where the
/// key is. Returns `Ok(index)` if found, `Err(insertion_index)` otherwise.
#[inline(always)]
fn binary_desc<T>(s: &[T], k: u64, key: impl Fn(&T) -> u64) -> Result<usize, usize> {
    // For a descending slice, an element comes "before" the target iff it is
    // larger, i.e. `k.cmp(elem)` is Less exactly when elem > k.
    s.binary_search_by(|e| k.cmp(&key(e)))
}

/// Galloping (exponential) search **from the end** of a descending slice.
///
/// Probes the positions 1, 2, 4, 8, ... levels behind the best, then binary
/// searches the bracket it found. Cost is O(log d) where `d` is the distance from
/// the best level — independent of total book size. Updates at the top finish
/// after one or two probes; deeper ones need a few more.
#[inline(always)]
fn gallop_desc<T>(s: &[T], k: u64, key: impl Fn(&T) -> u64) -> Result<usize, usize> {
    // Invariant: every element in s[hi..] has key < k (is strictly better).
    let mut hi = s.len();
    let mut step = 1usize;
    let lo = loop {
        if step > hi {
            break 0;
        }
        let j = hi - step;
        if key(&s[j]) >= k {
            break j; // bracket is [j, hi)
        }
        hi = j;
        step <<= 1;
    };
    match s[lo..hi].binary_search_by(|e| k.cmp(&key(e))) {
        Ok(i) => Ok(lo + i),
        Err(i) => Err(lo + i),
    }
}

// ---------------------------------------------------------------------------
// NaiveVecStore: best at index 0 (the "obvious" orientation).
// ---------------------------------------------------------------------------

/// Sorted `Vec<(key, qty)>` **ascending**, so the best level is at index 0.
///
/// This is the layout most people write first, and it is the wrong way round:
/// inserting or removing a level near the top shifts *every worse level* — i.e.
/// almost the whole book — on almost every update. Kept as a measured negative
/// result.
#[derive(Debug, Clone, Default)]
pub struct NaiveVecStore {
    v: Vec<(u64, u64)>,
}

impl LevelStore for NaiveVecStore {
    const NAME: &'static str = "vec-best-first";
    const ID: u8 = 2;

    fn with_capacity(levels: usize) -> Self {
        NaiveVecStore {
            v: Vec::with_capacity(levels),
        }
    }

    #[inline]
    fn set(&mut self, key: u64, qty: u64) -> SetOutcome {
        match self.v.binary_search_by_key(&key, |e| e.0) {
            Ok(i) if qty == 0 => {
                self.v.remove(i);
                SetOutcome::Removed
            }
            Ok(i) => {
                self.v[i].1 = qty;
                SetOutcome::Updated
            }
            Err(_) if qty == 0 => SetOutcome::NoOp,
            Err(i) => {
                self.v.insert(i, (key, qty));
                SetOutcome::Inserted
            }
        }
    }

    fn best(&self) -> Option<(u64, u64)> {
        self.v.first().copied()
    }

    fn get(&self, key: u64) -> Option<u64> {
        self.v
            .binary_search_by_key(&key, |e| e.0)
            .ok()
            .map(|i| self.v[i].1)
    }

    fn len(&self) -> usize {
        self.v.len()
    }

    fn clear(&mut self) {
        self.v.clear();
    }

    fn visit<F: FnMut(u64, u64) -> bool>(&self, mut f: F) {
        for &(k, q) in &self.v {
            if !f(k, q) {
                break;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Best-at-the-end array-of-structs stores (binary vs galloping search).
// ---------------------------------------------------------------------------

macro_rules! aos_store {
    ($name:ident, $label:literal, $id:literal, $search:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(Debug, Clone, Default)]
        pub struct $name {
            /// Sorted by key DESCENDING: index 0 = worst, last = best.
            v: Vec<(u64, u64)>,
        }

        impl $name {
            #[inline(always)]
            fn find(&self, key: u64) -> Result<usize, usize> {
                $search(&self.v, key, |e| e.0)
            }
        }

        impl LevelStore for $name {
            const NAME: &'static str = $label;
            const ID: u8 = $id;

            fn with_capacity(levels: usize) -> Self {
                $name {
                    v: Vec::with_capacity(levels),
                }
            }

            #[inline]
            fn set(&mut self, key: u64, qty: u64) -> SetOutcome {
                match self.find(key) {
                    // `remove`/`insert` shift only v[i+1..] / v[i..]: the levels
                    // *better* than this one. For top-of-book activity that is
                    // a handful of elements, not the whole book.
                    Ok(i) if qty == 0 => {
                        self.v.remove(i);
                        SetOutcome::Removed
                    }
                    Ok(i) => {
                        self.v[i].1 = qty;
                        SetOutcome::Updated
                    }
                    Err(_) if qty == 0 => SetOutcome::NoOp,
                    Err(i) => {
                        self.v.insert(i, (key, qty));
                        SetOutcome::Inserted
                    }
                }
            }

            #[inline]
            fn best(&self) -> Option<(u64, u64)> {
                self.v.last().copied()
            }

            fn get(&self, key: u64) -> Option<u64> {
                self.find(key).ok().map(|i| self.v[i].1)
            }

            fn len(&self) -> usize {
                self.v.len()
            }

            fn clear(&mut self) {
                self.v.clear();
            }

            fn visit<F: FnMut(u64, u64) -> bool>(&self, mut f: F) {
                for &(k, q) in self.v.iter().rev() {
                    if !f(k, q) {
                        break;
                    }
                }
            }
        }
    };
}

aos_store!(
    VecBinaryStore,
    "vec-binary",
    3,
    binary_desc,
    "Sorted `Vec<(key, qty)>`, best level at the **end**, full binary search."
);
aos_store!(
    VecGallopStore,
    "vec-gallop",
    4,
    gallop_desc,
    "Sorted `Vec<(key, qty)>`, best level at the **end**, galloping search from the best end."
);

// ---------------------------------------------------------------------------
// Struct-of-arrays store with a branchless scan of the top 8 levels.
// ---------------------------------------------------------------------------

/// Number of top levels checked with a branchless linear scan before galloping.
const SCAN: usize = 8;

/// Keys and quantities in **separate** arrays (struct of arrays), best at the end.
///
/// The search only touches `keys`, so a 64-byte cache line holds 8 candidate
/// prices instead of 4 `(price, qty)` pairs. The top [`SCAN`] keys (exactly one
/// cache line) are compared with a branchless count instead of a data-dependent
/// branch, which removes the branch mispredictions that binary search suffers on
/// random positions. Anything deeper falls back to galloping.
///
/// The cost: an insert or remove moves two arrays instead of one.
#[derive(Debug, Clone, Default)]
pub struct SoaGallopStore {
    keys: Vec<u64>,
    qtys: Vec<u64>,
}

impl SoaGallopStore {
    #[inline(always)]
    fn find(&self, k: u64) -> Result<usize, usize> {
        let keys = &self.keys[..];
        let n = keys.len();
        let t = n.min(SCAN);
        let tail = &keys[n - t..];
        // How many of the top-t levels are strictly better than k. Branch-free:
        // the compiler turns this into compare + setcc + add per element.
        let better = tail.iter().fold(0usize, |acc, &x| acc + (x < k) as usize);
        if better < t {
            // The boundary is inside the scanned window: keys[p..] < k <= keys[p-1].
            let p = n - better;
            if keys[p - 1] == k {
                Ok(p - 1)
            } else {
                Err(p)
            }
        } else if n == t {
            Err(0)
        } else {
            // All top-t levels are better; search the rest (its own last element is
            // the boundary candidate), indices are unchanged because it's a prefix.
            gallop_desc(&keys[..n - t], k, |&x| x)
        }
    }
}

impl LevelStore for SoaGallopStore {
    const NAME: &'static str = "soa-scan-gallop";
    const ID: u8 = 5;

    fn with_capacity(levels: usize) -> Self {
        SoaGallopStore {
            keys: Vec::with_capacity(levels),
            qtys: Vec::with_capacity(levels),
        }
    }

    #[inline]
    fn set(&mut self, key: u64, qty: u64) -> SetOutcome {
        match self.find(key) {
            Ok(i) if qty == 0 => {
                self.keys.remove(i);
                self.qtys.remove(i);
                SetOutcome::Removed
            }
            Ok(i) => {
                self.qtys[i] = qty;
                SetOutcome::Updated
            }
            Err(_) if qty == 0 => SetOutcome::NoOp,
            Err(i) => {
                self.keys.insert(i, key);
                self.qtys.insert(i, qty);
                SetOutcome::Inserted
            }
        }
    }

    #[inline]
    fn best(&self) -> Option<(u64, u64)> {
        Some((*self.keys.last()?, *self.qtys.last()?))
    }

    fn get(&self, key: u64) -> Option<u64> {
        self.find(key).ok().map(|i| self.qtys[i])
    }

    fn len(&self) -> usize {
        self.keys.len()
    }

    fn clear(&mut self) {
        self.keys.clear();
        self.qtys.clear();
    }

    fn visit<F: FnMut(u64, u64) -> bool>(&self, mut f: F) {
        for (k, q) in self.keys.iter().rev().zip(self.qtys.iter().rev()) {
            if !f(*k, *q) {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn searches_agree_with_linear_scan() {
        // Exhaustive for small sizes: every slice length 0..40, every probe key.
        for n in 0..40u64 {
            let s: Vec<u64> = (0..n).rev().map(|i| i * 3 + 10).collect(); // descending
            for k in 0..(n * 3 + 20) {
                let expect = match s.iter().position(|&x| x == k) {
                    Some(i) => Ok(i),
                    None => Err(s.iter().take_while(|&&x| x > k).count()),
                };
                assert_eq!(binary_desc(&s, k, |&x| x), expect, "binary n={n} k={k}");
                assert_eq!(gallop_desc(&s, k, |&x| x), expect, "gallop n={n} k={k}");
                let soa = SoaGallopStore {
                    qtys: vec![1; s.len()],
                    keys: s.clone(),
                };
                assert_eq!(soa.find(k), expect, "soa n={n} k={k}");
            }
        }
    }
}
