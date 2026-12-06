//! # depthbook
//!
//! A Binance spot L2 order book built for low latency and a small memory footprint.
//!
//! * [`fixed`]  — decimal strings to integer ticks, no floating point anywhere.
//! * [`parse`]  — allocation-free parser for depth events, snapshots and combined streams.
//! * [`store`]  — six interchangeable store types for one book side, compared in the README.
//! * [`OrderBook`] — two sides + best bid/ask + invariant checking.
//! * [`sync`]   — the Binance snapshot/diff synchronisation protocol as a pure state machine.
//! * [`audit`]  — live cross-check of our book against Binance's own top-20 stream.
//! * [`capture`] — record/replay file format for live sessions.
//! * [`gen`]    — deterministic synthetic workloads for tests and benchmarks.

pub mod audit;
pub mod capture;
pub mod fixed;
pub mod gen;
pub mod parse;
pub mod rng;
pub mod store;
pub mod sync;

pub use fixed::Scale;
pub use parse::{DepthMsg, MsgKind, ParseError, Parser};
pub use store::{LevelStore, SetOutcome};

/// The store the live client uses. Chosen from the measurements in the README:
/// O(1) dense ladder over a 64k-tick window around the touch, B-tree for the
/// deep tail. Change this one line to swap implementations.
pub type DefaultStore = store::Ladder<16, store::BTreeStore>;

/// A price level: integer price (in `10^-price_decimals` units, i.e. ticks when the
/// scale matches the symbol's tick size) and integer quantity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Level {
    pub price: u64,
    pub qty: u64,
}

impl Level {
    pub const fn new(price: u64, qty: u64) -> Self {
        Level { price, qty }
    }
}

/// Buy or sell side.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Bid,
    Ask,
}

// Key normalisation (see `store` module docs): best = minimum key on both sides.
#[inline(always)]
const fn bid_key(price: u64) -> u64 {
    !price
}
#[inline(always)]
const fn ask_key(price: u64) -> u64 {
    price
}

/// An L2 order book: aggregated quantity per price level, both sides kept in
/// price order, best bid / ask available in O(1).
#[derive(Debug, Clone)]
pub struct OrderBook<S: LevelStore> {
    bids: S,
    asks: S,
    /// Update id the book reflects (snapshot `lastUpdateId`, then each event's `u`).
    pub last_update_id: u64,
}

impl<S: LevelStore> Default for OrderBook<S> {
    fn default() -> Self {
        Self::with_capacity(0)
    }
}

impl<S: LevelStore> OrderBook<S> {
    /// `levels_per_side` pre-sizes the stores (the live client requests 5000-level snapshots).
    pub fn with_capacity(levels_per_side: usize) -> Self {
        OrderBook {
            bids: S::with_capacity(levels_per_side),
            asks: S::with_capacity(levels_per_side),
            last_update_id: 0,
        }
    }

    /// Replace the whole book with a snapshot.
    pub fn apply_snapshot(&mut self, snap: &DepthMsg) {
        self.bids
            .load(&mut snap.bids.iter().map(|l| (bid_key(l.price), l.qty)));
        self.asks
            .load(&mut snap.asks.iter().map(|l| (ask_key(l.price), l.qty)));
        self.last_update_id = snap.last_update_id;
    }

    /// Apply a diff event's levels **without** sequence checks (that is
    /// [`sync::BookSync`]'s job). This is the hot path.
    #[inline]
    pub fn apply_update(&mut self, ev: &DepthMsg) {
        for l in &ev.bids {
            self.bids.set(bid_key(l.price), l.qty);
        }
        for l in &ev.asks {
            self.asks.set(ask_key(l.price), l.qty);
        }
        self.last_update_id = ev.last_update_id;
    }

    /// Set one level. `qty == 0` removes it.
    #[inline]
    pub fn set(&mut self, side: Side, price: u64, qty: u64) -> SetOutcome {
        match side {
            Side::Bid => self.bids.set(bid_key(price), qty),
            Side::Ask => self.asks.set(ask_key(price), qty),
        }
    }

    #[inline]
    pub fn best_bid(&self) -> Option<Level> {
        self.bids.best().map(|(k, q)| Level::new(!k, q))
    }

    #[inline]
    pub fn best_ask(&self) -> Option<Level> {
        self.asks.best().map(|(k, q)| Level::new(k, q))
    }

    /// `best_ask - best_bid` in price units (negative if crossed).
    pub fn spread(&self) -> Option<i128> {
        Some(self.best_ask()?.price as i128 - self.best_bid()?.price as i128)
    }

    pub fn qty_at(&self, side: Side, price: u64) -> Option<u64> {
        match side {
            Side::Bid => self.bids.get(bid_key(price)),
            Side::Ask => self.asks.get(ask_key(price)),
        }
    }

    pub fn bid_len(&self) -> usize {
        self.bids.len()
    }
    pub fn ask_len(&self) -> usize {
        self.asks.len()
    }

    /// Visit levels best-first until `f` returns false.
    pub fn visit(&self, side: Side, mut f: impl FnMut(Level) -> bool) {
        match side {
            Side::Bid => self.bids.visit(|k, q| f(Level::new(!k, q))),
            Side::Ask => self.asks.visit(|k, q| f(Level::new(k, q))),
        }
    }

    /// The best `n` levels of a side, best first (allocates; for display/tests).
    pub fn top(&self, side: Side, n: usize) -> Vec<Level> {
        let mut out = Vec::with_capacity(n.min(self.bid_len().max(self.ask_len())));
        if n > 0 {
            self.visit(side, |l| {
                out.push(l);
                out.len() < n
            });
        }
        out
    }

    /// True if best bid >= best ask, which a correctly synced book never shows.
    pub fn is_crossed(&self) -> bool {
        matches!((self.best_bid(), self.best_ask()), (Some(b), Some(a)) if b.price >= a.price)
    }

    /// Total window re-anchors on both sides (non-zero only for ladder stores).
    pub fn recenters(&self) -> u64 {
        self.bids.recenters() + self.asks.recenters()
    }

    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.last_update_id = 0;
    }

    /// Cost (sum of price × qty) and filled quantity of taking up to `qty` from
    /// `side` — e.g. what a market buy of `qty` would pay walking the asks.
    /// Returned in raw units: price-units × qty-units.
    pub fn sweep_cost(&self, side: Side, qty: u64) -> (u128, u64) {
        let (mut cost, mut left) = (0u128, qty);
        self.visit(side, |l| {
            let take = l.qty.min(left);
            cost += take as u128 * l.price as u128;
            left -= take;
            left > 0
        });
        (cost, qty - left)
    }

    /// Full structural check: strictly ordered on both sides, no zero quantities,
    /// `len` consistent with iteration, `best` equal to the first level.
    /// O(n); used by tests and periodically by the live client.
    pub fn check_invariants(&self) -> Result<(), String> {
        for (side, name) in [(Side::Bid, "bids"), (Side::Ask, "asks")] {
            let mut prev: Option<u64> = None;
            let mut count = 0usize;
            let mut first = None;
            let mut err = None;
            self.visit(side, |l| {
                if first.is_none() {
                    first = Some(l);
                }
                if l.qty == 0 {
                    err = Some(format!("{name}: zero qty at {}", l.price));
                    return false;
                }
                if let Some(p) = prev {
                    let ordered = match side {
                        Side::Bid => l.price < p,
                        Side::Ask => l.price > p,
                    };
                    if !ordered {
                        err = Some(format!("{name}: {} after {p} breaks order", l.price));
                        return false;
                    }
                }
                prev = Some(l.price);
                count += 1;
                true
            });
            if let Some(e) = err {
                return Err(e);
            }
            let (len, best) = match side {
                Side::Bid => (self.bid_len(), self.best_bid()),
                Side::Ask => (self.ask_len(), self.best_ask()),
            };
            if count != len {
                return Err(format!("{name}: len {len} but iterated {count}"));
            }
            if best != first {
                return Err(format!("{name}: best {best:?} but first level {first:?}"));
            }
        }
        Ok(())
    }
}
