//! Deterministic synthetic Binance-style workloads.
//!
//! The generator keeps its own model of the book and emits a snapshot followed by
//! a gap-free stream of `depthUpdate` events that is *valid*: no crossed book, each
//! price at most once per side per event, ids contiguous. Because the model is
//! independent of every store, its final state is also an end-to-end test oracle.
//!
//! The knobs that matter for data-structure choice are exposed:
//!
//! * `depth` — levels per side (book size),
//! * `max_gap` — spacing between adjacent levels in ticks (1 = every tick
//!   occupied, "dense"; 40 = gaps of 1–40, mean ~20, close to the 23 ticks
//!   measured on BTCUSDT: "sparse"),
//! * `top_bias` — how concentrated activity is near the best price. The rank of
//!   the touched level follows a mixture: mostly the top few levels (exponential,
//!   mean 3), some in the top 200, and a uniform tail over the whole book.
//!   This is a modelling assumption, and real BTCUSDT/ETHUSDT flow turned out to be
//!   much less concentrated (README §4.7; run `bench profile` on a capture).

use crate::parse::{DepthMsg, MsgKind};
use crate::rng::Rng;
use crate::Level;

#[derive(Debug, Clone)]
pub struct GenConfig {
    pub depth: usize,
    pub max_gap: u64,
    pub mean_levels_per_msg: u64,
    pub messages: usize,
    /// Probability that a touched level is drawn from the top few levels.
    pub top_bias: f64,
    /// Probability that it is drawn uniformly from the top 200 (else: whole book).
    pub mid_bias: f64,
    pub seed: u64,
    /// Initial mid price in ticks.
    pub mid: u64,
}

impl GenConfig {
    pub fn new(depth: usize, max_gap: u64, messages: usize, seed: u64) -> Self {
        GenConfig {
            depth,
            max_gap: max_gap.max(1),
            mean_levels_per_msg: 12,
            messages,
            top_bias: 0.80,
            mid_bias: 0.15,
            seed,
            mid: 10_000_000, // $100,000.00 at 2 price decimals
        }
    }
}

/// Snapshot + updates + the state the book must be in after applying them.
#[derive(Debug, Clone)]
pub struct Workload {
    pub config: GenConfig,
    pub snapshot: DepthMsg,
    pub updates: Vec<DepthMsg>,
    /// Expected final book, best first.
    pub final_bids: Vec<Level>,
    pub final_asks: Vec<Level>,
}

impl Workload {
    pub fn total_levels(&self) -> usize {
        self.updates.iter().map(DepthMsg::levels).sum()
    }
}

/// One side of the generator's model: keys sorted DESCENDING, best at the end
/// (same normalisation as the stores: bids key = !price, asks key = price).
struct ModelSide {
    v: Vec<(u64, u64)>,
    bid: bool,
}

impl ModelSide {
    fn key(&self, price: u64) -> u64 {
        if self.bid {
            !price
        } else {
            price
        }
    }
    fn price(&self, key: u64) -> u64 {
        if self.bid {
            !key
        } else {
            key
        }
    }
    /// Key of the level with the given rank (0 = best).
    fn key_at_rank(&self, r: usize) -> u64 {
        self.v[self.v.len() - 1 - r].0
    }
    fn best_price(&self) -> Option<u64> {
        self.v.last().map(|e| self.price(e.0))
    }
    fn set(&mut self, key: u64, qty: u64) {
        match self.v.binary_search_by(|e| key.cmp(&e.0)) {
            Ok(i) if qty == 0 => {
                self.v.remove(i);
            }
            Ok(i) => self.v[i].1 = qty,
            Err(_) if qty == 0 => {}
            Err(i) => self.v.insert(i, (key, qty)),
        }
    }
    fn levels_best_first(&self) -> Vec<Level> {
        self.v
            .iter()
            .rev()
            .map(|&(k, q)| Level::new(self.price(k), q))
            .collect()
    }
}

fn random_qty(rng: &mut Rng) -> u64 {
    // Log-uniform over ~6 orders of magnitude, like real resting sizes.
    let magnitude = 10u64.pow(1 + rng.below(6) as u32);
    1 + rng.below(magnitude)
}

pub fn generate(cfg: &GenConfig) -> Workload {
    let mut rng = Rng::new(cfg.seed);
    let mut bids = ModelSide {
        v: Vec::with_capacity(cfg.depth * 2),
        bid: true,
    };
    let mut asks = ModelSide {
        v: Vec::with_capacity(cfg.depth * 2),
        bid: false,
    };

    // --- snapshot: walk outwards from the mid with random gaps ---------------
    // Generated best-first, then reversed so the best ends up at the back.
    let mut p = cfg.mid;
    for _ in 0..cfg.depth {
        bids.v.push((!p, random_qty(&mut rng)));
        p -= rng.range(1, cfg.max_gap);
    }
    bids.v.reverse();
    let mut p = cfg.mid + rng.range(1, cfg.max_gap);
    for _ in 0..cfg.depth {
        asks.v.push((p, random_qty(&mut rng)));
        p += rng.range(1, cfg.max_gap);
    }
    asks.v.reverse();
    let mut last_id: u64 = 1_000_000;
    let snapshot = DepthMsg {
        kind: MsgKind::Snapshot,
        event_time: 0,
        first_update_id: last_id,
        last_update_id: last_id,
        bids: bids.levels_best_first(),
        asks: asks.levels_best_first(),
    };

    // --- updates ---------------------------------------------------------------
    let mut updates = Vec::with_capacity(cfg.messages);
    let mut touched: Vec<(bool, u64)> = Vec::new();
    let mut time = 1_700_000_000_000u64;
    for _ in 0..cfg.messages {
        let k = rng.range(1, cfg.mean_levels_per_msg * 2 - 1);
        let mut msg = DepthMsg {
            kind: MsgKind::DepthUpdate,
            ..Default::default()
        };
        touched.clear();
        for _ in 0..k {
            let is_bid = rng.chance(0.5);
            let (side, other) = if is_bid {
                (&mut bids, &asks)
            } else {
                (&mut asks, &bids)
            };
            if let Some((price, qty)) = pick_op(&mut rng, cfg, side, other) {
                if touched.contains(&(is_bid, price)) {
                    continue; // Binance aggregates: one entry per price per event
                }
                touched.push((is_bid, price));
                side.set(side.key(price), qty);
                let out = if is_bid { &mut msg.bids } else { &mut msg.asks };
                out.push(Level::new(price, qty));
            }
        }
        time += 100;
        msg.event_time = time;
        msg.first_update_id = last_id + 1;
        last_id += 1 + rng.below(3 * k); // Binance ids advance by internal updates
        msg.last_update_id = last_id;
        updates.push(msg);
    }

    Workload {
        config: cfg.clone(),
        snapshot,
        updates,
        final_bids: bids.levels_best_first(),
        final_asks: asks.levels_best_first(),
    }
}

/// Choose one level change on `side`. Returns `(price, new_qty)`; qty 0 = delete.
fn pick_op(
    rng: &mut Rng,
    cfg: &GenConfig,
    side: &ModelSide,
    other: &ModelSide,
) -> Option<(u64, u64)> {
    let n = side.v.len();
    let deficit = (cfg.depth as f64 - n as f64) / cfg.depth.max(1) as f64;
    let p_insert = (0.35 + 0.6 * deficit).clamp(0.05, 0.95);
    let u = rng.unit();
    let mut delete = u >= p_insert && u < p_insert + 0.30;
    if n == 0 || u < p_insert {
        if let Some(op) = pick_insert(rng, cfg, side, other) {
            return Some(op);
        }
        if n == 0 {
            return None;
        }
        // No free tick where we wanted to insert: modify instead. (Falling
        // through to a delete here would bias the book to shrink below `depth`.)
        delete = false;
    }
    let r = (pick_rank(rng, cfg, n) as usize).min(n - 1);
    let price = side.price(side.key_at_rank(r));
    if delete {
        Some((price, 0))
    } else {
        Some((price, random_qty(rng)))
    }
}

fn pick_rank(rng: &mut Rng, cfg: &GenConfig, n: usize) -> u64 {
    let u = rng.unit();
    if u < cfg.top_bias {
        rng.geometric(3.0)
    } else if u < cfg.top_bias + cfg.mid_bias {
        rng.below((n as u64).clamp(1, 200))
    } else {
        rng.below(n as u64 + 1)
    }
}

/// A new price at a random rank, strictly between two existing levels (or beyond
/// the worst, or improving the best without crossing the other side). On a dense
/// grid the chosen spot is often full, so scan up to 256 ranks deeper for a hole.
fn pick_insert(
    rng: &mut Rng,
    cfg: &GenConfig,
    side: &ModelSide,
    other: &ModelSide,
) -> Option<(u64, u64)> {
    let n = side.v.len();
    let r0 = (pick_rank(rng, cfg, n) as usize).min(n);
    for r in r0..=(r0 + 256).min(n) {
        if let Some((lo, hi)) = open_interval(cfg, side, other, r) {
            if hi > lo + 1 {
                let price = side.price(rng.range(lo + 1, hi - 1));
                if price != 0 {
                    return Some((price, random_qty(rng)));
                }
            }
        }
    }
    None
}

/// Open key interval `(lo, hi)` in which a new level of rank `r` could go.
fn open_interval(
    cfg: &GenConfig,
    side: &ModelSide,
    other: &ModelSide,
    r: usize,
) -> Option<(u64, u64)> {
    let n = side.v.len();
    Some(if n == 0 {
        let anchor = match other.best_price() {
            Some(p) if side.bid => !(p.checked_sub(1)?),
            Some(p) => p.checked_add(1)?,
            None => side.key(cfg.mid),
        };
        (anchor.checked_sub(1)?, anchor.checked_add(cfg.max_gap)?)
    } else if r == 0 {
        // Improve the best, but never cross the opposite best.
        let best = side.key_at_rank(0);
        let limit = match other.best_price() {
            Some(p) => side.key(p), // keys must stay strictly greater than this
            None => best.saturating_sub(cfg.max_gap + 1),
        };
        (limit.max(best.saturating_sub(cfg.max_gap + 1)), best)
    } else if r == n {
        let worst = side.key_at_rank(n - 1);
        (worst, worst.checked_add(cfg.max_gap + 1)?)
    } else {
        (side.key_at_rank(r - 1), side.key_at_rank(r))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_book_is_never_crossed_and_ids_are_contiguous() {
        for seed in 0..5 {
            let w = generate(&GenConfig::new(200, 3, 2_000, seed));
            let mut prev = w.snapshot.last_update_id;
            for u in &w.updates {
                assert_eq!(u.first_update_id, prev + 1);
                assert!(u.last_update_id >= u.first_update_id);
                prev = u.last_update_id;
            }
            let (b, a) = (w.final_bids[0].price, w.final_asks[0].price);
            assert!(b < a, "crossed: {b} >= {a}");
            assert!(w.final_bids.windows(2).all(|p| p[0].price > p[1].price));
            assert!(w.final_asks.windows(2).all(|p| p[0].price < p[1].price));
        }
    }

    #[test]
    fn book_size_stays_near_target_depth() {
        for &(depth, gap) in &[(500usize, 1u64), (2_000, 20), (2_000, 40)] {
            let w = generate(&GenConfig::new(depth, gap, 20_000, 1));
            for side in [&w.final_bids, &w.final_asks] {
                let n = side.len() as f64;
                assert!(
                    (n / depth as f64 - 1.0).abs() < 0.25,
                    "depth {depth} gap {gap}: {n} levels"
                );
            }
        }
    }
}
