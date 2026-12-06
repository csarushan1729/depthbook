//! Differential tests: every store implementation must behave *identically* to the
//! `BTreeMap` oracle on the same operation sequence — after every single operation
//! for the randomised "chaos" sequences, and after every event for realistic
//! generated workloads.

use depthbook::gen::{generate, GenConfig};
use depthbook::rng::Rng;
use depthbook::store::*;
use depthbook::{Level, OrderBook, Side};

/// Run a generic test body against every store type (plus small ladders, whose
/// tiny windows force constant recentring and overflow traffic).
macro_rules! for_all_stores {
    ($f:ident) => {{
        $f::<NaiveVecStore>();
        $f::<VecBinaryStore>();
        $f::<VecGallopStore>();
        $f::<SoaGallopStore>();
        $f::<Ladder<6>>(); // W = 64: pathological, recentres all the time
        $f::<Ladder<8>>();
        $f::<Ladder<12>>();
        $f::<Ladder<16>>();
        $f::<Ladder<6, BTreeStore>>();
        $f::<Ladder<16, BTreeStore>>();
    }};
}

fn full<S: LevelStore>(s: &S) -> Vec<(u64, u64)> {
    let mut v = Vec::new();
    s.visit(|k, q| {
        v.push((k, q));
        true
    });
    v
}

// --------------------------------------------------------------------------
// 1. Chaos: arbitrary keys, removals of absent levels, extreme values, big jumps.
// --------------------------------------------------------------------------

fn chaos<S: LevelStore>() {
    for seed in 0..40u64 {
        let mut rng = Rng::new(seed);
        let mut store = S::with_capacity(16);
        let mut oracle = BTreeStore::with_capacity(0);
        // Each seed picks a regime so we cover tiny, clustered and huge key ranges.
        let (base, spread): (u64, u64) = match seed % 5 {
            0 => (1_000_000, 50),                // dense cluster
            1 => (1_000_000, 100_000),           // wide
            2 => (0, 300),                       // near zero (saturating paths)
            3 => (u64::MAX - 400, 400),          // near u64::MAX (overflow paths)
            _ => (rng.next_u64() >> 1, 1 << 40), // huge range
        };
        let mut drift = 0u64;
        for step in 0..3_000 {
            if step % 500 == 499 {
                drift = rng.below(spread.max(1)); // sudden market jump
            }
            let key = base.saturating_add((drift + rng.below(spread + 1)).min(spread));
            let qty = if rng.chance(0.4) {
                0
            } else {
                1 + rng.below(1000)
            };
            let got = store.set(key, qty);
            let want = oracle.set(key, qty);
            assert_eq!(
                got,
                want,
                "{} seed {seed} step {step}: set({key},{qty})",
                S::NAME
            );
            assert_eq!(store.len(), oracle.len(), "{} len", S::NAME);
            assert_eq!(
                store.best(),
                oracle.best(),
                "{} best seed {seed} step {step}",
                S::NAME
            );
            assert_eq!(store.get(key), oracle.get(key), "{} get", S::NAME);
            if step % 97 == 0 {
                assert_eq!(
                    full(&store),
                    full(&oracle),
                    "{} full seed {seed} step {step}",
                    S::NAME
                );
            }
        }
        assert_eq!(full(&store), full(&oracle), "{} final seed {seed}", S::NAME);
        store.clear();
        assert!(store.is_empty() && store.best().is_none());
        assert_eq!(full(&store), vec![]);
    }
}

#[test]
fn chaos_all_stores() {
    for_all_stores!(chaos);
}

// --------------------------------------------------------------------------
// 2. Bulk load (snapshots): unsorted input, duplicates, zero quantities.
// --------------------------------------------------------------------------

fn load_semantics<S: LevelStore>() {
    let mut rng = Rng::new(7);
    for round in 0..30 {
        let n = rng.below(500) as usize;
        let levels: Vec<(u64, u64)> = (0..n)
            .map(|_| {
                (
                    5_000 + rng.below(800),
                    if rng.chance(0.1) {
                        0
                    } else {
                        1 + rng.below(99)
                    },
                )
            })
            .collect();
        let mut store = S::with_capacity(4);
        store.set(1, 1); // pre-existing content must be wiped by load
        store.load(&mut levels.iter().copied());
        // Expected: sequential sets on an empty map (later duplicates win).
        let mut oracle = BTreeStore::with_capacity(0);
        for &(k, q) in &levels {
            oracle.set(k, q);
        }
        assert_eq!(full(&store), full(&oracle), "{} round {round}", S::NAME);
        // A store must keep working normally after a load.
        for _ in 0..200 {
            let (k, q) = (4_900 + rng.below(1000), rng.below(3));
            assert_eq!(store.set(k, q), oracle.set(k, q), "{}", S::NAME);
        }
        assert_eq!(full(&store), full(&oracle), "{} after load+ops", S::NAME);
    }
}

#[test]
fn load_semantics_all_stores() {
    for_all_stores!(load_semantics);
}

// --------------------------------------------------------------------------
// 3. Realistic workloads through the OrderBook, top-of-book checked every event.
// --------------------------------------------------------------------------

fn workload<S: LevelStore>() {
    let configs = [
        GenConfig::new(50, 1, 3_000, 1),     // small, dense
        GenConfig::new(1_000, 1, 3_000, 2),  // dense: every tick occupied
        GenConfig::new(1_000, 40, 3_000, 3), // sparse, BTCUSDT-like grid
        GenConfig::new(5_000, 10, 1_500, 4), // Binance snapshot size
    ];
    for cfg in configs {
        let w = generate(&cfg);
        let mut book: OrderBook<S> = OrderBook::with_capacity(cfg.depth);
        let mut oracle: OrderBook<BTreeStore> = OrderBook::with_capacity(0);
        book.apply_snapshot(&w.snapshot);
        oracle.apply_snapshot(&w.snapshot);
        book.check_invariants().unwrap();
        for (i, ev) in w.updates.iter().enumerate() {
            book.apply_update(ev);
            oracle.apply_update(ev);
            assert_eq!(book.best_bid(), oracle.best_bid(), "{} ev {i}", S::NAME);
            assert_eq!(book.best_ask(), oracle.best_ask(), "{} ev {i}", S::NAME);
            assert!(!book.is_crossed(), "{} crossed at ev {i}", S::NAME);
            if i % 250 == 0 {
                book.check_invariants()
                    .unwrap_or_else(|e| panic!("{}: {e}", S::NAME));
                assert_eq!(book.top(Side::Bid, 50), oracle.top(Side::Bid, 50));
            }
        }
        book.check_invariants().unwrap();
        // Compare against the generator's independent model, not just the oracle.
        assert_eq!(
            book.top(Side::Bid, usize::MAX),
            w.final_bids,
            "{} final bids",
            S::NAME
        );
        assert_eq!(
            book.top(Side::Ask, usize::MAX),
            w.final_asks,
            "{} final asks",
            S::NAME
        );
        assert_eq!(
            book.last_update_id,
            w.updates.last().unwrap().last_update_id
        );
    }
}

#[test]
fn realistic_workloads_all_stores() {
    for_all_stores!(workload);
    workload::<BTreeStore>(); // the oracle must also agree with the generator model
}

// --------------------------------------------------------------------------
// 4. OrderBook-level behaviour.
// --------------------------------------------------------------------------

#[test]
fn bids_and_asks_are_ordered_in_opposite_directions() {
    let mut b: OrderBook<SoaGallopStore> = OrderBook::with_capacity(8);
    for p in [100, 98, 99, 97] {
        b.set(Side::Bid, p, 1);
    }
    for p in [103, 101, 102] {
        b.set(Side::Ask, p, 2);
    }
    assert_eq!(b.best_bid(), Some(Level::new(100, 1)));
    assert_eq!(b.best_ask(), Some(Level::new(101, 2)));
    assert_eq!(b.spread(), Some(1));
    let bids: Vec<u64> = b.top(Side::Bid, 10).iter().map(|l| l.price).collect();
    let asks: Vec<u64> = b.top(Side::Ask, 2).iter().map(|l| l.price).collect();
    assert_eq!(bids, vec![100, 99, 98, 97]);
    assert_eq!(asks, vec![101, 102]);
    // Remove the best bid: next level becomes best.
    assert_eq!(b.set(Side::Bid, 100, 0), SetOutcome::Removed);
    assert_eq!(b.best_bid().unwrap().price, 99);
    // Removing a level that does not exist is a no-op, as Binance specifies.
    assert_eq!(b.set(Side::Ask, 555, 0), SetOutcome::NoOp);
    // Market buy of 5 walks 101(2) + 102(2) + 103(1).
    assert_eq!(b.sweep_cost(Side::Ask, 5), (101 * 2 + 102 * 2 + 103, 5));
    assert_eq!(b.sweep_cost(Side::Ask, 100).1, 6);
    b.check_invariants().unwrap();
}

#[test]
fn snapshot_replaces_everything() {
    let w = generate(&GenConfig::new(300, 5, 500, 9));
    let mut b: OrderBook<Ladder<12>> = OrderBook::with_capacity(300);
    b.apply_snapshot(&w.snapshot);
    for ev in &w.updates {
        b.apply_update(ev);
    }
    b.apply_snapshot(&w.snapshot); // must wipe all post-snapshot changes
    assert_eq!(b.top(Side::Bid, usize::MAX), w.snapshot.bids);
    assert_eq!(b.top(Side::Ask, usize::MAX), w.snapshot.asks);
    assert_eq!(b.last_update_id, w.snapshot.last_update_id);
}

#[test]
fn ladder_recentres_rarely_on_realistic_flow() {
    let w = generate(&GenConfig::new(2_000, 2, 20_000, 11));
    let mut store = Ladder::<16>::with_capacity(2_000);
    let mut ev_count = 0u64;
    store.load(&mut w.snapshot.asks.iter().map(|l| (l.price, l.qty)));
    for ev in &w.updates {
        for l in &ev.asks {
            store.set(l.price, l.qty);
            ev_count += 1;
        }
    }
    assert!(
        store.recenters * 1000 < ev_count,
        "{} recentres for {ev_count} updates",
        store.recenters
    );
}
