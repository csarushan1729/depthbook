//! The Binance synchronisation protocol, including the unhappy paths: stale
//! snapshots, gaps while live, gaps inside the buffer, duplicates, crossed books,
//! and a randomised lossy-network simulation checked against an oracle at every
//! applied event.

use depthbook::gen::{generate, GenConfig, Workload};
use depthbook::rng::Rng;
use depthbook::store::BTreeStore;
use depthbook::sync::{Action, BookSync, Reason, SyncState};
use depthbook::{DefaultStore, DepthMsg, Level, MsgKind, OrderBook, Parser, Scale, Side};

fn workload() -> Workload {
    generate(&GenConfig::new(200, 3, 400, 42))
}

/// Book state (as a snapshot message) after applying `updates[..n]`.
fn snapshot_after(w: &Workload, n: usize) -> DepthMsg {
    let mut b: OrderBook<BTreeStore> = OrderBook::default();
    b.apply_snapshot(&w.snapshot);
    for ev in &w.updates[..n] {
        b.apply_update(ev);
    }
    DepthMsg {
        kind: MsgKind::Snapshot,
        event_time: 0,
        first_update_id: b.last_update_id,
        last_update_id: b.last_update_id,
        bids: b.top(Side::Bid, usize::MAX),
        asks: b.top(Side::Ask, usize::MAX),
    }
}

fn assert_final(sync: &BookSync<DefaultStore>, w: &Workload) {
    assert_eq!(sync.book.top(Side::Bid, usize::MAX), w.final_bids);
    assert_eq!(sync.book.top(Side::Ask, usize::MAX), w.final_asks);
    sync.book.check_invariants().unwrap();
}

#[test]
fn happy_path_with_buffered_events() {
    let w = workload();
    let mut s = BookSync::<DefaultStore>::new(256);
    // Stream starts before the snapshot is fetched: first event asks for one.
    assert_eq!(
        s.on_update(&w.updates[0]),
        Action::NeedSnapshot(Reason::Initial)
    );
    for ev in &w.updates[1..10] {
        assert_eq!(s.on_update(ev), Action::Buffered);
    }
    // Snapshot taken after event 5: events 0..5 are stale, 5..10 replayed.
    let snap = snapshot_after(&w, 5);
    assert_eq!(s.on_snapshot(&snap), Action::Synced { replayed: 5 });
    assert_eq!(s.stats.stale, 5);
    assert_eq!(s.state(), SyncState::Live);
    for ev in &w.updates[10..] {
        assert_eq!(s.on_update(ev), Action::Applied);
    }
    assert_final(&s, &w);
}

#[test]
fn snapshot_too_old_is_refetched() {
    let w = workload();
    let mut s = BookSync::<DefaultStore>::new(256);
    // We only start receiving at event 20.
    s.on_update(&w.updates[20]);
    let old = snapshot_after(&w, 3);
    assert!(matches!(
        s.on_snapshot(&old),
        Action::NeedSnapshot(Reason::SnapshotTooOld { .. })
    ));
    assert_eq!(s.state(), SyncState::Buffering);
    for ev in &w.updates[21..30] {
        s.on_update(ev);
    }
    assert_eq!(
        s.on_snapshot(&snapshot_after(&w, 25)),
        Action::Synced { replayed: 5 }
    );
    for ev in &w.updates[30..] {
        s.on_update(ev);
    }
    assert_final(&s, &w);
}

#[test]
fn snapshot_exactly_one_before_first_event_is_accepted() {
    // L == U_first - 1 is contiguous. The literal docs wording ("L < U => too old")
    // would reject it; we must not.
    let w = workload();
    let mut s = BookSync::<DefaultStore>::new(256);
    s.on_update(&w.updates[10]);
    let snap = snapshot_after(&w, 10);
    assert_eq!(snap.last_update_id + 1, w.updates[10].first_update_id);
    assert_eq!(s.on_snapshot(&snap), Action::Synced { replayed: 1 });
    for ev in &w.updates[11..] {
        s.on_update(ev);
    }
    assert_final(&s, &w);
}

#[test]
fn first_event_may_straddle_the_snapshot() {
    // Snapshot id inside an event's [U, u] range: that event is applied whole.
    let w = workload();
    let ev = &w.updates[50];
    assert!(
        ev.last_update_id > ev.first_update_id,
        "need a multi-id event"
    );
    let mut snap = snapshot_after(&w, 50);
    // Pretend the snapshot was taken mid-event at U: its book is the state
    // before the event, its id points inside the event.
    snap.last_update_id = ev.first_update_id;
    snap.first_update_id = ev.first_update_id;
    let mut s = BookSync::<DefaultStore>::new(256);
    s.on_update(ev);
    assert_eq!(s.on_snapshot(&snap), Action::Synced { replayed: 1 });
    for ev in &w.updates[51..] {
        assert_eq!(s.on_update(ev), Action::Applied);
    }
    assert_final(&s, &w);
}

#[test]
fn gap_while_live_triggers_resync_and_recovers() {
    let w = workload();
    let mut s = BookSync::<DefaultStore>::new(256);
    s.on_update(&w.updates[0]);
    s.on_snapshot(&snapshot_after(&w, 0));
    for ev in &w.updates[1..100] {
        s.on_update(ev);
    }
    // Event 100 is lost.
    let a = s.on_update(&w.updates[101]);
    assert_eq!(
        a,
        Action::NeedSnapshot(Reason::Gap {
            expected: w.updates[99].last_update_id + 1,
            got: w.updates[101].first_update_id
        })
    );
    assert_eq!(s.state(), SyncState::Buffering);
    assert_eq!(s.book.bid_len(), 0, "a gapped book must not be served");
    for ev in &w.updates[102..110] {
        assert_eq!(s.on_update(ev), Action::Buffered);
    }
    assert_eq!(
        s.on_snapshot(&snapshot_after(&w, 104)),
        Action::Synced { replayed: 6 }
    );
    for ev in &w.updates[110..] {
        s.on_update(ev);
    }
    assert_final(&s, &w);
    assert_eq!(s.stats.gaps, 1);
}

#[test]
fn duplicates_and_stale_events_are_ignored() {
    let w = workload();
    let mut s = BookSync::<DefaultStore>::new(256);
    s.on_update(&w.updates[0]);
    s.on_snapshot(&snapshot_after(&w, 0));
    for (i, ev) in w.updates.iter().enumerate().skip(1) {
        assert_eq!(s.on_update(ev), Action::Applied);
        if i % 7 == 0 {
            assert_eq!(s.on_update(ev), Action::Stale); // redelivered
            assert_eq!(s.on_update(&w.updates[i - 3]), Action::Stale); // reordered old
        }
    }
    assert_final(&s, &w);
    // An older snapshot arriving late must not roll the book back.
    assert_eq!(s.on_snapshot(&snapshot_after(&w, 10)), Action::Stale);
    assert_final(&s, &w);
}

#[test]
fn gap_inside_buffer_keeps_newer_events() {
    let w = workload();
    let mut s = BookSync::<DefaultStore>::new(256);
    s.on_update(&w.updates[0]);
    for ev in &w.updates[1..5] {
        s.on_update(ev);
    }
    // updates[5] lost while buffering
    for ev in &w.updates[6..12] {
        s.on_update(ev);
    }
    let a = s.on_snapshot(&snapshot_after(&w, 2));
    assert!(
        matches!(a, Action::NeedSnapshot(Reason::Gap { .. })),
        "{a:?}"
    );
    assert_eq!(s.buffered(), 6, "events after the hole are kept");
    assert_eq!(
        s.on_snapshot(&snapshot_after(&w, 8)),
        Action::Synced { replayed: 4 }
    );
    for ev in &w.updates[12..] {
        s.on_update(ev);
    }
    assert_final(&s, &w);
}

#[test]
fn crossed_book_forces_resync() {
    let mut s = BookSync::<DefaultStore>::new(8);
    let ev = |u: u64, bids: Vec<Level>, asks: Vec<Level>| DepthMsg {
        kind: MsgKind::DepthUpdate,
        event_time: 0,
        first_update_id: u,
        last_update_id: u,
        bids,
        asks,
    };
    s.on_update(&ev(11, vec![], vec![]));
    let snap = DepthMsg {
        kind: MsgKind::Snapshot,
        event_time: 0,
        first_update_id: 10,
        last_update_id: 10,
        bids: vec![Level::new(100, 1)],
        asks: vec![Level::new(101, 1)],
    };
    assert_eq!(s.on_snapshot(&snap), Action::Synced { replayed: 1 });
    let a = s.on_update(&ev(12, vec![Level::new(105, 1)], vec![]));
    assert_eq!(a, Action::NeedSnapshot(Reason::Crossed));
    assert_eq!(s.stats.crossed, 1);
}

/// Lossy network simulation: random drops, duplicates, reorders and stale or
/// fresh snapshots. Whenever the sync reports `Applied`/`Synced`, the book must
/// equal the oracle state at that id exactly.
#[test]
fn randomised_lossy_network() {
    let w = generate(&GenConfig::new(60, 2, 1_500, 5));
    // Oracle states keyed by event index (state after updates[..n]).
    let mut states: Vec<DepthMsg> = Vec::with_capacity(w.updates.len() + 1);
    let mut oracle: OrderBook<BTreeStore> = OrderBook::default();
    oracle.apply_snapshot(&w.snapshot);
    let as_snap = |b: &OrderBook<BTreeStore>| DepthMsg {
        kind: MsgKind::Snapshot,
        event_time: 0,
        first_update_id: b.last_update_id,
        last_update_id: b.last_update_id,
        bids: b.top(Side::Bid, usize::MAX),
        asks: b.top(Side::Ask, usize::MAX),
    };
    states.push(as_snap(&oracle));
    for ev in &w.updates {
        oracle.apply_update(ev);
        states.push(as_snap(&oracle));
    }
    let id_to_state = |id: u64| {
        states
            .binary_search_by_key(&id, |s| s.last_update_id)
            .ok()
            .map(|i| &states[i])
    };

    for seed in 0..25 {
        let mut rng = Rng::new(seed);
        let mut s = BookSync::<DefaultStore>::new(64);
        let mut pending_snapshot = false;
        let mut checks = 0;
        let mut i = 0usize;
        while i < w.updates.len() {
            // Network effects.
            let ev = if rng.chance(0.02) {
                i += 1; // dropped
                continue;
            } else if rng.chance(0.03) && i > 3 {
                &w.updates[i - 1 - rng.below(3) as usize] // late duplicate
            } else {
                i += 1;
                &w.updates[i - 1]
            };
            let a = s.on_update(ev);
            if let Action::NeedSnapshot(_) = a {
                pending_snapshot = true;
            }
            // The REST snapshot arrives a little later, sometimes outdated.
            if pending_snapshot && rng.chance(0.3) {
                let lag = rng.below(6) as usize;
                let snap = &states[i.saturating_sub(lag)];
                match s.on_snapshot(snap) {
                    Action::NeedSnapshot(_) => {}
                    _ => pending_snapshot = false,
                }
            }
            if s.is_live() {
                let want =
                    id_to_state(s.book.last_update_id).expect("live id must be an event boundary");
                assert_eq!(
                    s.book.top(Side::Bid, usize::MAX),
                    want.bids,
                    "seed {seed} at {i}"
                );
                assert_eq!(
                    s.book.top(Side::Ask, usize::MAX),
                    want.asks,
                    "seed {seed} at {i}"
                );
                checks += 1;
            }
        }
        assert!(checks > 100, "seed {seed}: too few live checks ({checks})");
    }
}

/// Full pipeline from Binance-format JSON text: parse -> sync -> book.
#[test]
fn end_to_end_from_json() {
    let w = generate(&GenConfig::new(1_000, 5, 2_000, 77));
    let scale = Scale::new(2, 8);
    let parser = Parser::new(scale);
    let lines: Vec<String> = w
        .updates
        .iter()
        .map(|u| depthbook::parse::to_json(u, scale, "BTCUSDT"))
        .collect();
    let snap_json = depthbook::parse::to_json(&w.snapshot, scale, "BTCUSDT");

    let mut s = BookSync::<DefaultStore>::new(1_000);
    let mut msg = DepthMsg::default();
    let mut snap = DepthMsg::default();
    for (i, line) in lines.iter().enumerate() {
        assert_eq!(
            parser.parse(line.as_bytes(), &mut msg).unwrap(),
            MsgKind::DepthUpdate
        );
        if let Action::NeedSnapshot(_) = s.on_update(&msg) {
            assert_eq!(i, 0);
            parser.parse(snap_json.as_bytes(), &mut snap).unwrap();
            assert_eq!(s.on_snapshot(&snap), Action::Synced { replayed: 1 });
        }
    }
    assert_final(&s, &w);
}
