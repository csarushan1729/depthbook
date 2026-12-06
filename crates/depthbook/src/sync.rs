//! Binance snapshot + diff synchronisation as a pure ("sans-IO") state machine.
//!
//! The protocol (Binance spot docs, "How to manage a local order book correctly"):
//!
//! 1. Open the diff stream and **buffer** events; note `U` of the first one.
//! 2. Fetch a REST snapshot (`lastUpdateId = L`).
//! 3. If the snapshot is older than the first buffered event, fetch again.
//! 4. Drop buffered events with `u <= L`; the first remaining one must straddle `L`.
//! 5. Apply the rest; afterwards every event must satisfy `U == previous u + 1`.
//!    A larger `U` means events were missed: throw the book away and restart.
//!
//! This module performs no I/O. The caller feeds it events and snapshots and
//! reacts to the returned [`Action`] (e.g. by fetching a snapshot). That makes
//! every edge case — stale snapshot, gap during replay, gap while live, duplicate
//! delivery — unit-testable without a network, and the same code runs in the live
//! client, the replay benchmark and the tests.
//!
//! ### Three deliberate precisions of the documented wording
//!
//! * The docs say a snapshot is too old if `L < U_first`. But a snapshot with
//!   `L == U_first - 1` is exactly contiguous with the first event and is valid,
//!   so we only refetch when `L + 1 < U_first`. (The literal rule would discard a
//!   perfectly good snapshot.)
//! * The docs say the first applied event should have `L` within `[U, u]`. The
//!   precise condition is `U <= L + 1 <= u`; an event with `U == L + 1` is
//!   contiguous and must be accepted, not treated as a gap.
//! * The docs ignore an event when `u < local id`; we also ignore `u == local id`
//!   (a duplicate of the event just applied), which is always safe.

use crate::parse::DepthMsg;
use crate::store::LevelStore;
use crate::OrderBook;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncState {
    /// Not synced: events are buffered until a usable snapshot arrives.
    Buffering,
    /// Book is valid and being updated.
    Live,
}

/// Why a (new) snapshot is needed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// First event received after start/reset.
    Initial,
    /// Snapshot's `lastUpdateId` predates the first buffered event.
    SnapshotTooOld {
        last_update_id: u64,
        first_buffered: u64,
    },
    /// Events were missed (`U > local + 1`).
    Gap { expected: u64, got: u64 },
    /// The book became crossed: corrupted state, resync defensively.
    Crossed,
}

/// What the caller should do / what happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// Event applied to the live book.
    Applied,
    /// Event was older than the book (or a duplicate); ignored.
    Stale,
    /// Not synced yet; event buffered. A snapshot request is already outstanding.
    Buffered,
    /// Fetch a REST snapshot and pass it to [`BookSync::on_snapshot`].
    NeedSnapshot(Reason),
    /// Snapshot accepted and `replayed` buffered events applied: book is live.
    Synced { replayed: usize },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SyncStats {
    pub applied: u64,
    pub stale: u64,
    pub gaps: u64,
    pub snapshots: u64,
    pub snapshots_too_old: u64,
    pub crossed: u64,
    pub buffer_overflow_drops: u64,
}

pub struct BookSync<S: LevelStore> {
    pub book: OrderBook<S>,
    state: SyncState,
    /// Pool of buffered events: `buf[..buf_len]` are live entries, the rest are
    /// spare allocations reused via `clone_from` (no allocation once warmed up).
    buf: Vec<DepthMsg>,
    buf_len: usize,
    snapshot_requested: bool,
    pub max_buffer: usize,
    /// Resync if an applied event leaves the book crossed (default: true).
    pub resync_on_cross: bool,
    pub stats: SyncStats,
}

impl<S: LevelStore> BookSync<S> {
    pub fn new(levels_per_side: usize) -> Self {
        BookSync {
            book: OrderBook::with_capacity(levels_per_side),
            state: SyncState::Buffering,
            buf: Vec::new(),
            buf_len: 0,
            snapshot_requested: false,
            max_buffer: 10_000,
            resync_on_cross: true,
            stats: SyncStats::default(),
        }
    }

    pub fn state(&self) -> SyncState {
        self.state
    }

    pub fn is_live(&self) -> bool {
        self.state == SyncState::Live
    }

    pub fn buffered(&self) -> usize {
        self.buf_len
    }

    /// Forget everything and start over (e.g. after a reconnect).
    pub fn reset(&mut self) {
        self.book.clear();
        self.state = SyncState::Buffering;
        self.buf_len = 0;
        self.snapshot_requested = false;
    }

    /// Feed one diff event.
    #[inline]
    pub fn on_update(&mut self, ev: &DepthMsg) -> Action {
        if self.state == SyncState::Live {
            let local = self.book.last_update_id;
            if ev.last_update_id <= local {
                self.stats.stale += 1;
                return Action::Stale;
            }
            if ev.first_update_id > local + 1 {
                self.stats.gaps += 1;
                self.reset();
                self.push_buffer(ev);
                self.snapshot_requested = true;
                return Action::NeedSnapshot(Reason::Gap {
                    expected: local + 1,
                    got: ev.first_update_id,
                });
            }
            self.book.apply_update(ev);
            self.stats.applied += 1;
            if self.resync_on_cross && self.book.is_crossed() {
                return self.crossed();
            }
            return Action::Applied;
        }
        self.push_buffer(ev);
        if !self.snapshot_requested {
            self.snapshot_requested = true;
            return Action::NeedSnapshot(Reason::Initial);
        }
        Action::Buffered
    }

    /// Feed a REST snapshot (`kind == Snapshot`).
    pub fn on_snapshot(&mut self, snap: &DepthMsg) -> Action {
        let l = snap.last_update_id;
        self.stats.snapshots += 1;
        if self.state == SyncState::Live {
            if l <= self.book.last_update_id {
                return Action::Stale; // older than what we have: never regress
            }
            // A newer snapshot while live: adopt it (forced resync).
            self.book.apply_snapshot(snap);
            return Action::Synced { replayed: 0 };
        }
        if self.buf_len > 0 {
            let first = self.buf[0].first_update_id;
            if l + 1 < first {
                self.stats.snapshots_too_old += 1;
                self.snapshot_requested = true;
                return Action::NeedSnapshot(Reason::SnapshotTooOld {
                    last_update_id: l,
                    first_buffered: first,
                });
            }
        }
        self.book.apply_snapshot(snap);
        let mut replayed = 0;
        for i in 0..self.buf_len {
            let ev = &self.buf[i];
            let local = self.book.last_update_id;
            if ev.last_update_id <= local {
                self.stats.stale += 1;
                continue;
            }
            if ev.first_update_id > local + 1 {
                // The buffer itself has a hole (e.g. overflow drop). Keep the newer
                // events and ask for a snapshot that reaches them.
                let got = ev.first_update_id;
                self.stats.gaps += 1;
                self.buf[..self.buf_len].rotate_left(i);
                self.buf_len -= i;
                self.book.clear();
                self.snapshot_requested = true;
                return Action::NeedSnapshot(Reason::Gap {
                    expected: local + 1,
                    got,
                });
            }
            self.book.apply_update(ev);
            self.stats.applied += 1;
            replayed += 1;
        }
        self.buf_len = 0;
        self.snapshot_requested = false;
        self.state = SyncState::Live;
        if self.resync_on_cross && self.book.is_crossed() {
            return self.crossed();
        }
        Action::Synced { replayed }
    }

    #[cold]
    fn crossed(&mut self) -> Action {
        self.stats.crossed += 1;
        self.reset();
        self.snapshot_requested = true;
        Action::NeedSnapshot(Reason::Crossed)
    }

    fn push_buffer(&mut self, ev: &DepthMsg) {
        if self.buf_len == self.max_buffer {
            // Drop the oldest; the snapshot check then compares against the new head.
            self.buf[..self.buf_len].rotate_left(1);
            self.buf_len -= 1;
            self.stats.buffer_overflow_drops += 1;
        }
        if self.buf_len < self.buf.len() {
            self.buf[self.buf_len].clone_from(ev);
        } else {
            self.buf.push(ev.clone());
        }
        self.buf_len += 1;
    }
}
