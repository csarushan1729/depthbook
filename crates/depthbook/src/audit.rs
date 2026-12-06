//! Live self-verification against Binance's own view of the book.
//!
//! Binance publishes a second stream, `<symbol>@depth20@100ms`, with the top 20
//! levels and the `lastUpdateId` they correspond to. Whenever our book's
//! `last_update_id` equals that id, the two top-20s must be identical. Comparing
//! them continuously turns "I think my book is right" into a measured match rate
//! on real data, and catches the classic silent bugs (a missed removal, a stale
//! level, an off-by-one in sync) within 100 ms of them happening.
//!
//! Partial snapshots can arrive before or after the diff event with the same id,
//! so they are queued until the book reaches their id. If the book has already
//! moved past an id, that partial can no longer be compared and is counted as
//! `unmatched` (not as an error).

use crate::parse::DepthMsg;
use crate::store::LevelStore;
use crate::{Level, OrderBook, Side};
use std::collections::VecDeque;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AuditStats {
    pub matched: u64,
    pub mismatched: u64,
    /// Book had already moved past the partial's id; comparison impossible.
    pub unmatched: u64,
}

#[derive(Debug, Default)]
pub struct Auditor {
    pending: VecDeque<DepthMsg>,
    spare: Vec<DepthMsg>,
    pub stats: AuditStats,
    pub last_mismatch: Option<String>,
    pub max_pending: usize,
}

impl Auditor {
    pub fn new() -> Self {
        Auditor {
            max_pending: 64,
            ..Default::default()
        }
    }

    /// Queue a partial-depth message, then try to compare.
    pub fn on_partial<S: LevelStore>(
        &mut self,
        partial: &DepthMsg,
        book: &OrderBook<S>,
        live: bool,
    ) {
        let mut m = self.spare.pop().unwrap_or_default();
        m.clone_from(partial);
        if self.pending.len() == self.max_pending {
            if let Some(old) = self.pending.pop_front() {
                self.stats.unmatched += 1;
                self.spare.push(old);
            }
        }
        self.pending.push_back(m);
        self.check(book, live);
    }

    /// Compare any queued partials whose id the book has reached. Call after
    /// every applied event.
    pub fn check<S: LevelStore>(&mut self, book: &OrderBook<S>, live: bool) {
        if !live {
            return;
        }
        let id = book.last_update_id;
        while let Some(front) = self.pending.front() {
            let pid = front.last_update_id;
            if pid > id {
                break; // book has not reached this id yet
            }
            let m = self.pending.pop_front().unwrap();
            if pid < id {
                self.stats.unmatched += 1;
            } else {
                match compare(&m, book) {
                    None => self.stats.matched += 1,
                    Some(diff) => {
                        self.stats.mismatched += 1;
                        self.last_mismatch = Some(format!("id {pid}: {diff}"));
                    }
                }
            }
            self.spare.push(m);
        }
    }
}

/// `None` if the book's top-N equals the partial; otherwise a description.
pub fn compare<S: LevelStore>(partial: &DepthMsg, book: &OrderBook<S>) -> Option<String> {
    for (side, want) in [(Side::Bid, &partial.bids), (Side::Ask, &partial.asks)] {
        let mut i = 0usize;
        let mut diff: Option<String> = None;
        book.visit(side, |l: Level| {
            if i >= want.len() {
                return false;
            }
            if l != want[i] {
                diff = Some(format!(
                    "{side:?} level {i}: ours {l:?} theirs {:?}",
                    want[i]
                ));
                return false;
            }
            i += 1;
            true
        });
        if diff.is_some() {
            return diff;
        }
        if i < want.len() {
            return Some(format!(
                "{side:?}: ours has {i} levels, theirs {}",
                want.len()
            ));
        }
    }
    None
}
