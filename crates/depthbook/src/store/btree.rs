use super::{LevelStore, SetOutcome};
use std::collections::BTreeMap;

/// `std::collections::BTreeMap` — what most people reach for first.
///
/// Serves two roles: the baseline every optimisation is measured against, and the
/// **oracle** in differential tests (it is too simple to be wrong).
#[derive(Debug, Clone, Default)]
pub struct BTreeStore {
    map: BTreeMap<u64, u64>,
}

impl LevelStore for BTreeStore {
    const NAME: &'static str = "btree";
    const ID: u8 = 1;

    fn with_capacity(_levels: usize) -> Self {
        Self::default()
    }

    #[inline]
    fn set(&mut self, key: u64, qty: u64) -> SetOutcome {
        if qty == 0 {
            match self.map.remove(&key) {
                Some(_) => SetOutcome::Removed,
                None => SetOutcome::NoOp,
            }
        } else {
            match self.map.insert(key, qty) {
                Some(_) => SetOutcome::Updated,
                None => SetOutcome::Inserted,
            }
        }
    }

    #[inline]
    fn best(&self) -> Option<(u64, u64)> {
        self.map.first_key_value().map(|(k, q)| (*k, *q))
    }

    fn get(&self, key: u64) -> Option<u64> {
        self.map.get(&key).copied()
    }

    fn len(&self) -> usize {
        self.map.len()
    }

    fn clear(&mut self) {
        self.map.clear();
    }

    fn visit<F: FnMut(u64, u64) -> bool>(&self, mut f: F) {
        for (k, q) in &self.map {
            if !f(*k, *q) {
                break;
            }
        }
    }
}
