//! Keyed deadlines that can change while they are waited for. In memory.

use keel_rt::{Clock, Timestamp};
use std::collections::{BTreeSet, HashMap};
use std::hash::Hash;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::Notify;

/// A sleep does not count the time a computer was asleep, so a long wait is
/// looked at again this often and is late by no more than this.
const LOOK_AGAIN: Duration = Duration::from_secs(30);

/// One deadline per key, earliest first. [`Self::next`] is the only wait.
///
/// A caller that must survive a crash keeps its own deadline and sets it again
/// at startup: one that is already past is due at once, and once. What is
/// due, and the deadline after it, is the caller's decision.
pub struct Alarms<K> {
    clock: Arc<dyn Clock>,
    armed: Mutex<Armed<K>>,
    changed: Notify,
}

struct Armed<K> {
    at: HashMap<K, Timestamp>,
    order: BTreeSet<(Timestamp, K)>,
}

impl<K: Clone + Eq + Hash + Ord> Alarms<K> {
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            armed: Mutex::new(Armed {
                at: HashMap::new(),
                order: BTreeSet::new(),
            }),
            changed: Notify::new(),
        }
    }

    fn armed(&self) -> MutexGuard<'_, Armed<K>> {
        self.armed.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Arm `key` at `at`, in place of any deadline it had.
    pub fn set(&self, key: K, at: Timestamp) {
        {
            let mut armed = self.armed();
            if let Some(before) = armed.at.insert(key.clone(), at) {
                armed.order.remove(&(before, key.clone()));
            }
            armed.order.insert((at, key));
        }
        self.changed.notify_one();
    }

    /// Disarm `key`. False if it was not armed.
    pub fn clear(&self, key: &K) -> bool {
        let mut armed = self.armed();
        let Some(at) = armed.at.remove(key) else {
            return false;
        };
        armed.order.remove(&(at, key.clone()))
    }

    pub fn is_empty(&self) -> bool {
        self.armed().order.is_empty()
    }

    fn take_due(&self) -> Result<(K, Timestamp), Option<Timestamp>> {
        let mut armed = self.armed();
        let first = armed.order.first().map(|(at, _)| *at);
        if first.is_none_or(|at| at > self.clock.now()) {
            return Err(first);
        }
        let (at, key) = armed.order.pop_first().ok_or(None)?;
        armed.at.remove(&key);
        Ok((key, at))
    }

    /// Wait for the earliest deadline, disarm it, and return it. Waits for a
    /// [`Self::set`] when nothing is armed. Dropping the future loses nothing:
    /// a deadline is taken only as it is returned. One caller at a time.
    pub async fn next(&self) -> (K, Timestamp) {
        loop {
            let changed = self.changed.notified();
            match self.take_due() {
                Ok(due) => return due,
                Err(None) => changed.await,
                Err(Some(at)) => {
                    let look = self.clock.now().saturating_add(LOOK_AGAIN);
                    tokio::select! {
                        () = self.clock.wait_until(at.min(look)) => {}
                        () = changed => {}
                    }
                }
            }
        }
    }
}
