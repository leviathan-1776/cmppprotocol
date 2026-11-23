//! 心跳在途状态；状态变更保持 pending → admission 的锁序。
use parking_lot::RwLock;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use super::sequence::SequenceLease;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct HeartbeatAttemptKey {
    pub(super) sequence_id: u32,
    pub(super) heartbeat_id: u64,
    pub(super) attempt: u32,
}

#[derive(Clone, Copy)]
enum AttemptState {
    Queued,
    Writing,
    AwaitingResponse { written_at: Instant },
}

struct Entry {
    key: HeartbeatAttemptKey,
    state: AttemptState,
    _sequence: SequenceLease,
}

pub(super) struct PendingHeartbeat {
    entry: RwLock<Option<Entry>>,
}

impl PendingHeartbeat {
    pub(super) fn new() -> Self {
        Self {
            entry: RwLock::new(None),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entry.read().is_none()
    }

    pub(super) fn admit(
        &self,
        key: HeartbeatAttemptKey,
        sequence: SequenceLease,
        admission: &Mutex<()>,
        is_open: impl FnOnce() -> bool,
        enqueue: impl FnOnce(),
    ) {
        let mut entry = self.entry.write();
        let _admission = admission.lock().unwrap_or_else(|p| p.into_inner());
        if is_open() && entry.is_none() {
            *entry = Some(Entry {
                key,
                state: AttemptState::Queued,
                _sequence: sequence,
            });
            enqueue();
        }
    }

    pub(super) fn claim(
        &self,
        key: HeartbeatAttemptKey,
        admission: &Mutex<()>,
        is_open: impl FnOnce() -> bool,
    ) -> bool {
        let mut entry = self.entry.write();
        let _admission = admission.lock().unwrap_or_else(|p| p.into_inner());
        entry.as_mut().is_some_and(|entry| {
            if !is_open() || entry.key != key || !matches!(entry.state, AttemptState::Queued) {
                return false;
            }
            entry.state = AttemptState::Writing;
            true
        })
    }

    pub(super) fn complete_write(&self, key: HeartbeatAttemptKey, written_at: Instant) {
        if let Some(entry) = self.entry.write().as_mut() {
            if entry.key == key && matches!(entry.state, AttemptState::Writing) {
                entry.state = AttemptState::AwaitingResponse { written_at };
            }
        }
    }

    pub(super) fn acknowledge(&self, sequence_id: u32) {
        let mut entry = self.entry.write();
        if entry
            .as_ref()
            .is_some_and(|entry| entry.key.sequence_id == sequence_id)
        {
            entry.take();
        }
    }

    pub(super) fn expired(&self, now: Instant, timeout: Duration) -> Option<HeartbeatAttemptKey> {
        self.entry
            .read()
            .as_ref()
            .and_then(|entry| match entry.state {
                AttemptState::AwaitingResponse { written_at }
                    if now.saturating_duration_since(written_at) >= timeout =>
                {
                    Some(entry.key)
                }
                _ => None,
            })
    }

    fn awaiting(entry: &Entry, key: HeartbeatAttemptKey) -> bool {
        entry.key == key && matches!(entry.state, AttemptState::AwaitingResponse { .. })
    }

    pub(super) fn expire(&self, key: HeartbeatAttemptKey) -> bool {
        let mut entry = self.entry.write();
        if entry
            .as_ref()
            .is_some_and(|entry| Self::awaiting(entry, key))
        {
            entry.take();
            true
        } else {
            false
        }
    }

    pub(super) fn retry(
        &self,
        key: HeartbeatAttemptKey,
        next: HeartbeatAttemptKey,
        admission: &Mutex<()>,
        is_open: impl FnOnce() -> bool,
        enqueue: impl FnOnce(),
    ) -> bool {
        let mut entry = self.entry.write();
        let _admission = admission.lock().unwrap_or_else(|p| p.into_inner());
        let Some(entry) = entry.as_mut() else {
            return false;
        };
        if !is_open() || !Self::awaiting(entry, key) {
            return false;
        }
        entry.key = next;
        entry.state = AttemptState::Queued;
        enqueue();
        true
    }

    pub(super) fn clear(&self) {
        self.entry.write().take();
    }
}

#[cfg(test)]
#[path = "heartbeat_tests.rs"]
mod tests;
