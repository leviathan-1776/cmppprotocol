//! SUBMIT 在途状态的唯一写入入口。
//!
//! 同步操作保持 pending → admission 的锁序。回调只提交已获得许可的队列消息或事件，
//! 不允许 await；网络读写和重试调度仍由连接任务负责。
use std::collections::HashMap;
use std::sync::Mutex as StdMutex;
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::RwLock;

use super::sequence::SequenceLease;
use super::udh::UdhReferenceLease;
use super::{Error, Outbound};
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;

/// 正在等待 response 的 SUBMIT，用于 sliding-window 计数和重传跟踪。
pub(super) struct PendingSubmit {
    pub(super) submission_id: u64,
    pub(super) packet: Bytes,
    pub(super) state: SubmitAttemptState,
    pub(super) _udh_reference_lease: Option<Arc<UdhReferenceLease>>,
    pub(super) _sequence_lease: SequenceLease,
    pub(super) _window_permit: OwnedSemaphorePermit,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SubmitAttemptState {
    Queued { attempt: u32 },
    Writing { attempt: u32 },
    AwaitingResponse { attempt: u32, written_at: Instant },
    RespondedWhileWriting { attempt: u32 },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct SubmitAttemptKey {
    pub(super) sequence_id: u32,
    pub(super) submission_id: u64,
    pub(super) attempt: u32,
}

pub(super) struct PendingSubmits {
    entries: RwLock<HashMap<u32, PendingSubmit>>,
}

impl PendingSubmits {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            entries: RwLock::new(HashMap::with_capacity(capacity)),
        }
    }

    pub(super) fn admit(
        &self,
        key: SubmitAttemptKey,
        mut entry: PendingSubmit,
        admission: &StdMutex<()>,
        is_open: impl FnOnce() -> bool,
        enqueue: impl FnOnce(),
    ) -> Result<(), Error> {
        let mut entries = self.entries.write();
        let _admission = admission.lock().unwrap_or_else(|p| p.into_inner());
        if !is_open() {
            return Err(Error::Closed);
        }
        if entry._sequence_lease.manual && !entry._sequence_lease.retire() {
            return Err(Error::ChannelClosed);
        }
        if let Some(lease) = &entry._udh_reference_lease {
            lease.mark_exposed();
        }
        entries.insert(key.sequence_id, entry);
        enqueue();
        Ok(())
    }

    pub(super) fn claim(
        &self,
        batch: &mut Vec<Outbound>,
        admission: &StdMutex<()>,
        is_allowed: impl FnOnce() -> bool,
    ) -> Vec<(u32, u32)> {
        if !batch
            .iter()
            .any(|outbound| outbound.submit_attempt().is_some())
        {
            return Vec::new();
        }
        let mut entries = self.entries.write();
        let _admission = admission.lock().unwrap_or_else(|p| p.into_inner());
        let allowed = is_allowed();
        let mut skipped = Vec::new();
        batch.retain(|outbound| {
            let Some(key) = outbound.submit_attempt() else {
                return true;
            };
            let claimed = allowed
                && entries.get_mut(&key.sequence_id).is_some_and(|entry| {
                    if entry.submission_id == key.submission_id
                        && matches!(entry.state, SubmitAttemptState::Queued { attempt } if attempt == key.attempt)
                    {
                        entry.state = SubmitAttemptState::Writing { attempt: key.attempt };
                        true
                    } else {
                        false
                    }
                });
            if !claimed {
                skipped.push((key.sequence_id, key.attempt));
            }
            claimed
        });
        skipped
    }

    pub(super) fn complete_writes(&self, keys: &[SubmitAttemptKey], written_at: Instant) {
        if keys.is_empty() {
            return;
        }
        let mut entries = self.entries.write();
        for key in keys {
            let remove = entries.get_mut(&key.sequence_id).is_some_and(|entry| {
                if entry.submission_id != key.submission_id {
                    return false;
                }
                match entry.state {
                    SubmitAttemptState::Writing { attempt } if attempt == key.attempt => {
                        entry.state = SubmitAttemptState::AwaitingResponse {
                            attempt,
                            written_at,
                        };
                        false
                    }
                    SubmitAttemptState::RespondedWhileWriting { attempt }
                        if attempt == key.attempt =>
                    {
                        true
                    }
                    _ => false,
                }
            });
            if remove {
                entries.remove(&key.sequence_id);
            }
        }
    }

    /// 原位保留首次响应，返回未知或重复响应的序列号供连接记录日志。
    pub(super) fn match_responses(&self, responses: &mut Vec<(u32, [u8; 8], u8)>) -> Vec<u32> {
        let mut entries = self.entries.write();
        let mut unknown = Vec::new();
        responses.retain(|&(sequence_id, _, _)| {
            let handled = match entries.get(&sequence_id).map(|entry| entry.state) {
                Some(SubmitAttemptState::Writing { attempt }) => {
                    entries
                        .get_mut(&sequence_id)
                        .expect("条目在同一写锁内存在")
                        .state = SubmitAttemptState::RespondedWhileWriting { attempt };
                    true
                }
                Some(SubmitAttemptState::RespondedWhileWriting { .. }) | None => false,
                Some(
                    SubmitAttemptState::Queued { .. } | SubmitAttemptState::AwaitingResponse { .. },
                ) => {
                    entries.remove(&sequence_id);
                    true
                }
            };
            if !handled {
                unknown.push(sequence_id);
            }
            handled
        });
        unknown
    }

    pub(super) fn collect_expired(
        &self,
        now: Instant,
        timeout: Duration,
        expired: &mut Vec<(Instant, SubmitAttemptKey)>,
    ) {
        expired.clear();
        expired.extend(
            self.entries
                .read()
                .iter()
                .filter_map(|(&sequence_id, entry)| match entry.state {
                    SubmitAttemptState::AwaitingResponse {
                        attempt,
                        written_at,
                    } if now.duration_since(written_at) >= timeout => Some((
                        written_at,
                        SubmitAttemptKey {
                            sequence_id,
                            submission_id: entry.submission_id,
                            attempt,
                        },
                    )),
                    _ => None,
                }),
        );
    }

    /// 仅在终态事件成功准入后移除条目；失败时保留给后续扫描或拆连处理。
    pub(super) fn expire(
        &self,
        key: SubmitAttemptKey,
        publish: impl FnOnce() -> bool,
    ) -> Option<bool> {
        let mut entries = self.entries.write();
        if !entries
            .get(&key.sequence_id)
            .is_some_and(|entry| Self::awaiting(entry, key))
            || !publish()
        {
            return None;
        }
        entries
            .remove(&key.sequence_id)
            .map(|mut entry| entry._sequence_lease.retire())
    }

    pub(super) fn retry(
        &self,
        key: SubmitAttemptKey,
        next: SubmitAttemptKey,
        admission: &StdMutex<()>,
        is_open: impl FnOnce() -> bool,
        enqueue: impl FnOnce(Bytes),
    ) -> bool {
        let mut entries = self.entries.write();
        let _admission = admission.lock().unwrap_or_else(|p| p.into_inner());
        let Some(entry) = entries.get_mut(&key.sequence_id) else {
            return false;
        };
        if !is_open() || !Self::awaiting(entry, key) {
            return false;
        }
        entry.state = SubmitAttemptState::Queued {
            attempt: next.attempt,
        };
        enqueue(entry.packet.clone());
        true
    }

    fn awaiting(entry: &PendingSubmit, key: SubmitAttemptKey) -> bool {
        entry.submission_id == key.submission_id
            && matches!(entry.state, SubmitAttemptState::AwaitingResponse { attempt, .. } if attempt == key.attempt)
    }

    pub(super) fn drain(&self) -> Vec<u32> {
        self.entries
            .write()
            .drain()
            .filter_map(|(sequence_id, entry)| {
                (!matches!(
                    entry.state,
                    SubmitAttemptState::RespondedWhileWriting { .. }
                ))
                .then_some(sequence_id)
            })
            .collect()
    }
}

#[cfg(test)]
#[path = "pending_tests.rs"]
mod tests;
