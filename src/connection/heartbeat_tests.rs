use super::super::sequence::SequenceRegistry;
use super::*;
use std::sync::Arc;

fn admitted() -> (PendingHeartbeat, HeartbeatAttemptKey, Arc<SequenceRegistry>) {
    let registry = Arc::new(SequenceRegistry::new(2, 1));
    let sequence = registry.reserve_next().unwrap();
    let key = HeartbeatAttemptKey {
        sequence_id: sequence.id(),
        heartbeat_id: 1,
        attempt: 1,
    };
    let pending = PendingHeartbeat::new();
    pending.admit(key, sequence, &Mutex::new(()), || true, || {});
    (pending, key, registry)
}

#[test]
fn heartbeat_deadline_starts_only_after_complete_write() {
    let (pending, key, _) = admitted();
    let now = Instant::now();
    let timeout = Duration::from_secs(1);
    assert!(pending.expired(now + timeout, timeout).is_none());
    assert!(pending.claim(key, &Mutex::new(()), || true));
    assert!(pending.expired(now + timeout, timeout).is_none());
    pending.complete_write(key, now);
    assert!(
        pending
            .expired(now + timeout - Duration::from_nanos(1), timeout)
            .is_none()
    );
    assert!(pending.expired(now + timeout, timeout) == Some(key));
}

#[test]
fn response_invalidates_retry_and_releases_sequence() {
    let (pending, key, registry) = admitted();
    let admission = Mutex::new(());
    assert!(pending.claim(key, &admission, || true));
    pending.complete_write(key, Instant::now());
    let next = HeartbeatAttemptKey { attempt: 2, ..key };
    assert!(pending.retry(key, next, &admission, || true, || {}));
    pending.acknowledge(key.sequence_id);
    assert!(!pending.claim(next, &admission, || true));
    assert!(!pending.expire(key));
    assert!(pending.is_empty());
    assert_eq!(registry.reserved_count(), 0);
}

#[test]
fn closed_admission_and_unknown_responses_preserve_state() {
    let (pending, key, _) = admitted();
    let admission = Mutex::new(());
    assert!(!pending.claim(key, &admission, || false));
    pending.acknowledge(key.sequence_id + 1);
    assert!(!pending.is_empty());
    assert!(pending.claim(key, &admission, || true));
    pending.complete_write(key, Instant::now());
    let next = HeartbeatAttemptKey { attempt: 2, ..key };
    assert!(!pending.retry(key, next, &admission, || false, || panic!("关闭后不应入队")));
    assert!(pending.expire(key));
    assert!(!pending.expire(key));
}
