use super::super::SequenceRegistry;
use super::*;
use std::sync::Arc;
use tokio::sync::Semaphore;

fn enqueue(
    pending: &PendingSubmits,
    window: &Arc<Semaphore>,
    registry: &Arc<SequenceRegistry>,
) -> SubmitAttemptKey {
    let lease = registry.reserve_next().unwrap();
    let key = SubmitAttemptKey {
        sequence_id: lease.id(),
        submission_id: 1,
        attempt: 1,
    };
    pending
        .admit(
            key,
            PendingSubmit {
                submission_id: 1,
                packet: Bytes::from_static(b"packet"),
                state: SubmitAttemptState::Queued { attempt: 1 },
                _udh_reference_lease: None,
                _sequence_lease: lease,
                _window_permit: window.clone().try_acquire_owned().unwrap(),
            },
            &StdMutex::new(()),
            || true,
            || {},
        )
        .unwrap();
    key
}

#[test]
fn response_during_write_releases_window_only_after_write_finishes() {
    let pending = PendingSubmits::new(1);
    let window = Arc::new(Semaphore::new(1));
    let registry = Arc::new(SequenceRegistry::new(2, 1));
    let key = enqueue(&pending, &window, &registry);
    let mut batch = vec![Outbound::submit(Bytes::new(), key)];
    assert!(
        pending
            .claim(&mut batch, &StdMutex::new(()), || true)
            .is_empty()
    );
    let mut responses = vec![(key.sequence_id, [1; 8], 0), (key.sequence_id, [1; 8], 0)];
    assert_eq!(pending.match_responses(&mut responses), [key.sequence_id]);
    assert_eq!(responses.len(), 1);
    assert_eq!(window.available_permits(), 0);
    pending.complete_writes(&[key], Instant::now());
    assert_eq!(window.available_permits(), 1);
    assert_eq!(registry.reserved_count(), 0);
    assert!(pending.drain().is_empty());
}

#[test]
fn late_response_invalidates_queued_retry_before_claim() {
    let pending = PendingSubmits::new(1);
    let window = Arc::new(Semaphore::new(1));
    let registry = Arc::new(SequenceRegistry::new(2, 1));
    let key = enqueue(&pending, &window, &registry);
    let admission = StdMutex::new(());
    let mut batch = vec![Outbound::submit(Bytes::new(), key)];
    pending.claim(&mut batch, &admission, || true);
    let now = Instant::now();
    pending.complete_writes(&[key], now);
    let next = SubmitAttemptKey { attempt: 2, ..key };
    let mut queued = None;
    assert!(pending.retry(
        key,
        next,
        &admission,
        || true,
        |packet| queued = Some(Outbound::submit(packet, next))
    ));
    pending.match_responses(&mut vec![(key.sequence_id, [0; 8], 0)]);
    let mut batch = vec![queued.unwrap()];
    assert_eq!(
        pending.claim(&mut batch, &admission, || true),
        [(key.sequence_id, 2)]
    );
    assert!(batch.is_empty());
    assert_eq!(window.available_permits(), 1);
}

#[test]
fn timeout_requires_completed_write_and_keeps_entry_when_publication_fails() {
    let pending = PendingSubmits::new(1);
    let window = Arc::new(Semaphore::new(1));
    let registry = Arc::new(SequenceRegistry::new(2, 1));
    let key = enqueue(&pending, &window, &registry);
    let now = Instant::now();
    let mut expired = Vec::new();
    pending.collect_expired(now, Duration::ZERO, &mut expired);
    assert!(expired.is_empty());
    let mut batch = vec![Outbound::submit(Bytes::new(), key)];
    pending.claim(&mut batch, &StdMutex::new(()), || true);
    pending.collect_expired(now, Duration::ZERO, &mut expired);
    assert!(expired.is_empty());
    pending.complete_writes(&[key], now);
    pending.collect_expired(
        now + Duration::from_secs(1),
        Duration::from_secs(1),
        &mut expired,
    );
    assert_eq!(expired.len(), 1);
    assert_eq!(pending.expire(key, || false), None);
    assert_eq!(window.available_permits(), 0);
    assert_eq!(pending.drain(), [key.sequence_id]);
    assert_eq!(window.available_permits(), 1);
}

#[test]
fn closed_admission_releases_resources_without_enqueuing() {
    let pending = PendingSubmits::new(1);
    let window = Arc::new(Semaphore::new(1));
    let registry = Arc::new(SequenceRegistry::new(2, 1));
    let lease = registry.reserve_next().unwrap();
    let key = SubmitAttemptKey {
        sequence_id: lease.id(),
        submission_id: 1,
        attempt: 1,
    };
    let result = pending.admit(
        key,
        PendingSubmit {
            submission_id: 1,
            packet: Bytes::new(),
            state: SubmitAttemptState::Queued { attempt: 1 },
            _udh_reference_lease: None,
            _sequence_lease: lease,
            _window_permit: window.clone().try_acquire_owned().unwrap(),
        },
        &StdMutex::new(()),
        || false,
        || panic!("已关闭的连接不能入队"),
    );
    assert!(matches!(result, Err(Error::Closed)));
    assert_eq!(window.available_permits(), 1);
    assert_eq!(registry.reserved_count(), 0);
}

impl PendingSubmits {
    pub(in crate::connection) fn read(
        &self,
    ) -> parking_lot::RwLockReadGuard<'_, HashMap<u32, PendingSubmit>> {
        self.entries.read()
    }

    pub(in crate::connection) fn write(
        &self,
    ) -> parking_lot::RwLockWriteGuard<'_, HashMap<u32, PendingSubmit>> {
        self.entries.write()
    }
}
