use super::*;

fn acquire(
    pool: &Arc<UdhReferencePool>,
    ids: &[usize],
    preferred: u8,
    now: Instant,
) -> Arc<UdhReferenceLease> {
    pool.try_acquire_at(ids.into(), preferred, Duration::from_secs(10), now)
        .unwrap()
}

fn release(lease: Arc<UdhReferenceLease>, now: Instant) {
    let mut lease = Arc::try_unwrap(lease).ok().expect("测试仅保留一个租约引用");
    lease.release_at(now);
}

#[test]
fn leases_release_their_own_pool() {
    let a = Arc::new(UdhReferencePool::new());
    let b = Arc::new(UdhReferencePool::new());
    let now = Instant::now();
    let first = acquire(&a, &[0], 7, now);
    let second = acquire(&b, &[0], 7, now);
    assert_eq!(first.reference(), second.reference());
    drop(first);
    assert_eq!(acquire(&a, &[0], 7, now).reference(), 7);
    assert_eq!(acquire(&b, &[0], 7, now).reference(), 8);
    drop(second);
    assert_eq!(acquire(&b, &[0], 7, now).reference(), 7);
}

#[test]
fn unexposed_cancel_does_not_enter_cooldown() {
    let pool = Arc::new(UdhReferencePool::new());
    let now = Instant::now();
    release(acquire(&pool, &[0, 1], 255, now), now);
    assert_eq!(acquire(&pool, &[1, 0], 255, now).reference(), 255);
}

#[test]
fn exposed_lease_is_reusable_exactly_at_cooldown_deadline() {
    let pool = Arc::new(UdhReferencePool::new());
    let now = Instant::now();
    let lease = acquire(&pool, &[0], 5, now);
    lease.mark_exposed();
    release(lease, now);
    assert_eq!(
        acquire(&pool, &[0], 5, now + Duration::from_secs(9)).reference(),
        6
    );
    assert_eq!(
        acquire(&pool, &[0], 5, now + Duration::from_secs(10)).reference(),
        5
    );
}

#[test]
fn overlapping_domains_share_only_available_references() {
    let pool = Arc::new(UdhReferencePool::new());
    let now = Instant::now();
    let first = acquire(&pool, &[2, 1, 2], 0, now);
    let second = acquire(&pool, &[1, 3], 0, now);
    assert_eq!(first.reference(), 0);
    assert_eq!(second.reference(), 1);
    drop(first);
    assert_eq!(acquire(&pool, &[2, 1], 0, now).reference(), 0);
    assert_eq!(acquire(&pool, &[3], 1, now).reference(), 2);
}

#[test]
fn exhausted_domain_recovers_when_unexposed_leases_are_dropped() {
    let pool = Arc::new(UdhReferencePool::new());
    let now = Instant::now();
    let leases: Vec<_> = (0..=u8::MAX)
        .map(|_| acquire(&pool, &[0], 0, now))
        .collect();
    assert!(
        pool.try_acquire_at(vec![0].into_boxed_slice(), 0, Duration::ZERO, now)
            .is_none()
    );
    drop(leases);
    assert_eq!(acquire(&pool, &[0], 0, now).reference(), 0);
}
