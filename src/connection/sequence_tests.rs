use super::*;

#[test]
fn conflicting_batch_does_not_reserve_its_free_prefix() {
    let registry = Arc::new(SequenceRegistry::new(2, 8));
    let occupied = registry.reserve_batch(10, 1).unwrap();
    assert!(registry.reserve_batch(9, 2).is_none());
    assert_eq!(registry.reserved_count(), 1);
    let free = registry.reserve_batch(9, 1).unwrap();
    drop((occupied, free));
    assert_eq!(registry.reserved_count(), 0);
    assert!(registry.reserve_batch(9, 2).is_some());
}

#[test]
fn manual_batch_wraps_and_releases_all_ids() {
    let registry = Arc::new(SequenceRegistry::new(2, 8));
    let leases = registry.reserve_batch(u32::MAX - 1, 4).unwrap();
    assert_eq!(
        leases.iter().map(SequenceLease::id).collect::<Vec<_>>(),
        [u32::MAX - 1, u32::MAX, 0, 1]
    );
    assert!(registry.reserve_batch(0, 1).is_none());
    drop(leases);
    assert_eq!(registry.reserved_count(), 0);
    assert!(registry.reserve_batch(u32::MAX, 256).is_none());
}

#[test]
fn automatic_exhaustion_never_reuses_previous_ids() {
    let registry = Arc::new(SequenceRegistry::new(u32::MAX - 1, 2));
    assert_eq!(registry.reserve_next().unwrap().id(), u32::MAX - 1);
    assert_eq!(registry.reserve_next().unwrap().id(), u32::MAX);
    assert!(registry.reserve_next().is_none());
    assert!(registry.reserve_batch(u32::MAX - 1, 2).is_none());
}

#[test]
fn retired_ranges_merge_on_both_sides() {
    let mut ranges = BTreeMap::new();
    for id in [10, 12, 11, 9, 13] {
        assert!(insert_retired_sequence(&mut ranges, id));
    }
    assert_eq!(ranges, BTreeMap::from([(9, 13)]));
    for id in 9..=13 {
        assert!(retired_sequence_contains(&ranges, id));
    }
    assert!(!retired_sequence_contains(&ranges, 8));
    assert!(!retired_sequence_contains(&ranges, 14));
}

#[test]
fn automatic_skip_preserves_retired_manual_prefix() {
    let registry = Arc::new(SequenceRegistry::new(2, 8));
    let mut leases = registry.reserve_batch(0, 5).unwrap();
    for lease in &mut leases {
        assert!(lease.retire());
    }
    drop(leases);
    assert_eq!(registry.reserve_next().unwrap().id(), 5);
    assert!(registry.reserve_batch(0, 2).is_none());
    assert!(registry.reserve_batch(2, 3).is_none());
    assert_eq!(
        registry.state.lock().unwrap().retired,
        BTreeMap::from([(0, 1)])
    );
}

#[test]
fn exhausted_retirement_keeps_id_reserved_even_after_drop() {
    let registry = Arc::new(SequenceRegistry::new(2, 1));
    let id = MAX_RETIRED_SEQUENCE_RANGES as u32 * 2 + 2;
    let mut lease = registry.reserve_batch(id, 1).unwrap().remove(0);
    registry.state.lock().unwrap().retired = (0..MAX_RETIRED_SEQUENCE_RANGES as u32)
        .map(|i| (i * 2, i * 2))
        .collect();
    assert!(!lease.retire());
    drop(lease);
    assert_eq!(registry.reserved_count(), 1);
    assert!(registry.reserve_batch(id, 1).is_none());
    // 达到节点上限仍允许合并已有相邻区间。
    assert!(insert_retired_sequence(
        &mut registry.state.lock().unwrap().retired,
        1
    ));
}

impl SequenceRegistry {
    pub(in crate::connection) fn reserved_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .reserved
            .len()
    }
}
