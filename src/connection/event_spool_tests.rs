use super::*;

#[test]
fn capacity_wait_preserves_event_until_in_flight_permit_is_released() {
    let (spool, mut receiver) = EventSpool::new(1);
    assert!(matches!(
        spool
            .try_emit(Event::SubmitDropped { sequence_id: 1 }, false)
            .result,
        EmitOutcome::Queued
    ));
    let in_flight = receiver.try_recv().unwrap();
    // 取出队列不等于投递完毕，dispatcher 持有的许可仍占用容量。
    let blocked = spool.try_emit(Event::SubmitDropped { sequence_id: 2 }, false);
    assert!(!blocked.overflowed);
    let EmitOutcome::Wait(event @ Event::SubmitDropped { sequence_id: 2 }) = blocked.result else {
        panic!("容量暂满必须保留原事件供 reader 重试")
    };
    assert!(!spool.overflowed());
    assert_eq!(spool.dropped(), 0);
    drop(in_flight);

    assert!(matches!(
        spool.try_emit(event, false).result,
        EmitOutcome::Queued
    ));
    let item = receiver.try_recv().unwrap();
    assert!(matches!(
        &item,
        EventSpoolItem::Direct {
            event: Event::SubmitDropped { sequence_id: 2 },
            ..
        }
    ));
    drop(item);
    assert_eq!(spool.depth.current.load(Ordering::SeqCst), 0);
    assert_eq!(spool.depth_peak(), 1);
}

#[test]
fn emergency_ticket_remains_tracked_until_drain_can_seal() {
    let (spool, mut receiver) = EventSpool::new(1);
    let ReserveOutcome::Accepted(first) = spool.reserve_deferred(false).result else {
        panic!("普通容量应允许工单准入")
    };
    spool.begin_drain();
    assert!(!spool.seal_if_idle());

    let emergency = spool.reserve_deferred(true);
    assert!(emergency.overflowed);
    let ReserveOutcome::Accepted(second) = emergency.result else {
        panic!("溢出时仍应保留一个 emergency 工单")
    };
    assert!(spool.overflowed());
    assert!(matches!(
        spool.reserve_deferred(true).result,
        ReserveOutcome::Rejected(EventReservationError::Overflowed)
    ));
    assert!(first.publish(Event::SubmitDropped { sequence_id: 1 }));
    assert!(!spool.seal_if_idle());
    drop(second);
    assert!(spool.seal_if_idle());
    assert!(matches!(
        spool.reserve_deferred(true).result,
        ReserveOutcome::Rejected(EventReservationError::Closed)
    ));

    // 即使普通槽与 emergency 槽均未排空，Terminal 仍可入队且只发起一次。
    assert!(spool.begin_terminal());
    assert!(!spool.begin_terminal());
    assert!(
        spool
            .try_send(EventSpoolItem::Terminal {
                reason: None,
                _depth_permit: EventDepthPermit::new(spool.depth.clone()),
            })
            .is_ok()
    );
    assert!(matches!(
        receiver.try_recv().unwrap(),
        EventSpoolItem::Event { .. }
    ));
    assert!(matches!(
        receiver.try_recv().unwrap(),
        EventSpoolItem::Event { .. }
    ));
    assert!(matches!(
        receiver.try_recv().unwrap(),
        EventSpoolItem::Terminal { .. }
    ));
    assert_eq!(spool.depth.current.load(Ordering::SeqCst), 0);
}

#[test]
fn reader_waiter_prevents_drain_from_sealing_between_retries() {
    let (spool, _receiver) = EventSpool::new(1);
    let reader = spool.track_reader();
    spool.begin_drain();
    assert!(!spool.seal_if_idle());
    let ReserveOutcome::Accepted(ticket) = spool.reserve_deferred(false).result else {
        panic!("排空期间应允许已追踪的 reader 重试准入")
    };
    drop(reader);
    assert!(!spool.seal_if_idle());
    assert!(ticket.publish(Event::SubmitDropped { sequence_id: 1 }));
    assert!(spool.seal_if_idle());
}

impl EventCounters {
    pub(in crate::connection) fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}
