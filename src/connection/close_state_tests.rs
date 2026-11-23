use super::*;

#[tokio::test]
async fn abandoning_cleanup_counts_only_unpublished_terminals() {
    use std::future::Future;
    use std::task::Poll;
    let (spool, mut queued) = EventSpool::new(1);
    let counters = spool.counters();
    let mut pending = PendingTerminals::new((0..512).collect(), counters.clone());
    let mut publish = Box::pin(pending.publish(&spool));
    std::future::poll_fn(|cx| {
        assert!(publish.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(publish);
    drop(pending);
    assert_eq!(counters.dropped(), 128);
    let mut admitted = 0;
    while let Ok(item) = queued.try_recv() {
        let super::super::event_spool::EventSpoolItem::Batch { events, .. } = item else {
            panic!("应为关闭终态批次");
        };
        admitted += events.len();
    }
    assert_eq!(admitted, 384);
}

#[tokio::test]
async fn completed_cleanup_recovers_incomplete_result_in_either_order() {
    for cleanup_first in [false, true] {
        let close = CloseCoordinator::new(0);
        let mut result = close.subscribe();
        close.mark_incomplete();
        assert_eq!(
            wait_for_close(&mut result).await,
            Err(CloseError::CleanupIncomplete)
        );
        if cleanup_first {
            close.mark_cleanup_complete();
            close.mark_reaped();
        } else {
            close.mark_reaped();
            close.mark_cleanup_complete();
        }
        assert_eq!(wait_for_close(&mut result).await, Ok(()));
        close.mark_incomplete();
        assert_eq!(wait_for_close(&mut result).await, Ok(()));
    }
}

#[tokio::test]
async fn incomplete_reaping_can_be_taken_over_again() {
    let close = CloseCoordinator::new(0);
    close.mark_incomplete();
    assert!(close.start_takeover());
    assert!(!close.start_takeover());
    let mut result = close.subscribe();
    assert!(*result.borrow() == CloseState::Pending);
    close.mark_cleanup_complete();
    close.mark_reaped();
    close.takeover_finished();
    assert_eq!(wait_for_close(&mut result).await, Ok(()));
    assert!(!close.start_takeover());
}
