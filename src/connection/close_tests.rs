use super::*;

async fn connected() -> (CmppConnection, JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut frames, mut write) = test_support::accept_login(&listener).await;
        while let Some(frame) = frames.next().await {
            let frame = frame.unwrap();
            match frame.pdu {
                Pdu::Terminate => {
                    let _ = write
                        .write_all(&Pdu::TerminateResp.encode(frame.sequence_id))
                        .await;
                    break;
                }
                Pdu::ActiveTest => {
                    let _ = write
                        .write_all(&Pdu::ActiveTestResp.encode(frame.sequence_id))
                        .await;
                }
                Pdu::Submit(_) => {}
                other => panic!("意外请求: {other:?}"),
            }
        }
    });
    let connection = CmppConnection::connect(CmppConfig {
        host: "127.0.0.1".into(),
        port: i32::from(port),
        account: "901234".into(),
        password: "secret".into(),
        version: crate::CMPP_VERSION_20,
        protocol_params: crate::CmppProtocolParams {
            response_timeout: 1,
            ..Default::default()
        },
    })
    .await
    .unwrap();
    (connection, server)
}

#[tokio::test]
async fn cleanup_takeover_preserves_pending_events_before_terminal() {
    use std::task::Poll;
    tokio::time::timeout(Duration::from_secs(5), async {
        let (connection, server) = connected().await;
        let mut events = connection.take_events().await.unwrap();
        let options = SubmitOptions::new("SVC", "901234", "10690001", "13800138000");
        let sequence_id = connection.submit(&options, "pending", None).await.unwrap()[0];

        // 工单门控与填满 spool 确定性地阻塞终态投递，不依赖 socket 或 sleep 时序。
        let (gate_tx, gate_rx) = oneshot::channel();
        assert!(
            connection
                .inner
                .events
                .try_send(EventSpoolItem::Event {
                    event_rx: gate_rx,
                    _depth_permit: EventDepthPermit::new(Arc::new(EventDepth::default())),
                })
                .is_ok()
        );
        while connection
            .inner
            .events
            .try_send(connection.inner.events.batch(Vec::new()))
            .is_ok()
        {}
        connection.inner.transition_to_closed();

        let mut first = Box::pin(connection.inner.cleanup());
        std::future::poll_fn(|cx| {
            assert!(first.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert!(connection.inner.pending_submits.read().is_empty());
        let mut takeover = Box::pin(connection.inner.cleanup());
        std::future::poll_fn(|cx| {
            assert!(takeover.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert!(!connection.inner.close.cleanup_completed());

        // 原执行者取消后，共享进度仍持有 sequence；接管必须发布它后才能封口。
        drop(first);
        gate_tx
            .send(Event::SubmitDropped { sequence_id: 0 })
            .unwrap();
        let (_, received) = tokio::join!(takeover, async {
            let mut received = Vec::new();
            while let Some(event) = events.recv().await {
                match event {
                    Event::SubmitDropped { sequence_id } => received.push(sequence_id),
                    other => panic!("意外终态: {other:?}"),
                }
            }
            received
        });
        assert_eq!(received, [0, sequence_id]);
        assert_eq!(connection.metrics().events_dropped, 0);
        assert_eq!(connection.metrics().submits_in_flight, 0);
        assert_eq!(
            connection.close_with_timeout(Duration::from_secs(2)).await,
            Ok(())
        );
        join_server(server).await;
    })
    .await
    .expect("清理接管应有界完成");
}

async fn join_server(server: JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn worker_panic_closes_connection_and_releases_pending() {
    let (connection, server) = connected().await;
    let mut events = connection.take_events().await.unwrap();
    let options = SubmitOptions::new("SVC", "901234", "10690001", "13800138000");
    let sequence_id = connection.submit(&options, "pending", None).await.unwrap()[0];
    let mut failed = spawn_worker("injected-panic", connection.inner.clone(), async {
        panic!("专项测试注入 worker panic");
    });
    failed.join().await;
    let terminal = tokio::time::timeout(Duration::from_secs(2), async {
        assert!(matches!(events.recv().await,
            Some(Event::SubmitDropped { sequence_id: actual }) if actual == sequence_id));
        let event = events.recv().await.unwrap();
        assert!(events.recv().await.is_none());
        event
    })
    .await
    .unwrap();
    assert!(matches!(terminal, Event::Disconnected(Error::Io(error))
        if error.to_string().contains("injected-panic")));
    assert_eq!(
        connection.close_with_timeout(Duration::from_secs(2)).await,
        Ok(())
    );
    assert_eq!(connection.metrics().submits_in_flight, 0);
    join_server(server).await;
}

#[tokio::test]
async fn unexpected_worker_return_is_observed_before_explicit_close() {
    let (connection, server) = connected().await;
    let mut stopped = spawn_worker("injected-return", connection.inner.clone(), async {});
    stopped.join().await;
    assert!(connection.is_closed());
    assert_eq!(
        connection.close_with_timeout(Duration::from_secs(2)).await,
        Ok(())
    );
    join_server(server).await;
}

#[tokio::test]
async fn concurrent_close_waiters_observe_completed_local_cleanup() {
    let (connection, server) = connected().await;
    let clone = connection.clone();
    let (first, second) = tokio::join!(
        connection.close_with_timeout(Duration::from_secs(5)),
        clone.close_with_timeout(Duration::from_secs(5)),
    );
    assert_eq!(first, Ok(()));
    assert_eq!(second, Ok(()));
    assert_eq!(*connection.inner.close.subscribe_workers().borrow(), 0);
    assert!(connection.inner.close.cleanup_completed());
    assert!(connection.background_tasks.lock().await.is_empty());
    assert_eq!(connection.close_with_timeout(Duration::ZERO).await, Ok(()));
    join_server(server).await;
}

#[tokio::test]
async fn total_close_deadline_does_not_cancel_background_cleanup() {
    let (connection, server) = connected().await;
    // 持有真实清理路径需要的锁，确保完成条件不可达，无须用 sleep 猜测时序。
    let gate = connection.inner.pending_terminate.lock().await;
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        connection.close_with_timeout(Duration::from_millis(10)),
    )
    .await
    .expect("总等待预算必须生效");
    assert_eq!(result, Err(CloseError::Timeout));
    assert!(connection.is_closed());
    assert!(!connection.inner.close.cleanup_completed());
    drop(gate);
    assert_eq!(
        connection.close_with_timeout(Duration::from_secs(5)).await,
        Ok(())
    );
    join_server(server).await;
}

#[tokio::test]
async fn canceled_close_waiter_leaves_shared_driver_running() {
    use std::task::Poll;
    let (connection, server) = connected().await;
    let gate = connection.inner.pending_terminate.lock().await;
    let mut waiter = Box::pin(connection.close_with_timeout(Duration::from_secs(5)));
    std::future::poll_fn(|cx| {
        assert!(waiter.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(waiter);
    assert!(connection.is_closed());
    drop(gate);
    assert_eq!(
        connection.close_with_timeout(Duration::from_secs(5)).await,
        Ok(())
    );
    join_server(server).await;
}

#[tokio::test]
async fn cleanup_timeout_is_reported_instead_of_success() {
    let (connection, server) = connected().await;
    let gate = connection.inner.pending_terminate.lock().await;
    connection.inner.finish(None);
    let result = connection.close_with_timeout(Duration::from_secs(5)).await;
    assert_eq!(result, Err(CloseError::CleanupIncomplete));
    assert!(!connection.inner.close.cleanup_completed());
    drop(gate);
    let mut cleanup = connection.inner.close.subscribe_cleanup();
    tokio::time::timeout(Duration::from_secs(5), wait_until_true(&mut cleanup))
        .await
        .unwrap();
    assert_eq!(
        connection.close_with_timeout(Duration::from_secs(5)).await,
        Ok(())
    );
    join_server(server).await;
}
