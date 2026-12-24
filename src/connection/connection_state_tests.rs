use super::*;

#[tokio::test]
async fn late_response_cancels_queued_attempt_before_writer_claim() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (seen_tx, seen_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut frames, mut write) = test_support::accept_login(&listener).await;
            let mut seen_tx = Some(seen_tx);
            while let Some(frame) = frames.next().await {
                let frame = frame.unwrap();
                match frame.pdu {
                    Pdu::Submit(_) => {
                        seen_tx.take().expect("不应实际写出重传帧").send(()).unwrap();
                    }
                    Pdu::ActiveTest => {
                        write
                            .write_all(&Pdu::ActiveTestResp.encode(frame.sequence_id))
                            .await
                            .unwrap();
                    }
                    Pdu::Terminate => {
                        write
                            .write_all(&Pdu::TerminateResp.encode(frame.sequence_id))
                            .await
                            .unwrap();
                        break;
                    }
                    other => panic!("意外 PDU: {:?}", other),
                }
            }
        });
        let conn = CmppConnection::connect(CmppConfig {
            host: "127.0.0.1".into(),
            port: address.port() as i32,
            account: "901234".into(),
            password: "secret".into(),
            version: crate::CMPP_VERSION_20,
            protocol_params: crate::config::CmppProtocolParams::default(),
        })
        .await
        .unwrap();
        let mut events = conn.take_events().await.unwrap();
        let opts = SubmitOptions::new("LATE", "901234", "10690112", "13800138112");
        let seq = conn.submit(&opts, "queued", None).await.unwrap()[0];
        seen_rx.await.unwrap();
        // 状态级故障注入：模拟 timeout 已排入 attempt 2，而 writer 尚未领取。
        // 以下步骤不 await，确定性覆盖迟到响应先于批量领取的顺序。
        let (key, packet) = {
            let mut pending = conn.inner.pending_submits.write();
            let entry = pending.get_mut(&seq).unwrap();
            assert!(matches!(
                entry.state,
                SubmitAttemptState::AwaitingResponse { attempt: 1, .. }
            ));
            entry.state = SubmitAttemptState::Queued { attempt: 2 };
            (
                SubmitAttemptKey {
                    sequence_id: seq,
                    submission_id: entry.submission_id,
                    attempt: 2,
                },
                entry.packet.clone(),
            )
        };
        let mut batch = vec![Outbound::submit(packet, key)];
        flush_submit_resps(&conn.inner, &mut vec![(seq, [7; 8], 0)]).await;
        conn.inner.claim_submit_attempts(&mut batch);
        assert!(batch.is_empty(), "已响应的旧 attempt 必须从写批次剔除");
        conn.inner.complete_submit_attempts(&[key], Instant::now());
        flush_submit_resps(&conn.inner, &mut vec![(seq, [7; 8], 0)]).await;
        assert!(!conn.inner.pending_submits.read().contains_key(&seq));
        assert_eq!(conn.metrics().submit_responses, 1);
        assert_eq!(conn.metrics().submits_in_flight, 0);
        assert!(matches!(events.recv().await, Some(Event::SubmitResp { sequence_id, .. }) if sequence_id == seq));
        conn.close().await;
        assert!(events.recv().await.is_none(), "重复响应和旧 attempt 不能追加终态");
        server.await.unwrap();
    })
    .await
    .expect("排队重传取消测试超时");
}

#[tokio::test]
async fn tcp_options_are_applied_to_socket() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    for enabled in [false, true] {
        let config = CmppConfig {
            host: "127.0.0.1".into(),
            port: addr.port() as i32,
            account: "901234".into(),
            password: "test".into(),
            version: crate::CMPP_VERSION_20,
            protocol_params: crate::config::CmppProtocolParams {
                tcp_nodelay: enabled,
                tcp_keepalive_secs: enabled.then_some(60),
                ..crate::config::CmppProtocolParams::default()
            },
        };
        let stream = setup_tcp(&config).await.unwrap();
        let (_peer, _) = listener.accept().await.unwrap();
        assert_eq!(stream.nodelay().unwrap(), enabled);
        assert_eq!(
            socket2::SockRef::from(&stream).keepalive().unwrap(),
            enabled
        );
    }
}

#[test]
fn event_depth_counts_batches_and_preserves_peak_after_release() {
    let depth = Arc::new(EventDepth::default());
    let batch = EventDepthPermit::new_n(depth.clone(), 128);
    let terminal = EventDepthPermit::new(depth.clone());
    assert_eq!(depth.current.load(Ordering::SeqCst), 129);
    assert_eq!(depth.peak.load(Ordering::Relaxed), 129);
    drop(batch);
    assert_eq!(depth.current.load(Ordering::SeqCst), 1);
    drop(terminal);
    assert_eq!(depth.current.load(Ordering::SeqCst), 0);
    assert_eq!(depth.peak.load(Ordering::Relaxed), 129);
}

#[tokio::test]
async fn configured_backpressure_budget_preserves_terminal_slot() {
    let (tx, mut rx) = mpsc::channel(2);
    let budget = Duration::from_millis(10);
    assert!(
        dispatch_event_with_budget(&tx, Event::SubmitDropped { sequence_id: 1 }, budget)
            .await
            .is_ok()
    );
    let result = tokio::time::timeout(
        Duration::from_millis(500),
        dispatch_event_with_budget(&tx, Event::SubmitDropped { sequence_id: 2 }, budget),
    )
    .await
    .expect("应采用 10ms 配置，不能仍等待默认 1 秒");
    assert!(matches!(result, Err(EventDispatchError::Backpressure)));
    assert!(
        tx.try_send(Event::Disconnected(Error::ChannelClosed))
            .is_ok()
    );
    assert!(matches!(
        rx.recv().await,
        Some(Event::SubmitDropped { sequence_id: 1 })
    ));
    assert!(matches!(rx.recv().await, Some(Event::Disconnected(_))));
}
