//! Mock 服务端公开 API 的集成测试：登录、提交应答、状态报告、上行短信和关闭。
use cmppprotocol::encoding::SmsEncoding;
use cmppprotocol::server::{MoMessage, ServerConnection, ServerEvent};
use cmppprotocol::{
    CMPP_VERSION_20, CmppConfig, CmppConnection, CmppFrameCodec, Connect, Deliver, DeliverReport,
    Error, Event, MsgIdGenerator, Pdu, Result, SubmitOptions, decode_msg_content,
};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::StreamExt;
use tokio_util::codec::FramedRead;

#[tokio::test]
async fn client_and_mock_server_complete_submit_report_and_mo() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let ids = Arc::new(MsgIdGenerator::new(1001).unwrap());
        let server_ids = ids.clone();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            serve_once(stream, server_ids).await
        });

        let config = CmppConfig::new("127.0.0.1", port, "901234", "secret");
        let connection = CmppConnection::connect(config).await.unwrap();
        let mut events = connection.take_events().await.unwrap();
        assert!(connection.take_events().await.is_none());

        let options = SubmitOptions::new("SVC", "901234", "10690001", "13800138000");
        let sequence_ids = connection.submit(&options, "测试短信", None).await.unwrap();
        assert_eq!(sequence_ids.len(), 1);

        let mut submit_resp_msg_id = None;
        let mut report = None;
        let mut mo = None;
        while submit_resp_msg_id.is_none() || report.is_none() || mo.is_none() {
            match events.recv().await.unwrap() {
                Event::SubmitResp {
                    sequence_id,
                    msg_id,
                    result,
                } => {
                    assert_eq!(sequence_id, sequence_ids[0]);
                    assert_eq!(result, 0);
                    submit_resp_msg_id = Some(msg_id);
                }
                Event::Deliver(deliver) => {
                    if let Some(parsed) = deliver.report() {
                        assert_eq!(deliver.registered_delivery, 1);
                        assert_eq!(deliver.dest_id, "10690001");
                        assert_eq!(deliver.service_id, "SVC");
                        assert_eq!(deliver.src_terminal_id, "13800138000");
                        report = Some(parsed);
                    } else {
                        assert_eq!(deliver.registered_delivery, 0);
                        assert_eq!(deliver.dest_id, "10690001");
                        assert_eq!(deliver.service_id, "MO");
                        assert_eq!(deliver.src_terminal_id, "13800138000");
                        mo = Some(deliver);
                    }
                }
                other => panic!("unexpected event: {other:?}"),
            }
        }

        let report = report.unwrap();
        assert_eq!(Some(report.msg_id), submit_resp_msg_id);
        assert_eq!(report.stat, "DELIVRD");
        assert_eq!(report.submit_time, "2612241200");
        assert_eq!(report.done_time, "2612241201");
        assert_eq!(report.dest_terminal_id, "13800138000");
        assert_eq!(report.smsc_sequence, 7);

        let mo = mo.unwrap();
        assert_eq!(mo.msg_fmt, 8);
        assert_eq!(
            decode_msg_content(mo.msg_fmt, mo.tp_udhi, &mo.msg_content),
            "测试上行"
        );

        connection
            .close_with_timeout(Duration::from_secs(5))
            .await
            .unwrap();
        if let Some(event) = events.recv().await {
            panic!("unexpected event after close: {event:?}");
        }
        assert!(events.recv().await.is_none());
        server.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

async fn serve_once(stream: TcpStream, ids: Arc<MsgIdGenerator>) -> Result<()> {
    let login = ServerConnection::accept(stream).await?;
    assert_eq!(login.source_addr(), "901234");
    assert!(login.verify_password("secret"));
    assert!(!login.verify_password("wrong"));
    let mut conn = login.approve(Some("secret")).await?;

    let mut handled_submit = false;
    loop {
        let Some(event) = conn.next_event().await? else {
            break;
        };
        match event {
            ServerEvent::Submit(request) => {
                assert!(!handled_submit, "unexpected duplicate SUBMIT");
                handled_submit = true;
                assert!(request.fragment.is_none());
                assert_eq!(request.content, "测试短信");
                assert_eq!(request.submit.service_id, "SVC");
                assert_eq!(request.submit.msg_src, "901234");
                assert_eq!(request.submit.src_id, "10690001");
                assert_eq!(request.submit.registered_delivery, 1);
                assert_eq!(request.submit.dest_terminal_ids, ["13800138000"]);

                let msg_id = ids.next();
                conn.respond(&request, msg_id, 0).await?;
                let submit = &request.submit;
                let report = DeliverReport {
                    msg_id,
                    stat: "DELIVRD".into(),
                    submit_time: "2612241200".into(),
                    done_time: "2612241201".into(),
                    dest_terminal_id: "13800138000".into(),
                    smsc_sequence: 7,
                };
                conn.send_report(report, &submit.src_id, &submit.service_id)
                    .await?;
                conn.send_mo(
                    MoMessage {
                        src_terminal_id: "13800138000".into(),
                        dest_id: "10690001".into(),
                        service_id: "MO".into(),
                        content: "测试上行".into(),
                        encoding: SmsEncoding::Ucs2,
                    },
                    ids.as_ref(),
                )
                .await?;
            }
            ServerEvent::DeliverResp {
                sequence_id,
                msg_id,
                result,
            } => {
                assert_ne!(sequence_id, 0);
                assert_ne!(msg_id, [0; 8]);
                assert_eq!(result, 0);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn server_rejects_unsupported_versions_and_bad_login() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = Arc::new(TcpListener::bind("127.0.0.1:0").await.unwrap());
        let addr = listener.local_addr().unwrap();

        for (version, expected_status) in [(0x21_u8, 4_u8), (0x1f, 5)] {
            let listener = listener.clone();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                match ServerConnection::accept(stream).await {
                    Err(Error::Auth(status)) => status,
                    Err(error) => panic!("unexpected accept error: {error}"),
                    Ok(_) => panic!("unsupported version must be rejected"),
                }
            });
            let (reply, sequence_id) = raw_connect(addr, "901234", "secret", version, 41).await;
            assert_eq!(sequence_id, 41);
            let Pdu::ConnectResp(resp) = reply else {
                panic!("expected CONNECT_RESP");
            };
            assert_eq!(resp.status, expected_status);
            assert!(resp.authenticator_ismg.iter().all(|&byte| byte == 0));
            assert_eq!(server.await.unwrap(), expected_status);
        }

        let listener_for_task = listener.clone();
        let server = tokio::spawn(async move {
            let (stream, _) = listener_for_task.accept().await.unwrap();
            let login = ServerConnection::accept(stream).await.unwrap();
            assert_eq!(login.source_addr(), "901234");
            assert!(login.verify_password("secret"));
            assert!(!login.verify_password("wrong"));
            login.reject(3).await.unwrap();
        });

        let (reply, sequence_id) = raw_connect(addr, "901234", "secret", CMPP_VERSION_20, 9).await;
        assert_eq!(sequence_id, 9);
        let Pdu::ConnectResp(resp) = reply else {
            panic!("expected CONNECT_RESP");
        };
        assert_eq!(resp.status, 3);
        assert!(resp.authenticator_ismg.iter().all(|&byte| byte == 0));
        server.await.unwrap();
    })
    .await
    .unwrap();
}

async fn raw_connect(
    addr: SocketAddr,
    account: &str,
    password: &str,
    version: u8,
    sequence_id: u32,
) -> (Pdu, u32) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (read_half, mut write_half) = stream.into_split();
    let connect = Connect::new(account, password, version);
    write_half
        .write_all(&Pdu::Connect(connect).encode(sequence_id))
        .await
        .unwrap();
    let mut frames = FramedRead::new(read_half, CmppFrameCodec);
    let frame = frames.next().await.unwrap().unwrap();
    (frame.pdu, frame.sequence_id)
}

#[test]
fn msg_id_generator_validates_gateway_id_and_packs_fields() {
    assert!(matches!(
        MsgIdGenerator::new(1 << 22),
        Err(Error::Config(_))
    ));

    let gateway_id = 0x2a_bcde;
    let ids = MsgIdGenerator::new(gateway_id).unwrap();
    let first = u64::from_be_bytes(ids.next());
    let second = u64::from_be_bytes(ids.next());
    assert_eq!(((first >> 16) & 0x3f_ffff) as u32, gateway_id);
    assert_eq!(((second >> 16) & 0x3f_ffff) as u32, gateway_id);
    assert_eq!((second & 0xffff) as u16, (first as u16).wrapping_add(1));

    let time = first >> 38;
    let month = (time >> 22) & 0x0f;
    let day = (time >> 17) & 0x1f;
    let hour = (time >> 12) & 0x1f;
    let minute = (time >> 6) & 0x3f;
    let second = time & 0x3f;
    assert!((1..=12).contains(&month), "month={month}");
    assert!((1..=31).contains(&day), "day={day}");
    assert!(hour <= 23, "hour={hour}");
    assert!(minute <= 59, "minute={minute}");
    assert!(second <= 59, "second={second}");
}

#[test]
fn deliver_report_try_encode_round_trips_and_rejects_invalid_fields() {
    let report = DeliverReport {
        msg_id: [1, 2, 3, 4, 5, 6, 7, 8],
        stat: "DELIVRD".into(),
        submit_time: "2612241200".into(),
        done_time: "2612241201".into(),
        dest_terminal_id: "13800138000".into(),
        smsc_sequence: 42,
    };
    let encoded = report.try_encode().unwrap();
    assert_eq!(encoded.len(), 60);
    assert_eq!(DeliverReport::parse(&encoded), Some(report.clone()));

    let deliver = Deliver {
        msg_id: report.msg_id,
        dest_id: "10690001".into(),
        service_id: "SVC".into(),
        tp_pid: 0,
        tp_udhi: 0,
        msg_fmt: 0,
        src_terminal_id: "13800138000".into(),
        registered_delivery: 1,
        msg_content: encoded,
    };
    assert_eq!(deliver.report(), Some(report.clone()));

    for mutate in [
        (|r: &mut DeliverReport| r.stat = "DELIVRDX".into()) as fn(&mut DeliverReport),
        |r| r.stat = "已".into(),
        |r| r.submit_time = "261224120".into(),
        |r| r.submit_time = "2613241200".into(),
        |r| r.done_time = "261224120a".into(),
        |r| r.dest_terminal_id = "1".repeat(22),
    ] {
        let mut bad = report.clone();
        mutate(&mut bad);
        assert!(matches!(bad.try_encode(), Err(Error::Config(_))));
    }
}
