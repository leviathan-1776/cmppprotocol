//! `loadtest` 的 isolated 模式（schema=2）：独立网关进程、同连接预热、窗口/排空阶段和调用到终态延迟。
//!
//! 用法：`cargo run --release --example loadtest -- mode=isolated [k=v ...]`
//! 参数（默认值）：duration=10 warmup=2 connections=1 parallel=8 window=64 delay_ms=0
//! deliver_window=0 sample_every=64 long=0 dest_count=1；调优默认值：spool_capacity=256
//! batch_frames=64 batch_bytes=65536 event_timeout_ms=1000；其他：server_nodelay=1 alloc=0
//! close_diagnostics=0（0|1）；udh_cooldown_ms 覆盖长短信 UDH 引用冷却时间（未指定时用协议库默认 300 秒）。
//! role=client（默认）会启动独立网关子进程 role=gateway，并通过 stdin/stdout 控制阶段。
//!
//! 约束：duration>0；connections=1..=128；window>0；parallel<=1024 且 parallel>0 或
//! deliver_window>0；deliver_window<=65536；dest_count=1..=255。
//! long=1 发送 500 字中文长短信；delay_ms 模拟网关 SUBMIT_RESP 延迟；deliver_window>0 时
//! 网关在阶段内维持指定数量的在途 DELIVER；sample_every=0 关闭延迟采样（LATENCY 样本数为 0）；
//! alloc=1 统计整个进程的成功分配/重分配请求，须与吞吐轮次分开解读。
//!
//! 阶段：warmup（warmup=0 时跳过）与 measure，每阶段依次输出以下 schema=2 报告：
//! - `LATENCY schema=2 role=... phase=... metric=... samples=... p50_us=... p95_us=... p99_us=...`：
//!   客户端指标为 call_to_all_terminals、call_to_segment_terminal、submit_return，
//!   网关指标为 deliver_ack_rtt。
//! - `RESOURCE schema=2 role=... phase=... cpu_seconds=... snapshot_elapsed_secs=...
//!   timer_overshoot_us=... working_set_bytes=... process_peak_working_set_bytes=...`。
//! - `GATEWAY schema=2 phase=... sent=... acked=... acked_window=... submits=...
//!   max_worker_start_lag_us=... allocations=... allocated_bytes=...`。
//! - `RESULT_V2 schema=2 phase=... duration_secs=... observed_secs=... control_rtt_us=...
//!   connections=... segments=... responses=... responses_window=... responses_drain=...
//!   submit_rate=... delivers=... delivers_window=... delivers_outside_window=... deliver_rate=...
//!   early_terminals=... sampled_calls=... sample_every=... write_frames=... write_batches=...
//!   lifetime_event_depth_peak=... alloc_enabled=... allocations=... allocated_bytes=... healthy=true`。
//! - 控制与生命周期行：`LISTEN ports=...`、`READY`、`RUNNING phase=...`、`DRAINED phase=...`、
//!   `PROCESS schema=2 client_pid=... gateway_pid=...`、`COMPLETE schema=2 healthy=true`；
//!   close_diagnostics=1 时客户端额外打印 `DIAG_CONFIG close_diagnostics=1 max_messages=64 max_samples=120`。
use super::{FrameReader, SECRET, allocation_meter, percentile};
use cmppprotocol::pdu::{ConnectResp, Deliver, SubmitResp, compute_authenticator_ismg};
use cmppprotocol::{
    CMPP_ACTIVE_TEST, CMPP_DELIVER_RESP, CMPP_SUBMIT, CMPP_TERMINATE, CMPP_VERSION_20, CmppConfig,
    CmppConnection, CmppProtocolParams, ConnectionMetrics, Event, Pdu, SubmitOptions,
};
use std::collections::HashMap;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, tcp::OwnedWriteHalf};
use tokio::sync::{Mutex as AsyncMutex, mpsc};

#[path = "close_diagnostics.rs"]
mod close_diagnostics;
#[path = "latency_tracker.rs"]
mod latency_tracker;
#[path = "process_meter.rs"]
mod process_meter;
use latency_tracker::Tracker;

#[derive(Clone)]
struct Settings {
    duration: Duration,
    warmup: Duration,
    connections: usize,
    parallel: usize,
    window: usize,
    delay: Duration,
    deliver_window: usize,
    sample_every: u64,
    long: bool,
    cooldown: Option<Duration>,
    server_nodelay: bool,
    alloc: bool,
    spool: usize,
    batch_frames: usize,
    batch_bytes: usize,
    event_timeout_ms: u64,
    dest_count: usize,
}

impl Settings {
    fn parse(args: &HashMap<String, String>) -> Self {
        let number = |key: &str, default: u64| {
            args.get(key).map_or(default, |s| {
                s.parse().unwrap_or_else(|_| panic!("invalid {key}={s}"))
            })
        };
        for key in args.keys() {
            assert!(
                [
                    "mode",
                    "role",
                    "duration",
                    "warmup",
                    "connections",
                    "parallel",
                    "window",
                    "delay_ms",
                    "deliver_window",
                    "sample_every",
                    "long",
                    "udh_cooldown_ms",
                    "server_nodelay",
                    "alloc",
                    "spool_capacity",
                    "batch_frames",
                    "batch_bytes",
                    "event_timeout_ms",
                    "dest_count",
                    "close_diagnostics"
                ]
                .contains(&key.as_str()),
                "unsupported isolated argument: {key}"
            );
        }
        let s = Self {
            duration: Duration::from_secs(number("duration", 10)),
            warmup: Duration::from_secs(number("warmup", 2)),
            connections: number("connections", 1) as usize,
            parallel: number("parallel", 8) as usize,
            window: number("window", 64) as usize,
            delay: Duration::from_millis(number("delay_ms", 0)),
            deliver_window: number("deliver_window", 0) as usize,
            sample_every: number("sample_every", 64),
            long: number("long", 0) == 1,
            cooldown: args
                .get("udh_cooldown_ms")
                .map(|_| Duration::from_millis(number("udh_cooldown_ms", 300_000))),
            server_nodelay: number("server_nodelay", 1) == 1,
            alloc: number("alloc", 0) == 1,
            spool: number("spool_capacity", 256) as usize,
            batch_frames: number("batch_frames", 64) as usize,
            batch_bytes: number("batch_bytes", 65536) as usize,
            event_timeout_ms: number("event_timeout_ms", 1000),
            dest_count: number("dest_count", 1) as usize,
        };
        assert!(!s.duration.is_zero() && (1..=128).contains(&s.connections));
        assert!(s.window > 0 && s.parallel <= 1024 && (s.parallel > 0 || s.deliver_window > 0));
        assert!(s.deliver_window <= 65536 && (1..=255).contains(&s.dest_count));
        s
    }
}

fn distribution(role: &str, phase: &str, metric: &str, values: &mut [Duration]) {
    values.sort_unstable();
    println!(
        "LATENCY schema=2 role={role} phase={phase} metric={metric} samples={} p50_us={} p95_us={} p99_us={}",
        values.len(),
        percentile(values, 50.0).as_micros(),
        percentile(values, 95.0).as_micros(),
        percentile(values, 99.0).as_micros()
    );
}

fn resources(
    role: &str,
    phase: &str,
    begin: process_meter::Snapshot,
    end: process_meter::Snapshot,
    elapsed: Duration,
    configured: Duration,
) {
    println!(
        "RESOURCE schema=2 role={role} phase={phase} cpu_seconds={:.6} snapshot_elapsed_secs={:.6} timer_overshoot_us={} working_set_bytes={} process_peak_working_set_bytes={}",
        end.cpu_seconds - begin.cpu_seconds,
        elapsed.as_secs_f64(),
        elapsed.saturating_sub(configured).as_micros(),
        end.working_set_bytes,
        end.peak_working_set_bytes
    );
}

#[derive(Default)]
struct GatewayStats {
    sent: u64,
    acked: u64,
    acked_window: u64,
    submits: u64,
    start_lag_us: u128,
    rtt: Vec<Duration>,
}

enum Command {
    Run(Instant, Duration),
    End,
}

async fn send_pdu(writer: &Arc<AsyncMutex<OwnedWriteHalf>>, pdu: Pdu, sequence: u32) {
    writer
        .lock()
        .await
        .write_all(&pdu.encode(sequence))
        .await
        .expect("gateway write");
}

async fn gateway_worker(
    listener: TcpListener,
    settings: Settings,
    mut commands: mpsc::Receiver<Command>,
    ready: mpsc::Sender<()>,
    drained: mpsc::Sender<()>,
    reports: mpsc::Sender<GatewayStats>,
) {
    let (stream, _) = listener.accept().await.expect("gateway accept");
    stream.set_nodelay(settings.server_nodelay).unwrap();
    let (read, write) = stream.into_split();
    let writer = Arc::new(AsyncMutex::new(write));
    let mut reader = FrameReader::new(read);
    let (header, body) = reader.next_frame().await.unwrap().expect("CONNECT");
    let Pdu::Connect(connect) = Pdu::decode(header, &body).unwrap() else {
        panic!("expected CONNECT")
    };
    send_pdu(
        &writer,
        Pdu::ConnectResp(ConnectResp {
            status: 0,
            authenticator_ismg: compute_authenticator_ismg(
                0,
                &connect.authenticator_source,
                SECRET,
            ),
            version: 0x20,
        }),
        header.sequence_id,
    )
    .await;
    ready.send(()).await.unwrap();
    let mut next_deliver = 1u32;
    loop {
        let (start, duration) = tokio::select! {
            command = commands.recv() => match command { Some(Command::Run(start, d)) => (start, d), _ => panic!("expected RUN") },
            frame = reader.next_frame() => {
                let Some((h, _)) = frame.unwrap() else { return; };
                match h.command_id {
                    CMPP_ACTIVE_TEST => send_pdu(&writer, Pdu::ActiveTestResp, h.sequence_id).await,
                    CMPP_TERMINATE => { send_pdu(&writer, Pdu::TerminateResp, h.sequence_id).await; return; },
                    _ => panic!("traffic outside gateway phase"),
                }
                continue;
            }
        };
        let deadline = start + duration;
        let deadline_sleep = tokio::time::sleep_until(deadline.into());
        tokio::pin!(deadline_sleep);
        let mut pending = HashMap::new();
        let mut stats = GatewayStats {
            start_lag_us: start.elapsed().as_micros(),
            ..GatewayStats::default()
        };
        let mut delayed = tokio::task::JoinSet::new();
        let mut signalled = false;
        let mut stopped = false;
        let deliver = Deliver {
            msg_id: [7; 8],
            dest_id: "10690001".into(),
            service_id: "SVC".into(),
            tp_pid: 0,
            tp_udhi: 0,
            msg_fmt: 0,
            src_terminal_id: "13800138000".into(),
            registered_delivery: 0,
            msg_content: vec![b'x'; 100],
        };
        for _ in 0..settings.deliver_window {
            if Instant::now() >= deadline {
                break;
            }
            let sent_at = Instant::now();
            send_pdu(&writer, Pdu::Deliver(deliver.clone()), next_deliver).await;
            pending.insert(next_deliver, sent_at);
            next_deliver = next_deliver
                .checked_add(1)
                .expect("DELIVER sequence exhausted");
            stats.sent += 1;
        }
        loop {
            if stopped && pending.is_empty() && !signalled {
                drained.send(()).await.unwrap();
                signalled = true;
            }
            tokio::select! {
                command = commands.recv() => {
                    assert!(matches!(command, Some(Command::End)) && signalled, "END before drain");
                    break;
                }
                _ = &mut deadline_sleep, if !stopped => { stopped = true; }
                result = delayed.join_next(), if !delayed.is_empty() => { result.unwrap().expect("delayed response panic"); }
                frame = reader.next_frame() => {
                    let (h, _) = frame.unwrap().expect("gateway disconnected during phase");
                    match h.command_id {
                        CMPP_SUBMIT => {
                            stats.submits += 1;
                            let respond = {
                                let writer = writer.clone(); let delay = settings.delay;
                                async move {
                                    if !delay.is_zero() { tokio::time::sleep(delay).await; }
                                    send_pdu(&writer, Pdu::SubmitResp(SubmitResp { msg_id: [9; 8], result: 0 }), h.sequence_id).await;
                                }
                            };
                            if settings.delay.is_zero() { respond.await; } else { delayed.spawn(respond); }
                        }
                        CMPP_DELIVER_RESP => {
                            let now = Instant::now();
                            let sent_at = pending.remove(&h.sequence_id).expect("duplicate/unknown DELIVER_RESP");
                            stats.acked += 1;
                            if now < deadline { stats.acked_window += 1; }
                            if settings.sample_every > 0 && u64::from(h.sequence_id) % settings.sample_every == 0 {
                                stats.rtt.push(now.duration_since(sent_at));
                            }
                            if now < deadline {
                                let sent_at = Instant::now();
                                send_pdu(&writer, Pdu::Deliver(deliver.clone()), next_deliver).await;
                                pending.insert(next_deliver, sent_at);
                                next_deliver = next_deliver.checked_add(1).expect("DELIVER sequence exhausted");
                                stats.sent += 1;
                            }
                        }
                        CMPP_ACTIVE_TEST => send_pdu(&writer, Pdu::ActiveTestResp, h.sequence_id).await,
                        _ => panic!("unexpected gateway command during phase: {}", h.command_id),
                    }
                }
            }
        }
        while let Some(result) = delayed.join_next().await {
            result.expect("delayed response panic");
        }
        assert_eq!(stats.sent, stats.acked);
        reports.send(stats).await.unwrap();
    }
}

async fn gateway(settings: Settings) {
    let (ready_tx, mut ready_rx) = mpsc::channel(settings.connections);
    let (drained_tx, mut drained_rx) = mpsc::channel(settings.connections);
    let (report_tx, mut report_rx) = mpsc::channel(settings.connections);
    let mut jobs = tokio::task::JoinSet::new();
    let mut commands = Vec::new();
    let mut ports = Vec::new();
    for _ in 0..settings.connections {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        ports.push(listener.local_addr().unwrap().port().to_string());
        let (tx, rx) = mpsc::channel(1);
        commands.push(tx);
        jobs.spawn(gateway_worker(
            listener,
            settings.clone(),
            rx,
            ready_tx.clone(),
            drained_tx.clone(),
            report_tx.clone(),
        ));
    }
    drop(ready_tx);
    drop(drained_tx);
    drop(report_tx);
    println!("LISTEN ports={}", ports.join(","));
    for _ in 0..settings.connections {
        ready_rx.recv().await.expect("gateway handshake failed");
    }
    println!("READY");
    let mut input = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = input.next_line().await.unwrap() {
        if line == "FINISH" {
            break;
        }
        let parts: Vec<_> = line.split_whitespace().collect();
        assert!(parts.len() == 3 && parts[0] == "RUN");
        let phase = parts[1];
        let duration = Duration::from_millis(parts[2].parse().expect("RUN duration"));
        let before_alloc = allocation_meter::snapshot();
        allocation_meter::enable(settings.alloc);
        let before = process_meter::snapshot();
        let start = Instant::now();
        for command in &commands {
            command.send(Command::Run(start, duration)).await.unwrap();
        }
        println!("RUNNING phase={phase}");
        tokio::time::sleep_until((start + duration).into()).await;
        let end = process_meter::snapshot();
        resources("gateway", phase, before, end, start.elapsed(), duration);
        for _ in 0..settings.connections {
            drained_rx
                .recv()
                .await
                .expect("gateway failed before drain");
        }
        println!("DRAINED phase={phase}");
        assert_eq!(input.next_line().await.unwrap().as_deref(), Some("END"));
        for command in &commands {
            command.send(Command::End).await.unwrap();
        }
        let mut all = GatewayStats::default();
        for _ in 0..settings.connections {
            let s = report_rx.recv().await.expect("gateway report missing");
            all.sent += s.sent;
            all.acked += s.acked;
            all.acked_window += s.acked_window;
            all.submits += s.submits;
            all.start_lag_us = all.start_lag_us.max(s.start_lag_us);
            all.rtt.extend(s.rtt);
        }
        allocation_meter::enable(false);
        let after_alloc = allocation_meter::snapshot();
        distribution("gateway", phase, "deliver_ack_rtt", &mut all.rtt);
        println!(
            "GATEWAY schema=2 phase={phase} sent={} acked={} acked_window={} submits={} max_worker_start_lag_us={} allocations={} allocated_bytes={}",
            all.sent,
            all.acked,
            all.acked_window,
            all.submits,
            all.start_lag_us,
            after_alloc.0 - before_alloc.0,
            after_alloc.1 - before_alloc.1
        );
    }
    while let Some(job) = jobs.join_next().await {
        job.expect("gateway worker panic");
    }
}

#[derive(Default)]
struct ClientStats {
    start: Option<Instant>,
    deadline: Option<Instant>,
    calls: u64,
    segments: u64,
    responses: u64,
    responses_window: u64,
    delivers: u64,
    delivers_window: u64,
    failures: u64,
    timeouts: u64,
    drops: u64,
    disconnected: bool,
    tracker: Tracker,
}

struct Client {
    connection: CmppConnection,
    stats: Arc<Mutex<ClientStats>>,
    events: tokio::task::JoinHandle<()>,
}

async fn connect(port: u16, settings: &Settings) -> Client {
    let config = CmppConfig {
        host: "127.0.0.1".into(),
        port: port as i32,
        account: "901234".into(),
        password: SECRET.into(),
        version: CMPP_VERSION_20,
        protocol_params: CmppProtocolParams {
            window_size: settings.window,
            event_spool_capacity: settings.spool,
            write_batch_max_frames: settings.batch_frames,
            write_batch_max_bytes: settings.batch_bytes,
            event_backpressure_timeout_ms: settings.event_timeout_ms,
            ..CmppProtocolParams::default()
        },
    };
    let connection = if let Some(cooldown) = settings.cooldown {
        CmppConnection::connect_with_udh_reference_cooldown(config, cooldown).await
    } else {
        CmppConnection::connect(config).await
    }
    .expect("client connect");
    let mut rx = connection.take_events().await.unwrap();
    let stats = Arc::new(Mutex::new(ClientStats::default()));
    let event_stats = stats.clone();
    let track = settings.sample_every > 0;
    let events = tokio::spawn(async move {
        while let Some(event) = rx.recv().await {
            let consumed = Instant::now();
            let mut s = event_stats.lock().unwrap();
            let in_window = s.start.is_some_and(|start| consumed >= start)
                && s.deadline.is_some_and(|end| consumed < end);
            match event {
                Event::SubmitResp {
                    sequence_id,
                    result,
                    ..
                } => {
                    assert_eq!(result, 0, "gateway rejected submit");
                    s.responses += 1;
                    s.responses_window += u64::from(in_window);
                    if track {
                        s.tracker.terminal(sequence_id, consumed, true);
                    }
                }
                Event::SubmitTimeout { sequence_id, .. } => {
                    s.timeouts += 1;
                    if track {
                        s.tracker.terminal(sequence_id, consumed, false);
                    }
                }
                Event::SubmitDropped { sequence_id } => {
                    s.drops += 1;
                    if track {
                        s.tracker.terminal(sequence_id, consumed, false);
                    }
                }
                Event::Deliver(_) => {
                    s.delivers += 1;
                    s.delivers_window += u64::from(in_window);
                }
                Event::Disconnected(error) => {
                    if s.start.is_some() {
                        s.disconnected = true;
                        eprintln!("unexpected disconnect: {error}");
                    }
                    break;
                }
            }
        }
    });
    Client {
        connection,
        stats,
        events,
    }
}

async fn line(reader: &mut BufReader<tokio::process::ChildStdout>, prefix: &str) -> String {
    loop {
        let mut line = String::new();
        assert!(
            reader.read_line(&mut line).await.expect("gateway stdout") > 0,
            "gateway exited before {prefix}"
        );
        let line = line.trim().to_owned();
        println!("{line}");
        if line.starts_with(prefix) {
            return line;
        }
        assert!(
            line.starts_with("RESOURCE ") || line.starts_with("LATENCY "),
            "unexpected control line: {line}"
        );
    }
}

fn field(line: &str, key: &str) -> u64 {
    line.split_whitespace()
        .filter_map(|v| v.split_once('='))
        .find(|(k, _)| *k == key)
        .unwrap_or_else(|| panic!("missing {key}"))
        .1
        .parse()
        .unwrap()
}

async fn phase(
    clients: &[Client],
    settings: &Settings,
    phase: &str,
    duration: Duration,
    input: &mut tokio::process::ChildStdin,
    output: &mut BufReader<tokio::process::ChildStdout>,
) {
    for client in clients {
        assert!(
            !client.events.is_finished(),
            "event consumer already stopped"
        );
        *client.stats.lock().unwrap() = ClientStats::default();
    }
    let before_metrics: Vec<ConnectionMetrics> =
        clients.iter().map(|c| c.connection.metrics()).collect();
    let before_alloc = allocation_meter::snapshot();
    allocation_meter::enable(settings.alloc);
    let control_start = Instant::now();
    input
        .write_all(format!("RUN {phase} {}\n", duration.as_millis()).as_bytes())
        .await
        .unwrap();
    let running = line(output, "RUNNING ").await;
    assert_eq!(running, format!("RUNNING phase={phase}"));
    let before = process_meter::snapshot();
    let start = Instant::now();
    let control_rtt = start.duration_since(control_start);
    let deadline = start + duration;
    for client in clients {
        let mut s = client.stats.lock().unwrap();
        s.start = Some(start);
        s.deadline = Some(deadline);
    }
    let mut submitters = tokio::task::JoinSet::new();
    for client in clients {
        for _ in 0..settings.parallel {
            let conn = client.connection.clone();
            let stats = client.stats.clone();
            let settings = settings.clone();
            submitters.spawn(async move {
                let opts = SubmitOptions::new("SVC", "901234", "10690001", "13800138000")
                    .dest_terminal_ids(
                        (0..settings.dest_count)
                            .map(|i| format!("1380000{i:04}"))
                            .collect(),
                    );
                let content = if settings.long {
                    "压".repeat(500)
                } else {
                    "throughput".into()
                };
                while Instant::now() < deadline {
                    let (call, sampled) = {
                        let mut s = stats.lock().unwrap();
                        s.calls += 1;
                        if settings.sample_every > 0 {
                            s.tracker.begin();
                        }
                        (
                            s.calls,
                            settings.sample_every > 0 && s.calls % settings.sample_every == 0,
                        )
                    };
                    let started = Instant::now();
                    let result = conn.submit(&opts, &content, None).await;
                    let returned = Instant::now();
                    let mut s = stats.lock().unwrap();
                    let (ids, failed) = match result {
                        Ok(ids) => (ids, false),
                        Err(error) => {
                            eprintln!("submit failed: {error}");
                            s.failures += 1;
                            let ids = match error {
                                cmppprotocol::Error::PartialSubmit { sequence_ids, .. } => {
                                    sequence_ids
                                }
                                _ => Vec::new(),
                            };
                            (ids, true)
                        }
                    };
                    s.segments += ids.len() as u64;
                    if settings.sample_every > 0 {
                        s.tracker
                            .register(call, &ids, started, returned, sampled && !failed);
                    }
                    if failed {
                        break;
                    }
                }
            });
        }
    }
    tokio::time::sleep_until(deadline.into()).await;
    let end = process_meter::snapshot();
    resources("client", phase, before, end, start.elapsed(), duration);
    while let Some(result) = submitters.join_next().await {
        result.expect("submitter panic");
    }
    tokio::time::timeout(Duration::from_secs(15) + settings.delay * 8, async {
        loop {
            let complete = clients.iter().all(|c| {
                assert!(
                    !c.events.is_finished(),
                    "event consumer stopped during drain"
                );
                let s = c.stats.lock().unwrap();
                assert!(
                    !s.disconnected && s.failures == 0 && s.timeouts == 0 && s.drops == 0,
                    "unhealthy phase"
                );
                s.responses == s.segments && c.connection.metrics().submits_in_flight == 0
            });
            if complete {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(
            line(output, "DRAINED ").await,
            format!("DRAINED phase={phase}")
        );
        input.write_all(b"END\n").await.unwrap();
    })
    .await
    .expect("phase drain timed out");
    let gateway = line(output, "GATEWAY ").await;
    let sent = field(&gateway, "sent");
    let acked = field(&gateway, "acked");
    assert_eq!(sent, acked);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let consumed: u64 = clients
                .iter()
                .map(|c| c.stats.lock().unwrap().delivers)
                .sum();
            assert!(consumed <= acked, "extra DELIVER events");
            if consumed == acked {
                break;
            }
            for c in clients {
                assert!(
                    !c.events.is_finished(),
                    "event consumer stopped before DELIVER drain"
                );
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("DELIVER event drain timed out");
    allocation_meter::enable(false);
    let after_alloc = allocation_meter::snapshot();
    let mut segments = 0;
    let mut responses = 0;
    let mut responses_window = 0;
    let mut delivers = 0;
    let mut delivers_window = 0;
    let mut early = 0;
    let mut sampled = 0;
    let mut segment_latency = Vec::new();
    let mut call_latency = Vec::new();
    let mut submit_return = Vec::new();
    let mut write_frames = 0;
    let mut write_batches = 0;
    let mut peak = 0;
    for (c, before) in clients.iter().zip(before_metrics) {
        let mut s = c.stats.lock().unwrap();
        let m = c.connection.metrics();
        assert_eq!(s.segments, s.responses);
        assert_eq!(
            (s.failures, s.timeouts, s.drops, s.disconnected),
            (0, 0, 0, false)
        );
        assert_eq!(
            (
                m.submit_retries - before.submit_retries,
                m.events_dropped - before.events_dropped,
                m.submits_in_flight
            ),
            (0, 0, 0)
        );
        if settings.sample_every > 0 {
            s.tracker.assert_drained();
        }
        segments += s.segments;
        responses += s.responses;
        responses_window += s.responses_window;
        delivers += s.delivers;
        delivers_window += s.delivers_window;
        early += s.tracker.early_terminals;
        sampled += s.tracker.sampled_calls;
        segment_latency.append(&mut s.tracker.segment_latency);
        call_latency.append(&mut s.tracker.call_latency);
        submit_return.append(&mut s.tracker.submit_return);
        write_frames += m.write_frames - before.write_frames;
        write_batches += m.write_batches - before.write_batches;
        peak = peak.max(m.event_depth_peak);
        // 后续 phase 之前已经排空；本地 close 的 Disconnected 不作为提前关闭。
        s.start = None;
        s.deadline = None;
    }
    assert_eq!(
        segments,
        field(&gateway, "submits"),
        "gateway SUBMIT count mismatch"
    );
    assert_eq!(delivers, acked);
    assert_eq!(
        sampled as usize,
        call_latency.len(),
        "sampled calls missing terminals"
    );
    distribution("client", phase, "call_to_all_terminals", &mut call_latency);
    distribution(
        "client",
        phase,
        "call_to_segment_terminal",
        &mut segment_latency,
    );
    distribution("client", phase, "submit_return", &mut submit_return);
    println!(
        "RESULT_V2 schema=2 phase={phase} duration_secs={:.6} observed_secs={:.6} control_rtt_us={} connections={} segments={} responses={} responses_window={} responses_drain={} submit_rate={:.3} delivers={} delivers_window={} delivers_outside_window={} deliver_rate={:.3} early_terminals={} sampled_calls={} sample_every={} write_frames={} write_batches={} lifetime_event_depth_peak={} alloc_enabled={} allocations={} allocated_bytes={} healthy=true",
        duration.as_secs_f64(),
        start.elapsed().as_secs_f64(),
        control_rtt.as_micros(),
        settings.connections,
        segments,
        responses,
        responses_window,
        responses - responses_window,
        responses_window as f64 / duration.as_secs_f64(),
        delivers,
        delivers_window,
        delivers - delivers_window,
        delivers_window as f64 / duration.as_secs_f64(),
        early,
        sampled,
        settings.sample_every,
        write_frames,
        write_batches,
        peak,
        settings.alloc,
        after_alloc.0 - before_alloc.0,
        after_alloc.1 - before_alloc.1
    );
}

async fn client(settings: Settings) {
    let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
    command
        .args(std::env::args().skip(1).filter(|a| !a.starts_with("role=")))
        .arg("role=gateway")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    #[cfg(windows)]
    command.creation_flags(0x08000000); // CREATE_NO_WINDOW
    let mut child = command.spawn().expect("spawn gateway");
    println!(
        "PROCESS schema=2 client_pid={} gateway_pid={}",
        std::process::id(),
        child.id().unwrap()
    );
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let listen = line(&mut output, "LISTEN ").await;
    let ports: Vec<u16> = listen
        .strip_prefix("LISTEN ports=")
        .unwrap()
        .split(',')
        .map(|v| v.parse().unwrap())
        .collect();
    assert_eq!(ports.len(), settings.connections);
    let mut clients = Vec::new();
    for port in ports {
        clients.push(connect(port, &settings).await);
    }
    assert_eq!(line(&mut output, "READY").await, "READY");
    if !settings.warmup.is_zero() {
        phase(
            &clients,
            &settings,
            "warmup",
            settings.warmup,
            &mut input,
            &mut output,
        )
        .await;
    }
    phase(
        &clients,
        &settings,
        "measure",
        settings.duration,
        &mut input,
        &mut output,
    )
    .await;
    input.write_all(b"FINISH\n").await.unwrap();
    for c in clients {
        c.connection.close().await;
        c.events.await.expect("consumer panic");
    }
    drop(input);
    assert!(child.wait().await.unwrap().success(), "gateway failed");
    println!("COMPLETE schema=2 healthy=true");
}

pub async fn run(args: HashMap<String, String>) {
    let settings = Settings::parse(&args);
    let diagnostic = args
        .get("close_diagnostics")
        .map(String::as_str)
        .unwrap_or("0");
    assert!(matches!(diagnostic, "0" | "1"), "invalid close_diagnostics");
    let role = args.get("role").map(String::as_str).unwrap_or("client");
    let _diagnostics = (diagnostic == "1").then(|| close_diagnostics::start(role));
    if diagnostic == "1" && role == "client" {
        println!("DIAG_CONFIG close_diagnostics=1 max_messages=64 max_samples=120");
    }
    let budget =
        settings.duration + settings.warmup + settings.delay * 16 + Duration::from_secs(60);
    tokio::time::timeout(budget, async {
        match args.get("role").map(String::as_str).unwrap_or("client") {
            "client" => client(settings).await,
            "gateway" => gateway(settings).await,
            role => panic!("unsupported role: {role}"),
        }
    })
    .await
    .expect("isolated loadtest exceeded time budget");
}
