//! Async CMPP 2.0 client connection。
//!
//! [`CmppConnection::connect`] 会执行完整登录 handshake（并校验 ISMG authenticator）
//! 后再返回。[`CmppConnection::submit`] 是 non-blocking：它将 message 入队
//! （受 sliding-window backpressure 约束），并立即返回分配好的 sequence id，
//! 符合 CMPP async、pipelined 的特性。所有 response，包括 SUBMIT_RESP、入站
//! DELIVER（status reports / MO）、submit timeout 和连接断开，都会通过
//! [`CmppConnection::take_events`] 返回的 channel 作为 [`Event`] 送达。

#[cfg(test)]
use std::future::Future;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{Mutex, Semaphore, mpsc, oneshot, watch};
#[cfg(test)]
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tokio_util::codec::{Decoder, FramedRead};

use crate::codec::CmppFrameCodec;
use crate::config::{CmppConfig, WINDOW_SIZE_ADVISORY_MAX};
use crate::encoding::{SubmitContentPlan, prepare_submit_content};
use crate::error::{Error, Result};
use crate::pdu::{Connect, Deliver, DeliverResp, Frame, Pdu, Submit, compute_authenticator_ismg};
use crate::submit::SubmitOptions;
use crate::types::{
    CODEC_INITIAL_CAPACITY, INCOMING_CHANNEL_CAPACITY, SEND_CHANNEL_CAPACITY,
    TIMEOUT_CHECK_INTERVAL,
};

mod close;
mod heartbeat;
use heartbeat::{HeartbeatAttemptKey, PendingHeartbeat};
mod event_routing;
mod event_spool;
use event_routing::drain_event_tickets;
mod outbound;
mod pending;
mod worker;
use outbound::{Outbound, OutboundKind};
use pending::{PendingSubmit, PendingSubmits, SubmitAttemptKey, SubmitAttemptState};
use worker::{WorkerTask, spawn_worker};

pub use close::CloseError;
use close::{CloseCoordinator, SUBMIT_DROPPED_BATCH_SIZE};
mod sequence;
mod udh;

use event_spool::{
    EmitOutcome, EventReservationError, EventSpool, EventTicket, ReserveOutcome,
    event_dispatcher_task,
};
#[cfg(test)]
use event_spool::{
    EventDepth, EventDepthPermit, EventDispatchError, EventSpoolItem, dispatch_event_with_budget,
};
use sequence::{SequenceLease, SequenceRegistry};
use udh::{
    DEFAULT_UDH_REFERENCE_COOLDOWN, MAX_UDH_REFERENCE_COOLDOWN, UDH_REFERENCE_POOL,
    UdhReferenceLease,
};

// control 队列需要容纳 DELIVER_RESP/心跳响应/TERMINATE；给足余量，避免
// 上行突发时 reader 因入队阻塞而停止读取 SUBMIT_RESP。
const CONTROL_CHANNEL_CAPACITY: usize = 256;
const CONTROL_BURST_LIMIT: usize = 16;
const WRITE_BATCH_INITIAL_CAPACITY: usize = 4 * 1024;
// reader 侧批量匹配 SUBMIT_RESP 的软上限：一次 read syscall 通常带回多个完整
// 帧，超限即先 flush（单次写锁批量匹配），约束单次锁内工作量与缓冲内存。
const SUBMIT_RESP_BATCH_MAX: usize = 256;
const MAX_SUBMIT_RETRY_SPREAD_TICKS: usize = 4;
const MAX_MANUAL_SEQUENCE_BATCHES: usize = 4;
const SUBMIT_TIMEOUT_LOG_SAMPLES: usize = 4;
const UNEXPECTED_PDU_LOG_INTERVAL: Duration = Duration::from_secs(1);

static TIMEOUT_JITTER_COUNTER: AtomicU64 = AtomicU64::new(0);
static LOG_MONOTONIC_EPOCH: LazyLock<Instant> = LazyLock::new(Instant::now);

/// [`CmppConnection`] 产生的 async event。
///
/// 从 [`CmppConnection::take_events`] 返回的 receiver 消费这些 event。
/// 使用 [`CmppConnection::submit`] 返回的 `sequence_id` 关联 `SubmitResp`/`SubmitTimeout`。
#[derive(Debug)]
pub enum Event {
    /// 收到先前已提交 segment 对应的 SUBMIT_RESP。
    SubmitResp {
        /// 当前 response 对应 SUBMIT 的 Sequence id。
        sequence_id: u32,
        /// ISMG 分配的 Message id（8 bytes）。
        msg_id: [u8; 8],
        /// Result code（0 = success）。
        result: u8,
    },
    /// 已提交的 segment 在 retry budget 内始终未收到 response。
    SubmitTimeout {
        /// timeout 的 SUBMIT 的 Sequence id。
        sequence_id: u32,
        /// 该 segment 完整写出到 socket 的尝试次数（含首次，不代表网关已接收）。at-least-once
        /// 语义下网关可能已受理其中任意一次——次数越大重复风险越高，调用方
        /// 可据此决定是否整条重发。
        attempts: u32,
    },
    /// connection 在该 segment 收到响应前已拆除（I/O 错误、peer 关闭、本地关闭等）。
    ///
    /// sequence id 已随 connection 隔离，不会复用，但网关可能已受理，重发可能重复。
    /// 消费者持续消费且未触发事件丢弃时，每个被 [`CmppConnection::submit`] 接受的
    /// sequence id 恰好会收到 `SubmitResp` / `SubmitTimeout` / `SubmitDropped` 三者之一。
    /// 背压超时、接收端关闭或拆连投递预算耗尽时允许丢失，缺失终态表示结果未知。
    SubmitDropped {
        /// 未收到响应的 SUBMIT 的 Sequence id。
        sequence_id: u32,
    },
    /// 入站 DELIVER：status report（见 [`Deliver::report`]）或 MO。
    Deliver(Deliver),
    /// connection 已拆除，后续不会再有 event。
    Disconnected(Error),
}

impl Event {
    /// 8-byte message id 的小写 hex 表示（`SubmitResp` helper）。
    pub fn msg_id_hex(msg_id: &[u8; 8]) -> String {
        crate::pdu::msg_id_hex(msg_id)
    }
}

/// [`CmppConnection`] 运行时计数器的瞬时快照（见 [`CmppConnection::metrics`]）。
///
/// 计数器从连接建立起累计，仅用于观测，不参与协议状态判断。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConnectionMetrics {
    /// 已通过窗口准入、进入待响应状态的 SUBMIT 总数。
    pub submits_admitted: u64,
    /// 匹配到在途 SUBMIT 的 SUBMIT_RESP 总数。
    pub submit_responses: u64,
    /// 因 response 超时触发的 SUBMIT 重传次数。
    pub submit_retries: u64,
    /// 重试预算耗尽、以 [`Event::SubmitTimeout`] 终结的 SUBMIT 总数。
    pub submit_timeouts: u64,
    /// 收到的 DELIVER（status report / MO）总数。
    pub delivers_received: u64,
    /// 未送达消费者即被丢弃的事件总数（事件积压关闭 / dispatcher 背压丢弃）。
    pub events_dropped: u64,
    /// 收到的非预期入站 PDU 总数。
    pub unexpected_pdus: u64,
    /// 观测瞬间在途（已准入、未终结）的 SUBMIT 数。
    pub submits_in_flight: usize,
    /// 配置的滑动窗口大小。
    pub window_size: usize,
    /// writer 完整写出成功的批次数，不含建连握手，失败批次不计入。
    pub write_batches: u64,
    /// 上述成功批次的协议帧总数（含控制帧和重传）；除以 write_batches 得平均批大小。
    pub write_frames: u64,
    /// spool 工单持有的事件数峰值（含 dispatcher 当前工单和尝试入队的工单）。
    /// 批量拆连按事件数计，Terminal 按 1 计，不含公开事件通道内的缓存。
    pub event_depth_peak: usize,
}

// 批量匹配后的响应已从 pending 移除；reader 被取消时也必须计入未投递结果。
struct UnpublishedResponses<'a> {
    inner: &'a Inner,
    remaining: usize,
}

impl Drop for UnpublishedResponses<'_> {
    fn drop(&mut self) {
        if self.remaining != 0 {
            self.inner.events.record_dropped(self.remaining as u64);
        }
    }
}

struct PendingTerminate {
    sequence_id: u32,
    response_tx: oneshot::Sender<()>,
    written: Arc<AtomicBool>,
    _sequence_lease: SequenceLease,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum ConnectionPhase {
    Open = 0,
    Closing = 1,
    Closed = 2,
}

/// `Arc` 后面的共享 connection state。
struct Inner {
    sequence_registry: Arc<SequenceRegistry>,
    submission_id_generator: AtomicU64,
    heartbeat_id_generator: AtomicU64,
    submit_tx: mpsc::Sender<Outbound>,
    control_tx: mpsc::Sender<Outbound>,
    events: EventSpool,
    reader_event_wait: Duration,
    unexpected_pdu_log_at: AtomicU64,
    unexpected_pdu_suppressed: AtomicUsize,
    terminal_reason: StdMutex<Option<Error>>,
    pending_submits: PendingSubmits,
    window_semaphore: Arc<Semaphore>,
    manual_batch_semaphore: Arc<Semaphore>,
    submit_admission: StdMutex<()>,
    heartbeat_pending: PendingHeartbeat,
    // 运行时观测 counters（Relaxed 即可：只统计，不参与协议状态判断）。
    submits_admitted: AtomicU64,
    submit_responses: AtomicU64,
    submit_retries: AtomicU64,
    submit_timeouts: AtomicU64,
    delivers_received: AtomicU64,
    unexpected_pdus: AtomicU64,
    write_batches: AtomicU64,
    write_frames: AtomicU64,
    phase: AtomicU8,
    phase_tx: watch::Sender<ConnectionPhase>,
    external_handles: AtomicUsize,
    drain_submits_on_close: AtomicBool,
    close: CloseCoordinator,
    pending_terminate: Mutex<Option<PendingTerminate>>,
    peer_terminate_seen: AtomicBool,
    peer_terminate_response_written: AtomicBool,
    runtime_handle: tokio::runtime::Handle,
    udh_reference_cooldown: Duration,
    response_timeout: Duration,
    retry_count: u32,
    window_size: usize,
    submit_retry_batch_size: usize,
    write_batch_max_frames: usize,
    write_batch_max_bytes: usize,
}

impl Inner {
    fn next_submission_id(&self) -> u64 {
        self.submission_id_generator.fetch_add(1, Ordering::Relaxed)
    }

    fn next_heartbeat_id(&self) -> u64 {
        self.heartbeat_id_generator.fetch_add(1, Ordering::Relaxed)
    }

    fn metrics(&self) -> ConnectionMetrics {
        ConnectionMetrics {
            submits_admitted: self.submits_admitted.load(Ordering::Relaxed),
            submit_responses: self.submit_responses.load(Ordering::Relaxed),
            submit_retries: self.submit_retries.load(Ordering::Relaxed),
            submit_timeouts: self.submit_timeouts.load(Ordering::Relaxed),
            delivers_received: self.delivers_received.load(Ordering::Relaxed),
            events_dropped: self.events.dropped(),
            unexpected_pdus: self.unexpected_pdus.load(Ordering::Relaxed),
            submits_in_flight: self
                .window_size
                .saturating_sub(self.window_semaphore.available_permits()),
            window_size: self.window_size,
            write_batches: self.write_batches.load(Ordering::Relaxed),
            write_frames: self.write_frames.load(Ordering::Relaxed),
            event_depth_peak: self.events.depth_peak(),
        }
    }

    fn phase(&self) -> ConnectionPhase {
        match self.phase.load(Ordering::SeqCst) {
            0 => ConnectionPhase::Open,
            1 => ConnectionPhase::Closing,
            _ => ConnectionPhase::Closed,
        }
    }

    fn begin_closing(&self, drain_submits: bool) -> bool {
        let _admission = self
            .submit_admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let phase = self.phase();
        if phase != ConnectionPhase::Open {
            if phase == ConnectionPhase::Closing && !drain_submits {
                self.drain_submits_on_close.store(false, Ordering::SeqCst);
            }
            return false;
        }
        self.drain_submits_on_close
            .store(drain_submits, Ordering::SeqCst);
        self.phase
            .store(ConnectionPhase::Closing as u8, Ordering::SeqCst);
        self.phase_tx.send_if_modified(|phase| {
            if *phase == ConnectionPhase::Open {
                *phase = ConnectionPhase::Closing;
                true
            } else {
                false
            }
        });
        true
    }

    fn transition_to_closed(&self) -> bool {
        let _admission = self
            .submit_admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self
            .phase
            .swap(ConnectionPhase::Closed as u8, Ordering::SeqCst)
            == ConnectionPhase::Closed as u8
        {
            return false;
        }
        self.phase_tx.send_replace(ConnectionPhase::Closed);
        true
    }

    /// 批量领取批内 SUBMIT attempt：单次 `pending_submits` 写锁 + admission 锁
    /// 完成整批 Queued→Writing 校验与转移，领取失败的帧从 batch 中原位移除
    /// （保持顺序）。admission 锁在整批期间持住，而 phase 迁移
    /// （begin_closing / transition_to_closed）同样需要该锁，因此批内 phase
    /// 判定与逐帧领取时完全一致。领取后必须完整写完该 frame，避免半包。
    fn claim_submit_attempts(&self, batch: &mut Vec<Outbound>) {
        let skipped = self
            .pending_submits
            .claim(batch, &self.submit_admission, || {
                self.phase() == ConnectionPhase::Open
                    || (self.phase() == ConnectionPhase::Closing
                        && self.drain_submits_on_close.load(Ordering::SeqCst))
            });
        for (sequence_id, attempt) in skipped {
            log::debug!(
                "跳过过期 SUBMIT attempt: seq_id={}, attempt={}",
                sequence_id,
                attempt
            );
        }
    }

    fn complete_submit_attempts(&self, keys: &[SubmitAttemptKey], written_at: Instant) {
        self.pending_submits.complete_writes(keys, written_at);
    }

    /// 统一完成 connection 终止；清理在 detached task 中继续，避免调用方取消留下半终态。
    fn finish(self: &Arc<Self>, reason: Option<Error>) {
        let reason = if self.peer_terminate_seen.load(Ordering::SeqCst) {
            Some(Error::Terminated)
        } else if self.events.overflowed() {
            Some(Error::ChannelClosed)
        } else {
            reason
        };
        let mut terminal_reason = self
            .terminal_reason
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.phase() == ConnectionPhase::Closed {
            return;
        }
        *terminal_reason = reason;
        if !self.transition_to_closed() {
            return;
        }
        drop(terminal_reason);
        self.drain_submits_on_close.store(false, Ordering::SeqCst);
        self.window_semaphore.close();
        self.manual_batch_semaphore.close();
        let inner = self.clone();
        let cleanup = async move { inner.cleanup().await };
        if let Ok(runtime_handle) = tokio::runtime::Handle::try_current() {
            runtime_handle.spawn(cleanup);
        } else {
            self.runtime_handle.spawn(cleanup);
        }
    }
}

/// Async CMPP 2.0 client connection。clone 成本低（通过 `Arc` 共享 state）。
pub struct CmppConnection {
    inner: Arc<Inner>,
    events_rx: Arc<Mutex<Option<mpsc::Receiver<Event>>>>,
    background_tasks: Arc<Mutex<Vec<WorkerTask>>>,
}

impl Clone for CmppConnection {
    fn clone(&self) -> Self {
        self.inner.external_handles.fetch_add(1, Ordering::SeqCst);
        CmppConnection {
            inner: self.inner.clone(),
            events_rx: self.events_rx.clone(),
            background_tasks: self.background_tasks.clone(),
        }
    }
}

impl Drop for CmppConnection {
    fn drop(&mut self) {
        if self.inner.external_handles.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.inner.finish(None);
        }
    }
}

impl CmppConnection {
    /// 连接到 ISMG 并完成 CMPP 登录 handshake。
    ///
    /// 只有成功收到 `CMPP_CONNECT_RESP` 后才返回；status 非零时返回 [`Error::Auth`]，
    /// 并且（除非在 config 中禁用）会校验 `AuthenticatorISMG`。
    pub async fn connect(config: CmppConfig) -> Result<CmppConnection> {
        Self::connect_with_udh_reference_cooldown(config, DEFAULT_UDH_REFERENCE_COOLDOWN).await
    }

    /// 连接到 ISMG，并指定已上线长短信的 8-bit UDH reference 隔离时间。
    ///
    /// cooldown 期间，同一实际 `Src_Id + Dest_Terminal_Id` 不会复用该 reference，
    /// 避免网关或终端将迟到分片与新长短信错误重组。
    pub async fn connect_with_udh_reference_cooldown(
        config: CmppConfig,
        udh_reference_cooldown: Duration,
    ) -> Result<CmppConnection> {
        config.validate().map_err(Error::Config)?;
        if config.protocol_params.window_size > WINDOW_SIZE_ADVISORY_MAX {
            log::warn!(
                "window_size={} 超过常见 ISMG 窗口值 {}，请确认网关支持该窗口大小",
                config.protocol_params.window_size,
                WINDOW_SIZE_ADVISORY_MAX
            );
        }
        if udh_reference_cooldown.is_zero() || udh_reference_cooldown > MAX_UDH_REFERENCE_COOLDOWN {
            return Err(Error::Config(
                "UDH reference cooldown 必须在 1ns 到 24h 之间".to_string(),
            ));
        }

        let params = config.protocol_params.clone();
        let stream = setup_tcp(&config).await?;
        let (read_half, write_half) = stream.into_split();
        let mut framed =
            FramedRead::with_capacity(read_half, CmppFrameCodec, CODEC_INITIAL_CAPACITY);
        let mut write_half = write_half;

        // --- handshake ---
        let connect = Connect::new(&config.account, &config.password, config.version);
        let auth_source = connect.authenticator_source;
        let connect_seq = 1u32;

        log::info!(
            "CMPP CONNECT: target={}:{}, account='{}'（len={}）, password_len={}, version=0x{:02x}, \
             timestamp={}, verify_authenticator={}",
            config.host,
            config.port,
            config.account,
            config.account.len(),
            config.password.len(),
            config.version,
            connect.timestamp,
            params.verify_authenticator
        );
        tokio::time::timeout(
            Duration::from_secs(params.connect_timeout),
            write_half.write_all(&Pdu::Connect(connect).encode(connect_seq)),
        )
        .await
        .map_err(|_| Error::Connect("CMPP CONNECT write 超时".into()))??;

        let resp = tokio::time::timeout(Duration::from_secs(params.connect_timeout), framed.next())
            .await
            .map_err(|_| Error::Connect("CONNECT_RESP 超时".into()))?;
        let frame = match resp {
            Some(Ok(f)) => f,
            Some(Err(e)) => return Err(e),
            None => return Err(Error::Connect("handshake 期间 connection 已关闭".into())),
        };
        let cr = match frame.pdu {
            Pdu::ConnectResp(cr) => cr,
            other => {
                return Err(Error::Connect(format!(
                    "期望 CONNECT_RESP，实际收到 command {:#010x}",
                    other.command_id()
                )));
            }
        };
        log::info!(
            "CMPP CONNECT_RESP: status={}, version=0x{:02x}, authenticator_ismg={}",
            cr.status,
            cr.version,
            hex_bytes(&cr.authenticator_ismg)
        );

        if cr.status != 0 {
            log::warn!(
                "CMPP 登录被拒绝: status={}, account='{}', host={}:{}",
                cr.status,
                config.account,
                config.host,
                config.port
            );
            return Err(Error::Auth(cr.status));
        }
        if params.verify_authenticator {
            let expected = compute_authenticator_ismg(cr.status, &auth_source, &config.password);
            if cr.authenticator_ismg != expected {
                log::error!(
                    "AuthenticatorISMG 校验失败: account='{}', host={}:{}, \
                     received={}, expected={}, ismg_all_zero={}",
                    config.account,
                    config.host,
                    config.port,
                    hex_bytes(&cr.authenticator_ismg),
                    hex_bytes(&expected),
                    cr.authenticator_ismg.iter().all(|&b| b == 0)
                );
                if cr.authenticator_ismg.iter().all(|&b| b == 0) {
                    log::error!(
                        "网关返回的 AuthenticatorISMG 全为 0，常见于未实现该字段的 ISMG；\
                         可将 verify_authenticator 设为 false 跳过校验"
                    );
                }
                return Err(Error::AuthenticatorMismatch);
            }
        } else {
            log::info!("已跳过 AuthenticatorISMG 校验 (verify_authenticator=false)");
        }
        log::info!("CMPP 登录成功: {}:{}", config.host, config.port);

        // --- 装配运行中的 connection ---
        let window_size = params.window_size;
        let submit_retry_batch_size = window_size
            .div_ceil(MAX_SUBMIT_RETRY_SPREAD_TICKS)
            .max(1)
            .min(window_size);
        let (submit_tx, submit_rx) = mpsc::channel::<Outbound>(SEND_CHANNEL_CAPACITY);
        let (control_tx, control_rx) = mpsc::channel::<Outbound>(CONTROL_CHANNEL_CAPACITY);
        let event_spool_capacity = params
            .event_spool_capacity
            .max(window_size.div_ceil(SUBMIT_DROPPED_BATCH_SIZE));
        let (event_spool, event_spool_rx) = EventSpool::new(event_spool_capacity);
        let (events_tx, events_rx) = mpsc::channel::<Event>(INCOMING_CHANNEL_CAPACITY);
        let (phase_tx, _) = watch::channel(ConnectionPhase::Open);
        let inner = Arc::new(Inner {
            sequence_registry: Arc::new(SequenceRegistry::new(2, window_size + 2)),
            submission_id_generator: AtomicU64::new(1),
            heartbeat_id_generator: AtomicU64::new(1),
            submit_tx,
            control_tx,
            events: event_spool,
            reader_event_wait: Duration::from_millis(params.event_backpressure_timeout_ms)
                .min(Duration::from_secs(params.response_timeout)),
            unexpected_pdu_log_at: AtomicU64::new(u64::MAX),
            unexpected_pdu_suppressed: AtomicUsize::new(0),
            terminal_reason: StdMutex::new(None),
            pending_submits: PendingSubmits::new(window_size),
            window_semaphore: Arc::new(Semaphore::new(window_size)),
            manual_batch_semaphore: Arc::new(Semaphore::new(
                window_size.min(MAX_MANUAL_SEQUENCE_BATCHES),
            )),
            submit_admission: StdMutex::new(()),
            heartbeat_pending: PendingHeartbeat::new(),
            submits_admitted: AtomicU64::new(0),
            submit_responses: AtomicU64::new(0),
            submit_retries: AtomicU64::new(0),
            submit_timeouts: AtomicU64::new(0),
            delivers_received: AtomicU64::new(0),
            unexpected_pdus: AtomicU64::new(0),
            write_batches: AtomicU64::new(0),
            write_frames: AtomicU64::new(0),
            phase: AtomicU8::new(ConnectionPhase::Open as u8),
            phase_tx,
            external_handles: AtomicUsize::new(1),
            drain_submits_on_close: AtomicBool::new(false),
            close: CloseCoordinator::new(0),
            pending_terminate: Mutex::new(None),
            peer_terminate_seen: AtomicBool::new(false),
            peer_terminate_response_written: AtomicBool::new(false),
            runtime_handle: tokio::runtime::Handle::current(),
            udh_reference_cooldown,
            response_timeout: Duration::from_secs(params.response_timeout),
            retry_count: params.retry_count,
            window_size,
            submit_retry_batch_size,
            write_batch_max_frames: params.write_batch_max_frames,
            write_batch_max_bytes: params.write_batch_max_bytes,
        });

        let framed_parts = framed.into_parts();
        let reader_io = framed_parts.io;
        let reader_codec = framed_parts.codec;
        let reader_buf = framed_parts.read_buf;

        let weak_inner = Arc::downgrade(&inner);
        let dispatcher_handle = tokio::spawn(event_dispatcher_task(
            event_spool_rx,
            events_tx,
            inner.events.counters(),
            Duration::from_millis(params.event_backpressure_timeout_ms),
            move || {
                if let Some(inner) = weak_inner.upgrade() {
                    inner.start_event_dispatch_backpressure_close();
                }
            },
        ));
        drop(dispatcher_handle);

        let writer = spawn_worker(
            "writer",
            inner.clone(),
            writer_task(
                inner.clone(),
                write_half,
                submit_rx,
                control_rx,
                inner.phase_tx.subscribe(),
            ),
        );
        let reader = spawn_worker(
            "reader",
            inner.clone(),
            reader_task(
                inner.clone(),
                reader_io,
                reader_codec,
                reader_buf,
                Duration::from_secs(params.read_idle_timeout),
                inner.phase_tx.subscribe(),
            ),
        );
        let heartbeat = spawn_worker(
            "heartbeat",
            inner.clone(),
            heartbeat_task(
                inner.clone(),
                Duration::from_secs(params.heartbeat_interval),
                inner.phase_tx.subscribe(),
            ),
        );
        let timeout = spawn_worker(
            "timeout",
            inner.clone(),
            timeout_task(inner.clone(), inner.phase_tx.subscribe()),
        );
        let background_tasks = Arc::new(Mutex::new(vec![writer, reader, heartbeat, timeout]));

        Ok(CmppConnection {
            inner,
            events_rx: Arc::new(Mutex::new(Some(events_rx))),
            background_tasks,
        })
    }

    /// 取走 event receiver。只有首次调用会返回 `Some`。
    pub async fn take_events(&self) -> Option<mpsc::Receiver<Event>> {
        self.events_rx.lock().await.take()
    }

    /// connection 是否已关闭。
    pub fn is_closed(&self) -> bool {
        self.inner.phase() != ConnectionPhase::Open
    }

    /// 返回当前连接的运行时 metrics 快照。
    ///
    /// 计数器从连接建立起累计，适合周期性采集用于监控与容量评估。
    pub fn metrics(&self) -> ConnectionMetrics {
        self.inner.metrics()
    }

    /// Submit message，并为每个 SMS segment 返回一个 sequence id。
    ///
    /// Non-blocking：调用只会在 sliding-window backpressure 时等待。同一重组域的
    /// 8-bit UDH reference 全部占用（瞬态，受 cooldown 约束）时会立即返回
    /// [`Error::ResourceExhausted`]（可退避重试）。对应的
    /// `SUBMIT_RESP` 会以 async 形式作为 [`Event::SubmitResp`]
    /// 到达（或到达 [`Event::SubmitTimeout`]；connection 提前拆除时为
    /// [`Event::SubmitDropped`]）。多 segment 长短信在发送中途因连接关闭失败时，
    /// 返回 [`Error::PartialSubmit`] 并携带已入队 segment 的 sequence id。
    /// 消费者须持续读取事件；背压超时、接收端关闭或拆连投递预算耗尽可能丢失终态，
    /// 此时未收到终态的 segment 结果未知，不能直接视为发送失败。
    /// 内容会自动 encode 并拆分（long SMS）。
    /// 当 `base_sequence_id` 为 `Some` 时，long SMS segment 会使用从该值开始的连续
    /// sequence id；否则由内部自动分配 sequence id。
    pub async fn submit(
        &self,
        options: &SubmitOptions,
        content: &str,
        base_sequence_id: Option<u32>,
    ) -> Result<Vec<u32>> {
        if self.is_closed() {
            return Err(Error::Closed);
        }

        if options.dest_terminal_ids.len() > u8::MAX as usize {
            return Err(Error::Config("SUBMIT destination 数量超过 255".to_string()));
        }
        // 在申请窗口、UDH reference 或 sequence id 前校验共享字段。
        let mut submit_template = options.build_submit_template();
        submit_template.validate_encode()?;
        let plan = prepare_submit_content(content)?;
        let segment_count = plan.segment_count();
        let mut phase_rx = self.inner.phase_tx.subscribe();
        let _manual_batch_permit = if base_sequence_id.is_some() {
            Some(tokio::select! {
                biased;
                _ = wait_until_not_open(&mut phase_rx) => return Err(Error::Closed),
                result = self.inner.manual_batch_semaphore.clone().acquire_owned() => {
                    result.map_err(|_| Error::Closed)?
                }
            })
        } else {
            None
        };

        let udh_reference_lease = if segment_count > 1 {
            let preferred = plan
                .preferred_ref()
                .ok_or_else(|| Error::Config("long SMS UDH 无效".to_string()))?;
            let bucket_ids =
                UDH_REFERENCE_POOL.bucket_ids(&options.src_id, &options.dest_terminal_ids);
            let lease = UDH_REFERENCE_POOL
                .try_acquire(bucket_ids, preferred, self.inner.udh_reference_cooldown)
                .ok_or_else(|| {
                    Error::ResourceExhausted(
                        "同一短信重组域的 8-bit UDH reference 已全部占用（受 cooldown 约束，稍后重试）"
                            .to_string(),
                    )
                })?;
            Some(lease)
        } else {
            None
        };
        let mut seq_ids = Vec::with_capacity(segment_count);
        let mut manual_sequence_leases = if let Some(base) = base_sequence_id {
            Some(
                self.inner
                    .sequence_registry
                    .reserve_batch(base, segment_count)
                    .ok_or_else(|| {
                        Error::Config(
                            "base_sequence_id 区间超过 255 段、包含重复值或已被当前 connection 使用"
                                .to_string(),
                        )
                    })?
                    .into_iter(),
            )
        } else {
            None
        };
        // 模板复用：共享字段只 clone 一次，逐段只覆盖 pk/UDH/content。
        for index in 0..segment_count {
            let sequence_lease = match manual_sequence_leases.as_mut() {
                Some(leases) => match leases.next() {
                    Some(lease) => Some(lease),
                    None => {
                        return Err(partial_submit_error(&mut seq_ids, Error::ChannelClosed));
                    }
                },
                None => None,
            };
            let sequence_id = match self
                .send_submit(
                    sequence_lease,
                    &mut submit_template,
                    &plan,
                    index,
                    udh_reference_lease.as_ref().map(|lease| lease.reference()),
                    udh_reference_lease.clone(),
                )
                .await
            {
                Ok(sequence_id) => sequence_id,
                Err(source) => return Err(partial_submit_error(&mut seq_ids, source)),
            };
            seq_ids.push(sequence_id);
        }

        Ok(seq_ids)
    }

    async fn send_submit(
        &self,
        sequence_lease: Option<SequenceLease>,
        submit_template: &mut Submit,
        plan: &SubmitContentPlan<'_>,
        segment_index: usize,
        udh_reference: Option<u8>,
        udh_reference_lease: Option<Arc<UdhReferenceLease>>,
    ) -> Result<u32> {
        let mut phase_rx = self.inner.phase_tx.subscribe();
        let permit = tokio::select! {
            biased;
            _ = wait_until_not_open(&mut phase_rx) => return Err(Error::Closed),
            result = self.inner.window_semaphore.clone().acquire_owned() => {
                result.map_err(|_| Error::Closed)?
            }
        };

        let segment = plan.segment(segment_index, udh_reference)?;
        submit_template.apply_segment(segment);
        let sequence_lease = match sequence_lease {
            Some(lease) => lease,
            None => match self.inner.sequence_registry.reserve_next() {
                Some(lease) => lease,
                None => {
                    self.inner.finish(Some(Error::ChannelClosed));
                    return Err(Error::ChannelClosed);
                }
            },
        };
        let sequence_id = sequence_lease.id();
        let bytes = submit_template.try_encode(sequence_id)?;
        let key = SubmitAttemptKey {
            sequence_id,
            submission_id: self.inner.next_submission_id(),
            attempt: 1,
        };
        let submit_tx = self.inner.submit_tx.clone();
        let queue_permit = tokio::select! {
            biased;
            _ = wait_until_not_open(&mut phase_rx) => return Err(Error::Closed),
            result = submit_tx.reserve_owned() => {
                match result {
                    Ok(permit) => permit,
                    Err(_) if self.inner.phase() == ConnectionPhase::Open => {
                        return Err(Error::ChannelClosed);
                    }
                    Err(_) => return Err(Error::Closed),
                }
            }
        };

        let result = self.inner.pending_submits.admit(
            key,
            PendingSubmit {
                submission_id: key.submission_id,
                packet: bytes.clone(),
                state: SubmitAttemptState::Queued { attempt: 1 },
                _udh_reference_lease: udh_reference_lease,
                _sequence_lease: sequence_lease,
                _window_permit: permit,
            },
            &self.inner.submit_admission,
            || self.inner.phase() == ConnectionPhase::Open,
            || {
                self.inner.submits_admitted.fetch_add(1, Ordering::Relaxed);
                queue_permit.send(Outbound::submit(bytes, key));
            },
        );
        if matches!(result, Err(Error::ChannelClosed)) {
            self.inner.finish(Some(Error::ChannelClosed));
        }
        result?;
        Ok(sequence_id)
    }
}

/// submit 中途失败时，把已入队的 segment id 装进 [`Error::PartialSubmit`]，
/// 让调用方仍能关联这些 segment 的终态事件。
fn partial_submit_error(sequence_ids: &mut Vec<u32>, source: Error) -> Error {
    Error::PartialSubmit {
        sequence_ids: std::mem::take(sequence_ids),
        source: Box::new(source),
    }
}

fn hex_bytes(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

/// 建立 TCP connection 并应用 socket options。
async fn setup_tcp(config: &CmppConfig) -> Result<TcpStream> {
    let addr = format!("{}:{}", config.host, config.port);
    let connect_timeout = Duration::from_secs(config.protocol_params.connect_timeout);

    let stream = tokio::time::timeout(connect_timeout, TcpStream::connect(&addr))
        .await
        .map_err(|_| {
            Error::Connect(format!(
                "connection 在 {}s 后超时",
                config.protocol_params.connect_timeout
            ))
        })?
        .map_err(|e| Error::Connect(format!("连接到 {} 失败: {}", addr, e)))?;

    if let Err(e) = stream.set_nodelay(config.protocol_params.tcp_nodelay) {
        log::warn!("设置 TCP_NODELAY 失败: {}（继续运行）", e);
    }
    configure_keepalive(&stream, &config.protocol_params);
    log::info!("TCP 已连接: {}", addr);
    Ok(stream)
}

/// 通过 `socket2` 实现跨平台 TCP keepalive。
fn configure_keepalive(stream: &TcpStream, params: &crate::config::CmppProtocolParams) {
    let sock = socket2::SockRef::from(stream);
    let Some(idle) = params.tcp_keepalive_secs else {
        if let Err(e) = sock.set_keepalive(false) {
            log::warn!("禁用 TCP keepalive 失败: {}（继续运行）", e);
        }
        return;
    };
    let ka = socket2::TcpKeepalive::new()
        .with_time(Duration::from_secs(idle))
        .with_interval(Duration::from_secs(params.tcp_keepalive_interval_secs));
    if let Err(e) = sock.set_tcp_keepalive(&ka) {
        log::warn!("设置 TCP keepalive 失败: {}（继续运行）", e);
    }
}

/// 将 send channel 中的数据写入 socket；shutdown 或 write error 时停止。
async fn wait_until_closed(phase_rx: &mut watch::Receiver<ConnectionPhase>) {
    loop {
        if *phase_rx.borrow() == ConnectionPhase::Closed {
            return;
        }
        if phase_rx.changed().await.is_err() {
            return;
        }
    }
}

async fn wait_until_not_open(phase_rx: &mut watch::Receiver<ConnectionPhase>) {
    loop {
        if *phase_rx.borrow() != ConnectionPhase::Open {
            return;
        }
        if phase_rx.changed().await.is_err() {
            return;
        }
    }
}

async fn wait_until_true(complete_rx: &mut watch::Receiver<bool>) {
    loop {
        if *complete_rx.borrow() {
            return;
        }
        if complete_rx.changed().await.is_err() {
            return;
        }
    }
}

async fn send_outbound_until_closed(
    tx: &mpsc::Sender<Outbound>,
    outbound: Outbound,
    phase_rx: &mut watch::Receiver<ConnectionPhase>,
) -> std::result::Result<(), ()> {
    tokio::select! {
        biased;
        _ = wait_until_closed(phase_rx) => Err(()),
        result = tx.send(outbound) => result.map_err(|_| ()),
    }
}

async fn send_until_closed(
    tx: &mpsc::Sender<Outbound>,
    bytes: Bytes,
    phase_rx: &mut watch::Receiver<ConnectionPhase>,
) -> std::result::Result<(), ()> {
    send_outbound_until_closed(tx, Outbound::plain(bytes), phase_rx).await
}

/// writer task：将出站 PDU 批量写入 socket。
///
/// 每轮先按优先级阻塞取到批次首帧，再用 `try_recv` 不阻塞地收割后续帧，拷贝进
/// 复用缓冲后以单次 `write_all` 写出，显著降低高吞吐下的 syscall 与定时器开销。
/// 组批过程逐帧保留既有语义：control/submit 的 burst 优先级交替、drain marker
/// 的“此前 SUBMIT 均已写出”顺序语义、DELIVER_RESP 的响应预算（批次写超时取
/// 各帧预算余量的最小值）、过期 attempt 与 open_only/取消帧的跳过。
async fn writer_task(
    inner: Arc<Inner>,
    mut writer: OwnedWriteHalf,
    mut submit_rx: mpsc::Receiver<Outbound>,
    mut control_rx: mpsc::Receiver<Outbound>,
    mut phase_rx: watch::Receiver<ConnectionPhase>,
) {
    let mut control_burst = 0usize;
    let mut batch_buf = BytesMut::with_capacity(WRITE_BATCH_INITIAL_CAPACITY);
    let mut batch: Vec<Outbound> = Vec::with_capacity(inner.write_batch_max_frames);
    // 复用的批量 complete 缓冲：收集批内 SUBMIT attempt key，单次写锁完成转移。
    let mut complete_keys: Vec<SubmitAttemptKey> = Vec::with_capacity(inner.write_batch_max_frames);
    'outer: loop {
        let phase = inner.phase();
        if phase == ConnectionPhase::Closed {
            let _ = writer.shutdown().await;
            break 'outer;
        }
        let can_send_submit = phase == ConnectionPhase::Open
            || (phase == ConnectionPhase::Closing
                && inner.drain_submits_on_close.load(Ordering::SeqCst));
        let next = if can_send_submit {
            if control_burst >= CONTROL_BURST_LIMIT {
                tokio::select! {
                    biased;
                    changed = phase_rx.changed() => {
                        if changed.is_err() {
                            break 'outer;
                        }
                        continue 'outer;
                    }
                    outbound = submit_rx.recv() => outbound.map(|outbound| (outbound, true)),
                    outbound = control_rx.recv() => outbound.map(|outbound| (outbound, false)),
                }
            } else {
                tokio::select! {
                    biased;
                    changed = phase_rx.changed() => {
                        if changed.is_err() {
                            break 'outer;
                        }
                        continue 'outer;
                    }
                    outbound = control_rx.recv() => outbound.map(|outbound| (outbound, false)),
                    outbound = submit_rx.recv() => outbound.map(|outbound| (outbound, true)),
                }
            }
        } else {
            tokio::select! {
                biased;
                changed = phase_rx.changed() => {
                    if changed.is_err() {
                        break 'outer;
                    }
                    continue 'outer;
                }
                outbound = control_rx.recv() => outbound.map(|outbound| (outbound, false)),
            }
        };

        let Some((first, first_is_submit)) = next else {
            inner.finish(Some(Error::ChannelClosed));
            break 'outer;
        };

        // —— 组批：首帧之后的帧通过 try_recv 收割，绝不阻塞 ——
        batch.clear();
        let mut batch_bytes = 0usize;
        let mut batch_has_budget = false;
        let mut batch_min_remaining: Option<Duration> = None;
        let mut pending_marker: Option<oneshot::Sender<()>> = None;
        let mut cursor = Some((first, first_is_submit));
        loop {
            let (outbound, is_submit) = match cursor.take() {
                Some(pair) => pair,
                None => {
                    if batch.len() >= inner.write_batch_max_frames
                        || batch_bytes >= inner.write_batch_max_bytes
                    {
                        break;
                    }
                    let phase_now = inner.phase();
                    let can_submit_now = phase_now == ConnectionPhase::Open
                        || (phase_now == ConnectionPhase::Closing
                            && inner.drain_submits_on_close.load(Ordering::SeqCst));
                    let picked = if can_submit_now && control_burst >= CONTROL_BURST_LIMIT {
                        submit_rx
                            .try_recv()
                            .ok()
                            .map(|outbound| (outbound, true))
                            .or_else(|| {
                                control_rx.try_recv().ok().map(|outbound| (outbound, false))
                            })
                    } else if can_submit_now {
                        control_rx
                            .try_recv()
                            .ok()
                            .map(|outbound| (outbound, false))
                            .or_else(|| submit_rx.try_recv().ok().map(|outbound| (outbound, true)))
                    } else {
                        control_rx.try_recv().ok().map(|outbound| (outbound, false))
                    };
                    match picked {
                        Some(pair) => pair,
                        None => break,
                    }
                }
            };

            if is_submit {
                control_burst = 0;
            } else {
                control_burst = control_burst.saturating_add(1);
            }

            if let OutboundKind::SubmitDrain { written_tx } = outbound.kind {
                // marker 的语义是“此前入队的 SUBMIT 都已写出”：先 flush 当前
                // 批次，再完成 marker（见 flush 后的处理）。
                pending_marker = Some(written_tx);
                break;
            }

            if is_submit && outbound.submit_attempt().is_none() {
                log::error!("submit queue 中存在缺少 attempt metadata 的报文");
                inner.finish(Some(Error::ChannelClosed));
                break 'outer;
            }
            if let Some(key) = outbound.heartbeat_attempt() {
                if !inner
                    .heartbeat_pending
                    .claim(key, &inner.submit_admission, || {
                        inner.phase() == ConnectionPhase::Open
                    })
                {
                    log::debug!(
                        "跳过过期 ACTIVE_TEST attempt: seq_id={}, attempt={}",
                        key.sequence_id,
                        key.attempt
                    );
                    continue;
                }
            }
            let phase_now = inner.phase();
            if matches!(outbound.kind, OutboundKind::Heartbeat(_))
                && phase_now != ConnectionPhase::Open
            {
                continue;
            }
            if matches!(outbound.kind, OutboundKind::LocalTerminate { .. })
                && inner
                    .peer_terminate_response_written
                    .load(Ordering::Acquire)
            {
                log::debug!("peer TERMINATE 已完成响应，取消尚未写出的本地 TERMINATE");
                continue;
            }
            if let Some(started_at) = outbound.response_budget_started_at() {
                match inner.response_timeout.checked_sub(started_at.elapsed()) {
                    Some(remaining) if !remaining.is_zero() => {
                        batch_has_budget = true;
                        batch_min_remaining = Some(match batch_min_remaining {
                            Some(current) => current.min(remaining),
                            None => remaining,
                        });
                    }
                    _ => {
                        log::warn!("CMPP DELIVER_RESP pipeline 响应超时");
                        inner.finish(Some(Error::Timeout));
                        break 'outer;
                    }
                }
            }
            batch_bytes = batch_bytes.saturating_add(outbound.packet.len());
            batch.push(outbound);
        }

        // —— 单次写锁批量领取整批 SUBMIT attempt（替代组批期间的逐帧 claim）——
        inner.claim_submit_attempts(&mut batch);

        if batch.is_empty() {
            // 批次内没有需要写出的帧（全部被跳过，或只有 marker）。
            if let Some(written_tx) = pending_marker {
                inner.drain_submits_on_close.store(false, Ordering::SeqCst);
                let _ = written_tx.send(());
            }
            continue 'outer;
        }

        // —— 批量写出：拷贝进复用缓冲，单次 write_all ——
        batch_buf.clear();
        for outbound in &batch {
            batch_buf.extend_from_slice(&outbound.packet);
        }
        let write_timeout = batch_min_remaining.unwrap_or(inner.response_timeout);
        let timed_write = tokio::select! {
            biased;
            _ = wait_until_closed(&mut phase_rx) => {
                let _ = writer.shutdown().await;
                break 'outer;
            }
            result = tokio::time::timeout(
                write_timeout,
                writer.write_all(&batch_buf),
            ) => result,
        };
        let write_result = match timed_write {
            Ok(result) => result,
            Err(_) if batch_has_budget => {
                log::warn!("CMPP DELIVER_RESP pipeline 响应超时");
                inner.finish(Some(Error::Timeout));
                break 'outer;
            }
            Err(_) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "CMPP socket write 超时",
            )),
        };
        match write_result {
            Ok(()) => {
                let written_at = Instant::now();
                inner.write_batches.fetch_add(1, Ordering::Relaxed);
                inner
                    .write_frames
                    .fetch_add(batch.len() as u64, Ordering::Relaxed);
                // 单次写锁批量完成整批 SUBMIT attempt 的 Writing→AwaitingResponse
                // 转移（或写入期间已响应时移除条目）。
                complete_keys.clear();
                for outbound in batch.iter() {
                    if let Some(key) = outbound.submit_attempt() {
                        complete_keys.push(key);
                    }
                }
                inner.complete_submit_attempts(&complete_keys, written_at);
                for outbound in batch.drain(..) {
                    match outbound.kind {
                        OutboundKind::Heartbeat(key) => {
                            inner.heartbeat_pending.complete_write(key, written_at)
                        }
                        OutboundKind::PeerTerminateResponse { written_tx } => {
                            inner
                                .peer_terminate_response_written
                                .store(true, Ordering::Release);
                            let _ = written_tx.send(());
                        }
                        OutboundKind::LocalTerminate {
                            written_flag,
                            written_tx,
                        } => {
                            written_flag.store(true, Ordering::Release);
                            let _ = written_tx.send(());
                        }
                        OutboundKind::DeliverResponse { ticket, event, .. } => {
                            if !ticket.publish(event) {
                                log::error!("协议响应已写出，但 event dispatcher 已不可用");
                            }
                        }
                        OutboundKind::SubmitDrain { written_tx } => {
                            let _ = written_tx.send(());
                        }
                        OutboundKind::Control | OutboundKind::Submit(_) => {}
                    }
                }
                if let Some(written_tx) = pending_marker {
                    inner.drain_submits_on_close.store(false, Ordering::SeqCst);
                    let _ = written_tx.send(());
                }
            }
            Err(e) => {
                log::warn!("CMPP write 错误: {}", e);
                inner.finish(Some(Error::Io(e)));
                break 'outer;
            }
        }
    }
    log::debug!("writer task 已退出");
}

/// 读取 frame，分发为 event，并自动回复 liveness/teardown PDU。
///
/// 读循环按“解码已缓冲帧 → flush 批量 SubmitResp → 阻塞读”三段推进：一次
/// read syscall 通常带回多个完整帧，SUBMIT_RESP 的 pending 匹配与事件发布按
/// 批合并（单次写锁），显著降低高吞吐下的锁次数。每个非 SubmitResp 帧处理
/// 前也会 flush，保持事件流的原有顺序；read_idle 仍以“字节间空闲”为语义，
/// 慢速但持续传输不会被误判为空闲连接。
async fn reader_task(
    inner: Arc<Inner>,
    mut reader: OwnedReadHalf,
    mut codec: CmppFrameCodec,
    mut read_buf: BytesMut,
    read_idle: Duration,
    mut phase_rx: watch::Receiver<ConnectionPhase>,
) {
    // 批量匹配缓冲：(sequence_id, msg_id, result)。
    let mut pending_resps: Vec<(u32, [u8; 8], u8)> = Vec::with_capacity(SUBMIT_RESP_BATCH_MAX);
    let mut local_terminate_acked = false;
    let reason: Error = 'outer: loop {
        // —— 解码已缓冲的完整帧（无 syscall）。与原 biased select 一致：
        //    Closed 之后不再消费缓冲中残留的帧 ——
        loop {
            if *phase_rx.borrow() == ConnectionPhase::Closed {
                flush_submit_resps(&inner, &mut pending_resps).await;
                return;
            }
            let frame = match codec.decode(&mut read_buf) {
                Ok(Some(frame)) => frame,
                Ok(None) => break,
                Err(e) => {
                    log::warn!("CMPP decode 错误: {}", e);
                    flush_submit_resps(&inner, &mut pending_resps).await;
                    break 'outer e;
                }
            };

            let Frame { sequence_id, pdu } = frame;
            match pdu {
                Pdu::SubmitResp(resp) => {
                    pending_resps.push((sequence_id, resp.msg_id, resp.result));
                    if pending_resps.len() >= SUBMIT_RESP_BATCH_MAX {
                        flush_submit_resps(&inner, &mut pending_resps).await;
                    }
                }
                Pdu::Deliver(deliver) => {
                    let response_budget_started_at = Instant::now();
                    flush_submit_resps(&inner, &mut pending_resps).await;
                    inner.delivers_received.fetch_add(1, Ordering::Relaxed);
                    let reservation = match inner.try_reserve_deferred_event(false) {
                        ReserveOutcome::Accepted(ticket) => Ok(ticket),
                        ReserveOutcome::Rejected(error) => Err(error),
                        ReserveOutcome::Wait => {
                            inner.reserve_reader_event(response_budget_started_at).await
                        }
                    };
                    let event_ticket = match reservation {
                        Ok(ticket) => ticket,
                        Err(EventReservationError::Overflowed) => {
                            log::debug!("event backlog 关闭期间忽略未确认的 DELIVER");
                            return;
                        }
                        Err(EventReservationError::Closed) => return,
                    };
                    let resp = Frame::new(
                        sequence_id,
                        Pdu::DeliverResp(DeliverResp {
                            msg_id: deliver.msg_id,
                            result: 0,
                        }),
                    );
                    let outbound = Outbound::event_after_write(
                        resp.encode(),
                        response_budget_started_at,
                        event_ticket,
                        Event::Deliver(deliver),
                    );
                    let remaining = inner
                        .response_timeout
                        .checked_sub(response_budget_started_at.elapsed())
                        .filter(|remaining| !remaining.is_zero());
                    let Some(remaining) = remaining else {
                        log::warn!("CMPP DELIVER_RESP pipeline 响应超时");
                        break 'outer Error::Timeout;
                    };
                    match tokio::time::timeout(
                        remaining,
                        send_outbound_until_closed(&inner.control_tx, outbound, &mut phase_rx),
                    )
                    .await
                    {
                        Ok(Ok(())) => {}
                        Ok(Err(())) => {
                            if inner.phase() == ConnectionPhase::Closed {
                                return;
                            }
                            break 'outer Error::ChannelClosed;
                        }
                        Err(_) => {
                            log::warn!("CMPP DELIVER_RESP pipeline 入队超时");
                            break 'outer Error::Timeout;
                        }
                    }
                }
                Pdu::ActiveTest => {
                    flush_submit_resps(&inner, &mut pending_resps).await;
                    if send_until_closed(
                        &inner.control_tx,
                        Frame::new(sequence_id, Pdu::ActiveTestResp).encode(),
                        &mut phase_rx,
                    )
                    .await
                    .is_err()
                    {
                        break 'outer Error::ChannelClosed;
                    }
                }
                Pdu::ActiveTestResp => {
                    flush_submit_resps(&inner, &mut pending_resps).await;
                    inner.heartbeat_pending.acknowledge(sequence_id);
                }
                Pdu::Terminate => {
                    flush_submit_resps(&inner, &mut pending_resps).await;
                    log::info!("peer 发送 CMPP_TERMINATE，正在拆除");
                    inner.peer_terminate_seen.store(true, Ordering::SeqCst);
                    inner.begin_closing(false);
                    inner.begin_event_drain();
                    let (outbound, written_rx) = Outbound::peer_terminate_response(
                        Frame::new(sequence_id, Pdu::TerminateResp).encode(),
                    );
                    let response_result = tokio::time::timeout(inner.response_timeout, async {
                        send_outbound_until_closed(&inner.control_tx, outbound, &mut phase_rx)
                            .await
                            .map_err(|_| ())?;
                        written_rx.await.map_err(|_| ())
                    })
                    .await;
                    if response_result.is_err() {
                        log::warn!("CMPP TERMINATE_RESP write 超时");
                    }
                    let response_written = matches!(response_result, Ok(Ok(())));
                    let local_terminate_written = inner
                        .pending_terminate
                        .lock()
                        .await
                        .as_ref()
                        .is_some_and(|pending| pending.written.load(Ordering::Acquire));
                    if response_written && local_terminate_written {
                        continue;
                    }
                    break 'outer Error::Terminated;
                }
                Pdu::TerminateResp => {
                    flush_submit_resps(&inner, &mut pending_resps).await;
                    log::debug!("收到 TERMINATE_RESP seq_id={}", sequence_id);
                    let response_tx = {
                        let mut pending = inner.pending_terminate.lock().await;
                        if pending
                            .as_ref()
                            .is_some_and(|pending| pending.sequence_id == sequence_id)
                        {
                            pending.take().map(|pending| pending.response_tx)
                        } else {
                            None
                        }
                    };
                    if let Some(response_tx) = response_tx {
                        local_terminate_acked = true;
                        let _ = response_tx.send(());
                    }
                }
                other => {
                    flush_submit_resps(&inner, &mut pending_resps).await;
                    inner.unexpected_pdus.fetch_add(1, Ordering::Relaxed);
                    if let Some(suppressed) = take_unexpected_pdu_log_slot(&inner) {
                        log::warn!(
                            "收到非预期入站 PDU: {:#010x}（自上次警告以来抑制 {} 条）",
                            other.command_id(),
                            suppressed
                        );
                    }
                }
            }
        }

        // —— 缓冲耗尽：先落地累积的 SubmitResp，再阻塞等待 socket ——
        flush_submit_resps(&inner, &mut pending_resps).await;
        let bytes_read = tokio::select! {
            biased;
            _ = wait_until_closed(&mut phase_rx) => return,
            res = tokio::time::timeout(read_idle, reader.read_buf(&mut read_buf)) => match res {
                Ok(Ok(bytes_read)) => bytes_read,
                Ok(Err(e)) => {
                    log::warn!("CMPP 读取错误: {}", e);
                    break 'outer Error::Io(e);
                }
                Err(_) => {
                    log::warn!("CMPP read idle timeout（{}s）", read_idle.as_secs());
                    break 'outer Error::Timeout;
                }
            }
        };
        if bytes_read == 0 {
            log::info!("CMPP connection 已由 peer 关闭");
            flush_submit_resps(&inner, &mut pending_resps).await;
            // 保持 FramedRead 的 EOF 语义：残留的不完整帧会得到 “bytes
            // remaining on stream” 错误，而不是把截断帧当作正常 peer close。
            // 内层解码循环已消费全部完整帧，decode_eof 不可能再产出帧。
            match codec.decode_eof(&mut read_buf) {
                // 合法 TERMINATE_RESP 后的 EOF 属于正常握手收尾，由 close driver
                // 完成事件排空；不能抢先发布 Disconnected(Closed)。截断帧仍报错。
                Ok(_) if local_terminate_acked => return,
                Ok(_) => break 'outer Error::Closed,
                Err(e) => break 'outer e,
            }
        }
    };

    inner.finish(Some(reason));
    log::debug!("reader task 已退出");
}

/// 批量落地累积的 SUBMIT_RESP：单次 `pending_submits` 写锁完成整批匹配与
/// 移除，事件按到达顺序发布。逐条语义与原实现一致：Writing 状态迁移为
/// RespondedWhileWriting（事件立即发出，写完时移除条目）；Queued /
/// AwaitingResponse 直接移除（Queued 命中意味着迟到响应抵消了排队中的
/// 重传）；RespondedWhileWriting / 未知 seq 视为重复响应，仅 debug 日志。
fn flush_submit_resps<'a>(
    inner: &'a Arc<Inner>,
    pending_resps: &'a mut Vec<(u32, [u8; 8], u8)>,
) -> impl std::future::Future<Output = ()> + 'a {
    // 常用路径在构造 future 前完成匹配和发布，仅容量不足时保存异步状态。
    // guard 同步创建并移入 future，未被 poll 就取消也会计入尚未发布的响应。
    let waiting = try_flush_submit_resps(inner, pending_resps);
    async move {
        if let Some((mut unpublished, start)) = waiting {
            for &(sequence_id, msg_id, result) in pending_resps.iter().skip(start) {
                let event = Event::SubmitResp {
                    sequence_id,
                    msg_id,
                    result,
                };
                if let EmitOutcome::Wait(event) = inner.try_emit_event(event, false) {
                    let _ = inner.emit_reader_event(event).await;
                }
                unpublished.remaining -= 1;
            }
            pending_resps.clear();
        }
    }
}

fn try_flush_submit_resps<'a>(
    inner: &'a Arc<Inner>,
    pending_resps: &mut Vec<(u32, [u8; 8], u8)>,
) -> Option<(UnpublishedResponses<'a>, usize)> {
    if pending_resps.is_empty() {
        return None;
    }
    let unknown = inner.pending_submits.match_responses(pending_resps);
    inner
        .submit_responses
        .fetch_add(pending_resps.len() as u64, Ordering::Relaxed);
    for sequence_id in unknown {
        log::debug!("收到未知或重复 seq_id={} 的 SUBMIT_RESP", sequence_id);
    }
    for (index, &(sequence_id, msg_id, result)) in pending_resps.iter().enumerate() {
        if inner.events.overflowed() {
            log::debug!(
                "event backlog 关闭期间收到 SUBMIT_RESP seq_id={}，仅完成协议状态迁移",
                sequence_id
            );
            inner.events.record_dropped(1);
        } else {
            let event = Event::SubmitResp {
                sequence_id,
                msg_id,
                result,
            };
            if matches!(inner.try_emit_event(event, false), EmitOutcome::Wait(_)) {
                return Some((
                    UnpublishedResponses {
                        inner,
                        remaining: pending_resps.len() - index,
                    },
                    index,
                ));
            }
        }
    }
    pending_resps.clear();
    None
}

/// 在没有未完成 heartbeat 时周期性发送 ACTIVE_TEST。
async fn heartbeat_task(
    inner: Arc<Inner>,
    interval: Duration,
    mut phase_rx: watch::Receiver<ConnectionPhase>,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = wait_until_not_open(&mut phase_rx) => break,
            _ = ticker.tick() => {}
        }
        let has_pending = !inner.heartbeat_pending.is_empty();
        if has_pending {
            continue;
        }
        let Some(sequence_lease) = inner.sequence_registry.reserve_next() else {
            inner.finish(Some(Error::ChannelClosed));
            break;
        };
        let key = HeartbeatAttemptKey {
            sequence_id: sequence_lease.id(),
            heartbeat_id: inner.next_heartbeat_id(),
            attempt: 1,
        };
        let control_tx = inner.control_tx.clone();
        let queue_permit = tokio::select! {
            biased;
            _ = wait_until_not_open(&mut phase_rx) => break,
            result = control_tx.reserve_owned() => match result {
                Ok(permit) => permit,
                Err(_) => {
                    if inner.phase() == ConnectionPhase::Open {
                        inner.finish(Some(Error::ChannelClosed));
                    }
                    break;
                }
            }
        };
        inner.heartbeat_pending.admit(
            key,
            sequence_lease,
            &inner.submit_admission,
            || inner.phase() == ConnectionPhase::Open,
            || {
                queue_permit.send(Outbound::heartbeat(
                    Pdu::ActiveTest.encode(key.sequence_id),
                    key,
                ));
            },
        );
    }
    log::debug!("heartbeat task 已退出");
}

/// 重传 timed-out SUBMIT 和 heartbeat；heartbeat 耗尽时拆除连接。
async fn timeout_task(inner: Arc<Inner>, mut phase_rx: watch::Receiver<ConnectionPhase>) {
    let timeout = inner.response_timeout;
    let retry_count = inner.retry_count;
    let active_check_interval =
        (timeout / MAX_SUBMIT_RETRY_SPREAD_TICKS as u32).min(TIMEOUT_CHECK_INTERVAL);
    let jitter = timeout_scan_jitter(active_check_interval);
    let mut ticker =
        tokio::time::interval_at(tokio::time::Instant::now() + jitter, active_check_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut expired_submits: Vec<(Instant, SubmitAttemptKey)> =
        Vec::with_capacity(inner.window_size);
    let mut timeout_samples = Vec::with_capacity(SUBMIT_TIMEOUT_LOG_SAMPLES);

    loop {
        tokio::select! {
            biased;
            _ = wait_until_not_open(&mut phase_rx) => break,
            _ = ticker.tick() => {}
        }
        let now = Instant::now();

        // Heartbeat 同样从完整写出后开始 timeout，不把队列等待误算为网络超时。
        let expired_heartbeat = inner.heartbeat_pending.expired(now, timeout);
        let mut exhausted = false;
        if let Some(key) = expired_heartbeat {
            if key.attempt >= retry_count {
                exhausted = inner.heartbeat_pending.expire(key);
            } else {
                let queue_permit = match inner.control_tx.clone().try_reserve_owned() {
                    Ok(permit) => Some(permit),
                    Err(mpsc::error::TrySendError::Full(_)) => None,
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        if inner.phase() == ConnectionPhase::Open {
                            inner.finish(Some(Error::ChannelClosed));
                        }
                        return;
                    }
                };
                if let Some(queue_permit) = queue_permit {
                    let next_key = HeartbeatAttemptKey {
                        attempt: key.attempt + 1,
                        ..key
                    };
                    let committed = inner.heartbeat_pending.retry(
                        key,
                        next_key,
                        &inner.submit_admission,
                        || inner.phase() == ConnectionPhase::Open,
                        || {
                            queue_permit.send(Outbound::heartbeat(
                                Pdu::ActiveTest.encode(key.sequence_id),
                                next_key,
                            ));
                        },
                    );
                    if committed {
                        log::debug!(
                            "正在重传 ACTIVE_TEST seq_id={}, attempt={}",
                            key.sequence_id,
                            next_key.attempt
                        );
                    }
                }
            }
        }
        if exhausted {
            log::error!("heartbeat 已耗尽，正在拆除 connection");
            inner.finish(Some(Error::Closed));
            return;
        }

        // SUBMIT timeout：只检查已经完整写出的 attempt，并按最老优先平滑处理。
        inner
            .pending_submits
            .collect_expired(now, timeout, &mut expired_submits);
        expired_submits.sort_unstable_by(|left, right| {
            left.0
                .cmp(&right.0)
                .then_with(|| left.1.sequence_id.cmp(&right.1.sequence_id))
                .then_with(|| left.1.submission_id.cmp(&right.1.submission_id))
        });
        expired_submits.truncate(inner.submit_retry_batch_size);
        timeout_samples.clear();
        let mut timed_out_submits = 0usize;

        for (_, key) in expired_submits.drain(..) {
            if key.attempt >= retry_count {
                let retired = inner.pending_submits.expire(key, || {
                    inner.emit_event(Event::SubmitTimeout {
                        sequence_id: key.sequence_id,
                        attempts: key.attempt,
                    })
                });
                if let Some(retired) = retired {
                    inner.submit_timeouts.fetch_add(1, Ordering::Relaxed);
                    timed_out_submits += 1;
                    if timeout_samples.len() < SUBMIT_TIMEOUT_LOG_SAMPLES {
                        timeout_samples.push(key.sequence_id);
                    }
                    if !retired {
                        log_submit_timeout_batch(timed_out_submits, &timeout_samples);
                        log::error!("sequence 隔离表已满，正在关闭 connection");
                        inner.finish(Some(Error::ChannelClosed));
                        return;
                    }
                }
                continue;
            }

            let queue_permit = match inner.submit_tx.clone().try_reserve_owned() {
                Ok(permit) => permit,
                Err(mpsc::error::TrySendError::Full(_)) => continue,
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    if inner.phase() == ConnectionPhase::Open {
                        inner.finish(Some(Error::ChannelClosed));
                    }
                    return;
                }
            };
            let next_key = SubmitAttemptKey {
                attempt: key.attempt + 1,
                ..key
            };
            let committed = inner.pending_submits.retry(
                key,
                next_key,
                &inner.submit_admission,
                || inner.phase() == ConnectionPhase::Open,
                |packet| {
                    queue_permit.send(Outbound::submit(packet, next_key));
                },
            );
            if committed {
                inner.submit_retries.fetch_add(1, Ordering::Relaxed);
                log::debug!(
                    "正在重传 SUBMIT seq_id={}, attempt={}",
                    key.sequence_id,
                    next_key.attempt
                );
            }
        }
        log_submit_timeout_batch(timed_out_submits, &timeout_samples);

        ticker.reset_after(active_check_interval);
    }
    log::debug!("timeout task 已退出");
}

/// 为每条 connection 的 timeout 扫描分配稳定但轻量的相位偏移，避免大量连接在
/// 同一秒同时扫描 pending map。偏移小于一个扫描周期，不改变“最多延迟一个 tick”
/// 的既有超时语义；不引入随机数依赖，也不跨 await 持有共享锁。
fn timeout_scan_jitter(interval: Duration) -> Duration {
    let interval_nanos = interval.as_nanos();
    if interval_nanos == 0 {
        return Duration::ZERO;
    }
    let slot = TIMEOUT_JITTER_COUNTER
        .fetch_add(1, Ordering::Relaxed)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let jitter_nanos = (u128::from(slot) % interval_nanos) as u64;
    Duration::from_nanos(jitter_nanos)
}

/// 为异常入站 PDU 提供按 connection 的时间窗限频，避免网关重传/错误流量把日志
/// I/O 放大成新的背压；返回值是本窗口内被抑制的条数。
fn take_unexpected_pdu_log_slot(inner: &Inner) -> Option<usize> {
    let now_millis = LOG_MONOTONIC_EPOCH.elapsed().as_millis() as u64;
    let interval_millis = UNEXPECTED_PDU_LOG_INTERVAL.as_millis() as u64;
    loop {
        let last = inner.unexpected_pdu_log_at.load(Ordering::Relaxed);
        if last != u64::MAX && now_millis.saturating_sub(last) < interval_millis {
            inner
                .unexpected_pdu_suppressed
                .fetch_add(1, Ordering::Relaxed);
            return None;
        }
        if inner
            .unexpected_pdu_log_at
            .compare_exchange(last, now_millis, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            return Some(inner.unexpected_pdu_suppressed.swap(0, Ordering::Relaxed));
        }
    }
}

fn log_submit_timeout_batch(count: usize, samples: &[u32]) {
    if count != 0 {
        log::warn!(
            "SUBMIT timeout，批量放弃重试: count={}, sample_seq_ids={:?}",
            count,
            samples
        );
    }
}

#[cfg(test)]
mod connection_state_tests;

#[cfg(test)]
mod burst_tests;

#[cfg(test)]
mod close_tests;

#[cfg(test)]
mod test_support;
