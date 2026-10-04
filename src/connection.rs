//! Async CMPP 2.0 client connection。
//!
//! [`CmppConnection::connect`] 会执行完整登录 handshake（并校验 ISMG authenticator）
//! 后再返回。[`CmppConnection::submit`] 是 non-blocking：它将 message 入队
//! （受 sliding-window backpressure 约束），并立即返回分配好的 sequence id，
//! 符合 CMPP async、pipelined 的特性。所有 response，包括 SUBMIT_RESP、入站
//! DELIVER（status reports / MO）、submit timeout 和连接断开，都会通过
//! [`CmppConnection::take_events`] 返回的 channel 作为 [`Event`] 送达。

use std::cmp::Reverse;
use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::future::Future;
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::LazyLock;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use parking_lot::{Mutex as PkMutex, MutexGuard as PkMutexGuard, RwLock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{Mutex, Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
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

const EVENT_SPOOL_EMERGENCY_CAPACITY: usize = 2;
// control 队列需要容纳 DELIVER_RESP/心跳响应/TERMINATE；给足余量，避免
// 上行突发时 reader 因入队阻塞而停止读取 SUBMIT_RESP。
const CONTROL_CHANNEL_CAPACITY: usize = 256;
const CONTROL_BURST_LIMIT: usize = 16;
const WRITE_BATCH_INITIAL_CAPACITY: usize = 4 * 1024;
// reader 侧批量匹配 SUBMIT_RESP 的软上限：一次 read syscall 通常带回多个完整
// 帧，超限即先 flush（单次写锁批量匹配），约束单次锁内工作量与缓冲内存。
const SUBMIT_RESP_BATCH_MAX: usize = 256;
// 拆连终态事件（SubmitDropped）每个 spool item 携带的数量上限：window=16384
// 时也只占 ≤128 个 spool 槽；实际普通容量至少覆盖这些批次，另留 emergency 槽。
const SUBMIT_DROPPED_BATCH_SIZE: usize = 128;
// fail_all_pending 对暂满 spool 的退避重试预算：dispatcher 背压后进入 discard
// 模式会快速排空；超预算则放弃并计数（有界内存契约）。
const TEARDOWN_EVENT_RETRY_BUDGET: Duration = Duration::from_secs(5);
const MAX_SUBMIT_RETRY_SPREAD_TICKS: usize = 4;
const MAX_MANUAL_SEQUENCE_BATCHES: usize = 4;
// 退休集合按区间保存；该上限约束 BTreeMap 节点数，而不是连续区间覆盖的 ID 数量。
const MAX_RETIRED_SEQUENCE_RANGES: usize = 65_536;
const SUBMIT_TIMEOUT_LOG_SAMPLES: usize = 4;
const UNEXPECTED_PDU_LOG_INTERVAL: Duration = Duration::from_secs(1);
const UDH_REFERENCE_BUCKET_COUNT: usize = 4096;
const DEFAULT_UDH_REFERENCE_COOLDOWN: Duration = Duration::from_secs(300);
const MAX_UDH_REFERENCE_COOLDOWN: Duration = Duration::from_secs(24 * 60 * 60);

static UDH_REFERENCE_POOL: LazyLock<UdhReferencePool> = LazyLock::new(UdhReferencePool::new);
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

enum EventSpoolItem {
    /// 立即发布的事件：事件本体直接进 spool，dispatcher 收到即转发，无
    /// oneshot 中转（SubmitResp / SubmitTimeout / SubmitDropped 等热路径事件）。
    Direct {
        event: Event,
        _depth_permit: EventDepthPermit,
    },
    /// 拆连终态事件批量：一个 spool 槽携带多个 SubmitDropped，避免大窗口
    /// 拆连的事件洪峰挤占 spool 容量（含留给 Terminal 的 emergency 槽）。
    Batch {
        events: Vec<Event>,
        _depth_permit: EventDepthPermit,
    },
    /// 延迟发布的事件：事件在后续条件满足（DELIVER_RESP 完整写出）后才通过
    /// oneshot 发布。
    Event {
        event_rx: oneshot::Receiver<Event>,
        _depth_permit: EventDepthPermit,
    },
    Terminal {
        reason: Option<Error>,
        _depth_permit: EventDepthPermit,
    },
}

#[derive(Default)]
struct EventDepth {
    capacity: usize,
    released: Notify,
    current: AtomicUsize,
    peak: AtomicUsize,
}

struct EventDepthPermit {
    depth: Arc<EventDepth>,
    count: usize,
}

impl EventDepthPermit {
    fn new(depth: Arc<EventDepth>) -> Self {
        Self::new_n(depth, 1)
    }

    fn new_n(depth: Arc<EventDepth>, count: usize) -> Self {
        let current = depth.current.fetch_add(count, Ordering::SeqCst) + count;
        // 只有出现新峰值才做额外的原子读改写，减少稳定负载下的共享缓存竞争。
        if current > depth.peak.load(Ordering::Relaxed) {
            depth.peak.fetch_max(current, Ordering::Relaxed);
        }
        EventDepthPermit { depth, count }
    }
}

impl Drop for EventDepthPermit {
    fn drop(&mut self) {
        let previous = self.depth.current.fetch_sub(self.count, Ordering::SeqCst);
        // 等待者只在满队列时注册；仅跨过容量边界需要通知。
        if previous >= self.depth.capacity && previous - self.count < self.depth.capacity {
            self.depth.released.notify_one();
        }
    }
}

// 批量匹配后的响应已从 pending 移除；reader 被取消时也必须计入未投递结果。
struct UnpublishedResponses<'a> {
    inner: &'a Inner,
    remaining: usize,
}

impl Drop for UnpublishedResponses<'_> {
    fn drop(&mut self) {
        if self.remaining != 0 {
            self.inner
                .events_dropped
                .fetch_add(self.remaining as u64, Ordering::Relaxed);
        }
    }
}

struct EventTicketTracker {
    pending_tx: watch::Sender<usize>,
}

struct EventTicketGuard {
    tracker: Arc<EventTicketTracker>,
}

impl EventTicketGuard {
    fn new(tracker: Arc<EventTicketTracker>) -> Self {
        tracker.pending_tx.send_modify(|pending| *pending += 1);
        EventTicketGuard { tracker }
    }
}

impl Drop for EventTicketGuard {
    fn drop(&mut self) {
        self.tracker.pending_tx.send_modify(|pending| *pending -= 1);
    }
}

struct EventTicket {
    event_tx: Option<oneshot::Sender<Event>>,
    _guard: Option<EventTicketGuard>,
}

#[derive(Default)]
struct UdhReferenceBucket {
    active: [u64; 4],
    cooling: [u64; 4],
    cooldowns: BinaryHeap<Reverse<(Instant, u8)>>,
}

struct UdhReferencePool {
    /// 每个 bucket 独立加锁：长短信的 acquire 要求“同一 reference 在所有相关
    /// bucket 同时可用”，按 bucket_id 升序同时持锁避免死锁；release 逐 bucket
    /// 加锁即可。不同重组域（源/目的地组合哈希到不同 bucket）不再竞争同一把锁。
    buckets: Vec<PkMutex<UdhReferenceBucket>>,
    hash_builder: RandomState,
}

struct UdhReferenceLease {
    bucket_ids: Box<[usize]>,
    reference: u8,
    cooldown: Duration,
    exposed: AtomicBool,
}

impl UdhReferencePool {
    fn new() -> Self {
        UdhReferencePool {
            buckets: (0..UDH_REFERENCE_BUCKET_COUNT)
                .map(|_| PkMutex::new(UdhReferenceBucket::default()))
                .collect(),
            hash_builder: RandomState::new(),
        }
    }

    fn bucket_ids(&self, src_id: &str, destinations: &[String]) -> Box<[usize]> {
        let source = normalize_udh_address(src_id);
        let mut bucket_ids = Vec::with_capacity(destinations.len().max(1));
        if destinations.is_empty() {
            bucket_ids.push(self.bucket_id(&source, &[0; 21]));
        } else {
            bucket_ids.extend(
                destinations.iter().map(|destination| {
                    self.bucket_id(&source, &normalize_udh_address(destination))
                }),
            );
            bucket_ids.sort_unstable();
            bucket_ids.dedup();
        }
        bucket_ids.into_boxed_slice()
    }

    fn bucket_id(&self, source: &[u8; 21], destination: &[u8; 21]) -> usize {
        let mut hasher = self.hash_builder.build_hasher();
        source.hash(&mut hasher);
        destination.hash(&mut hasher);
        (hasher.finish() as usize) & (UDH_REFERENCE_BUCKET_COUNT - 1)
    }

    fn try_acquire(
        &'static self,
        bucket_ids: Box<[usize]>,
        preferred: u8,
        cooldown: Duration,
    ) -> Option<Arc<UdhReferenceLease>> {
        let now = Instant::now();
        // 排序去重后按升序同时持锁：多线程并发 acquire 不会因加锁顺序交叉而死锁。
        let mut ids = bucket_ids.into_vec();
        ids.sort_unstable();
        ids.dedup();
        let mut guards: Vec<PkMutexGuard<'_, UdhReferenceBucket>> = ids
            .iter()
            .map(|&bucket_id| self.buckets[bucket_id].lock())
            .collect();
        for guard in guards.iter_mut() {
            purge_udh_cooldowns(guard, now);
        }

        for offset in 0..=u8::MAX {
            let reference = preferred.wrapping_add(offset);
            if guards
                .iter()
                .all(|guard| !udh_reference_is_set(guard, reference))
            {
                for guard in guards.iter_mut() {
                    set_udh_reference(&mut guard.active, reference);
                }
                return Some(Arc::new(UdhReferenceLease {
                    bucket_ids: ids.into_boxed_slice(),
                    reference,
                    cooldown,
                    exposed: AtomicBool::new(false),
                }));
            }
        }
        None
    }

    fn release(&self, lease: &UdhReferenceLease) {
        let now = Instant::now();
        let exposed = lease.exposed.load(Ordering::Acquire);
        let deadline = exposed.then(|| now.checked_add(lease.cooldown)).flatten();
        // 逐 bucket 加锁：各 bucket 的位图更新相互独立，无需同时持锁。
        for &bucket_id in lease.bucket_ids.iter() {
            let mut bucket = self.buckets[bucket_id].lock();
            clear_udh_reference(&mut bucket.active, lease.reference);
            if exposed {
                set_udh_reference(&mut bucket.cooling, lease.reference);
                if let Some(deadline) = deadline {
                    bucket.cooldowns.push(Reverse((deadline, lease.reference)));
                }
            }
        }
    }
}

impl UdhReferenceLease {
    fn reference(&self) -> u8 {
        self.reference
    }

    fn mark_exposed(&self) {
        self.exposed.store(true, Ordering::Release);
    }
}

impl Drop for UdhReferenceLease {
    fn drop(&mut self) {
        UDH_REFERENCE_POOL.release(self);
    }
}

fn normalize_udh_address(value: &str) -> [u8; 21] {
    let mut normalized = [0u8; 21];
    let bytes = value.as_bytes();
    let length = bytes.len().min(normalized.len());
    normalized[..length].copy_from_slice(&bytes[..length]);
    normalized
}

fn udh_reference_position(reference: u8) -> (usize, u64) {
    let index = reference as usize;
    (index / 64, 1u64 << (index % 64))
}

fn udh_reference_is_set(bucket: &UdhReferenceBucket, reference: u8) -> bool {
    let (word, mask) = udh_reference_position(reference);
    (bucket.active[word] | bucket.cooling[word]) & mask != 0
}

fn set_udh_reference(bitmap: &mut [u64; 4], reference: u8) {
    let (word, mask) = udh_reference_position(reference);
    bitmap[word] |= mask;
}

fn clear_udh_reference(bitmap: &mut [u64; 4], reference: u8) {
    let (word, mask) = udh_reference_position(reference);
    bitmap[word] &= !mask;
}

fn purge_udh_cooldowns(bucket: &mut UdhReferenceBucket, now: Instant) {
    while let Some(Reverse((deadline, reference))) = bucket.cooldowns.peek().copied() {
        if deadline > now {
            break;
        }
        bucket.cooldowns.pop();
        clear_udh_reference(&mut bucket.cooling, reference);
    }
}

struct SequenceState {
    next_automatic: Option<u32>,
    automatic_start: u32,
    automatic_used_through: Option<u32>,
    reserved: HashSet<u32>,
    /// 已上线的手动 sequence 以不相交闭区间保存；连续长短信只占一个区间。
    retired: BTreeMap<u32, u32>,
}

struct SequenceRegistry {
    state: StdMutex<SequenceState>,
}

impl SequenceRegistry {
    fn new(next: u32, capacity: usize) -> Self {
        let next = next.max(1);
        SequenceRegistry {
            state: StdMutex::new(SequenceState {
                next_automatic: Some(next),
                automatic_start: next,
                automatic_used_through: None,
                reserved: HashSet::with_capacity(capacity),
                retired: BTreeMap::new(),
            }),
        }
    }

    fn reserve_next(self: &Arc<Self>) -> Option<SequenceLease> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        loop {
            let sequence_id = state.next_automatic?;
            state.automatic_used_through = Some(sequence_id);
            state.next_automatic = sequence_id.checked_add(1);
            let retired_range = state
                .retired
                .range(..=sequence_id)
                .next_back()
                .map(|(&start, &end)| (start, end));
            if let Some((start, end)) = retired_range.filter(|&(_, end)| sequence_id <= end) {
                state.automatic_used_through = Some(end);
                state.next_automatic = end.checked_add(1);
                state.retired.remove(&start);
                if start < state.automatic_start {
                    // 0/1 不在自动前缀内；manual wrapping batch 可能把它们与
                    // 自动区间合并，跳过时只能清掉 [automatic_start, end]。
                    let manual_prefix_end = state.automatic_start - 1;
                    state.retired.insert(start, manual_prefix_end);
                }
                continue;
            }
            if state.reserved.insert(sequence_id) {
                return Some(SequenceLease {
                    sequence_id,
                    registry: self.clone(),
                    manual: false,
                    release_on_drop: true,
                });
            }
        }
    }

    fn reserve_batch(self: &Arc<Self>, base: u32, count: usize) -> Option<Vec<SequenceLease>> {
        if count > u8::MAX as usize {
            return None;
        }
        let mut ids = Vec::with_capacity(count);
        let mut seen = HashSet::with_capacity(count);
        for index in 0..count {
            let sequence_id = base.wrapping_add(index as u32);
            if !seen.insert(sequence_id) {
                return None;
            }
            ids.push(sequence_id);
        }

        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if ids.iter().any(|id| {
            state
                .automatic_used_through
                .is_some_and(|used_through| *id >= state.automatic_start && *id <= used_through)
                || state.reserved.contains(id)
                || retired_sequence_contains(&state.retired, *id)
        }) {
            return None;
        }
        state.reserved.extend(ids.iter().copied());
        Some(
            ids.into_iter()
                .map(|sequence_id| SequenceLease {
                    sequence_id,
                    registry: self.clone(),
                    manual: true,
                    release_on_drop: true,
                })
                .collect(),
        )
    }

    fn release(&self, sequence_id: u32) {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .reserved
            .remove(&sequence_id);
    }

    fn retire(&self, sequence_id: u32) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.automatic_used_through.is_some_and(|used_through| {
            sequence_id >= state.automatic_start && sequence_id <= used_through
        }) {
            state.reserved.remove(&sequence_id);
            return true;
        }
        if retired_sequence_contains(&state.retired, sequence_id) {
            state.reserved.remove(&sequence_id);
            return true;
        }
        if !insert_retired_sequence(&mut state.retired, sequence_id) {
            return false;
        }
        state.reserved.remove(&sequence_id);
        true
    }
}

fn retired_sequence_contains(retired: &BTreeMap<u32, u32>, sequence_id: u32) -> bool {
    retired
        .range(..=sequence_id)
        .next_back()
        .is_some_and(|(_, &end)| sequence_id <= end)
}

/// 插入一个未存在的 sequence，并尽可能与相邻区间合并。返回 false 表示已经达到
/// 不相交区间上限；此时调用方必须保留 reserved，随后关闭 connection，避免复用窗口。
fn insert_retired_sequence(retired: &mut BTreeMap<u32, u32>, sequence_id: u32) -> bool {
    let previous = retired
        .range(..=sequence_id)
        .next_back()
        .map(|(&start, &end)| (start, end));
    let next = retired
        .range(sequence_id..)
        .next()
        .map(|(&start, &end)| (start, end));
    let joins_previous = previous.is_some_and(|(_, end)| end.checked_add(1) == Some(sequence_id));
    let joins_next = next.is_some_and(|(start, _)| sequence_id.checked_add(1) == Some(start));

    match (joins_previous, joins_next) {
        (true, true) => {
            let (previous_start, _) = previous.expect("joins_previous implies previous");
            let (next_start, next_end) = next.expect("joins_next implies next");
            if let Some(previous_end) = retired.get_mut(&previous_start) {
                *previous_end = next_end;
            }
            retired.remove(&next_start);
        }
        (true, false) => {
            let (previous_start, _) = previous.expect("joins_previous implies previous");
            if let Some(previous_end) = retired.get_mut(&previous_start) {
                *previous_end = sequence_id;
            }
        }
        (false, true) => {
            let (next_start, next_end) = next.expect("joins_next implies next");
            retired.remove(&next_start);
            retired.insert(sequence_id, next_end);
        }
        (false, false) => {
            if retired.len() >= MAX_RETIRED_SEQUENCE_RANGES {
                return false;
            }
            retired.insert(sequence_id, sequence_id);
        }
    }
    true
}

struct SequenceLease {
    sequence_id: u32,
    registry: Arc<SequenceRegistry>,
    manual: bool,
    release_on_drop: bool,
}

impl SequenceLease {
    fn id(&self) -> u32 {
        self.sequence_id
    }

    /// 手动 sequence 上线或最终超时后立即隔离，避免迟到响应误配。
    fn retire(&mut self) -> bool {
        self.release_on_drop = false;
        self.registry.retire(self.sequence_id)
    }
}

impl Drop for SequenceLease {
    fn drop(&mut self) {
        if self.release_on_drop {
            self.registry.release(self.sequence_id);
        }
    }
}

impl EventTicket {
    fn publish(mut self, event: Event) -> bool {
        self.event_tx
            .take()
            .is_some_and(|event_tx| event_tx.send(event).is_ok())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EventAdmissionState {
    Open,
    Draining,
    Overflowed,
    Sealed,
    Terminal,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EventReservationError {
    Overflowed,
    Closed,
}

/// 正在等待 response 的 SUBMIT，用于 sliding-window 计数和重传跟踪。
struct PendingSubmit {
    submission_id: u64,
    packet: Bytes,
    state: SubmitAttemptState,
    _udh_reference_lease: Option<Arc<UdhReferenceLease>>,
    _sequence_lease: SequenceLease,
    _window_permit: OwnedSemaphorePermit,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SubmitAttemptState {
    Queued { attempt: u32 },
    Writing { attempt: u32 },
    AwaitingResponse { attempt: u32, written_at: Instant },
    RespondedWhileWriting { attempt: u32 },
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct SubmitAttemptKey {
    sequence_id: u32,
    submission_id: u64,
    attempt: u32,
}

struct PendingHeartbeat {
    heartbeat_id: u64,
    state: HeartbeatAttemptState,
    _sequence_lease: SequenceLease,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HeartbeatAttemptState {
    Queued { attempt: u32 },
    Writing { attempt: u32 },
    AwaitingResponse { attempt: u32, written_at: Instant },
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct HeartbeatAttemptKey {
    sequence_id: u32,
    heartbeat_id: u64,
    attempt: u32,
}

struct Outbound {
    packet: Bytes,
    response_budget_started_at: Option<Instant>,
    written_tx: Option<oneshot::Sender<()>>,
    written_flag: Option<Arc<AtomicBool>>,
    cancel_after_peer_terminate: bool,
    marks_peer_terminate_response: bool,
    open_only: bool,
    submit_drain_marker: bool,
    submit_attempt: Option<SubmitAttemptKey>,
    heartbeat_attempt: Option<HeartbeatAttemptKey>,
    event_after_write: Option<(EventTicket, Event)>,
}

impl Outbound {
    fn plain(packet: Bytes) -> Self {
        Outbound {
            packet,
            response_budget_started_at: None,
            written_tx: None,
            written_flag: None,
            cancel_after_peer_terminate: false,
            marks_peer_terminate_response: false,
            open_only: false,
            submit_drain_marker: false,
            submit_attempt: None,
            heartbeat_attempt: None,
            event_after_write: None,
        }
    }

    fn tracked(packet: Bytes) -> (Self, oneshot::Receiver<()>) {
        let (written_tx, written_rx) = oneshot::channel();
        (
            Outbound {
                packet,
                response_budget_started_at: None,
                written_tx: Some(written_tx),
                written_flag: None,
                cancel_after_peer_terminate: false,
                marks_peer_terminate_response: false,
                open_only: false,
                submit_drain_marker: false,
                submit_attempt: None,
                heartbeat_attempt: None,
                event_after_write: None,
            },
            written_rx,
        )
    }

    fn local_terminate(
        packet: Bytes,
        written_flag: Arc<AtomicBool>,
    ) -> (Self, oneshot::Receiver<()>) {
        let (mut outbound, written_rx) = Self::tracked(packet);
        outbound.written_flag = Some(written_flag);
        outbound.cancel_after_peer_terminate = true;
        (outbound, written_rx)
    }

    fn peer_terminate_response(packet: Bytes) -> (Self, oneshot::Receiver<()>) {
        let (mut outbound, written_rx) = Self::tracked(packet);
        outbound.marks_peer_terminate_response = true;
        (outbound, written_rx)
    }

    fn event_after_write(
        packet: Bytes,
        response_budget_started_at: Instant,
        ticket: EventTicket,
        event: Event,
    ) -> Self {
        let mut outbound = Self::plain(packet);
        outbound.response_budget_started_at = Some(response_budget_started_at);
        outbound.event_after_write = Some((ticket, event));
        outbound
    }

    fn submit(packet: Bytes, key: SubmitAttemptKey) -> Self {
        let mut outbound = Self::plain(packet);
        outbound.submit_attempt = Some(key);
        outbound
    }

    fn open_only(packet: Bytes) -> Self {
        let mut outbound = Self::plain(packet);
        outbound.open_only = true;
        outbound
    }

    fn heartbeat(packet: Bytes, key: HeartbeatAttemptKey) -> Self {
        let mut outbound = Self::open_only(packet);
        outbound.heartbeat_attempt = Some(key);
        outbound
    }

    fn submit_drain_marker() -> (Self, oneshot::Receiver<()>) {
        let (mut outbound, written_rx) = Self::tracked(Bytes::new());
        outbound.submit_drain_marker = true;
        (outbound, written_rx)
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
    event_spool_tx: mpsc::Sender<EventSpoolItem>,
    event_admission: StdMutex<EventAdmissionState>,
    event_depth: Arc<EventDepth>,
    event_spool_capacity: usize,
    reader_event_wait: Duration,
    event_tickets: Arc<EventTicketTracker>,
    event_overflowed: AtomicBool,
    unexpected_pdu_log_at: AtomicU64,
    unexpected_pdu_suppressed: AtomicUsize,
    terminal_reason: StdMutex<Option<Error>>,
    pending_submits: RwLock<HashMap<u32, PendingSubmit>>,
    window_semaphore: Arc<Semaphore>,
    manual_batch_semaphore: Arc<Semaphore>,
    submit_admission: StdMutex<()>,
    heartbeat_pending: RwLock<HashMap<u32, PendingHeartbeat>>,
    // 运行时观测 counters（Relaxed 即可：只统计，不参与协议状态判断）。
    submits_admitted: AtomicU64,
    submit_responses: AtomicU64,
    submit_retries: AtomicU64,
    submit_timeouts: AtomicU64,
    delivers_received: AtomicU64,
    events_dropped: AtomicU64,
    unexpected_pdus: AtomicU64,
    write_batches: AtomicU64,
    write_frames: AtomicU64,
    phase: AtomicU8,
    phase_tx: watch::Sender<ConnectionPhase>,
    external_handles: AtomicUsize,
    close_driver_started: AtomicBool,
    takeover_started: AtomicBool,
    drain_submits_on_close: AtomicBool,
    close_complete_tx: watch::Sender<bool>,
    cleanup_complete_tx: watch::Sender<bool>,
    workers_remaining: AtomicUsize,
    workers_complete_tx: watch::Sender<bool>,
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
            events_dropped: self.events_dropped.load(Ordering::Relaxed),
            unexpected_pdus: self.unexpected_pdus.load(Ordering::Relaxed),
            submits_in_flight: self
                .window_size
                .saturating_sub(self.window_semaphore.available_permits()),
            window_size: self.window_size,
            write_batches: self.write_batches.load(Ordering::Relaxed),
            write_frames: self.write_frames.load(Ordering::Relaxed),
            event_depth_peak: self.event_depth.peak.load(Ordering::Relaxed),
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

    /// 丢弃所有 pending SUBMIT；其 owned permit 会随 entry 一同释放。
    ///
    /// 拆连时为每个未终结的 sequence 尝试发布 [`Event::SubmitDropped`]。这里刻意绕过
    /// event admission 状态机：优雅关闭的 drain 会先 Sealed admission，而此时
    /// pending SUBMIT 的终态仍需尝试投递。事件按批打包成 spool item
    /// （每批 [`SUBMIT_DROPPED_BATCH_SIZE`] 个），使 window=16384 的拆连也只占
    /// ≤128 个 spool 槽；已有事件仍可能占满 spool，因此暂满时
    /// 做有界退避重试（dispatcher 在背压后会进入 discard 模式快速排空），重试
    /// 耗尽仍失败的事件计入 `events_dropped` 并输出 warn 日志。
    async fn fail_all_pending(self: &Arc<Self>) {
        let dropped: Vec<u32> = {
            let mut pending = self.pending_submits.write();
            if pending.is_empty() {
                return;
            }
            pending
                .drain()
                .filter_map(|(sequence_id, entry)| {
                    // 响应路径已接管终态及发布失败计数；writer 尚未收尾不能再补发关闭终态。
                    (!matches!(entry.state, SubmitAttemptState::RespondedWhileWriting { .. }))
                        .then_some(sequence_id)
                })
                .collect()
        };
        let retry_deadline = Instant::now() + TEARDOWN_EVENT_RETRY_BUDGET;
        let mut backoff = Duration::from_millis(1);
        for (index, chunk) in dropped.chunks(SUBMIT_DROPPED_BATCH_SIZE).enumerate() {
            let count = chunk.len();
            let mut item = EventSpoolItem::Batch {
                events: chunk
                    .iter()
                    .map(|&sequence_id| Event::SubmitDropped { sequence_id })
                    .collect(),
                _depth_permit: EventDepthPermit::new_n(self.event_depth.clone(), count),
            };
            let mut delivered = false;
            let mut spool_closed = false;
            while Instant::now() < retry_deadline {
                match self.event_spool_tx.try_send(item) {
                    Ok(()) => {
                        delivered = true;
                        break;
                    }
                    Err(mpsc::error::TrySendError::Full(returned)) => {
                        item = returned;
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(Duration::from_millis(20));
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        spool_closed = true;
                        break;
                    }
                }
            }
            if !delivered {
                self.events_dropped
                    .fetch_add(count as u64, Ordering::Relaxed);
                if spool_closed {
                    // dispatcher 已退出，当前及后续批次的终态事件都无法送达。
                    let remaining: usize = dropped
                        .chunks(SUBMIT_DROPPED_BATCH_SIZE)
                        .skip(index + 1)
                        .map(|c| c.len())
                        .sum();
                    self.events_dropped
                        .fetch_add(remaining as u64, Ordering::Relaxed);
                    log::warn!(
                        "event dispatcher 已退出，{} 个 SubmitDropped 终态事件无法送达",
                        count + remaining
                    );
                    return;
                }
                log::warn!(
                    "spool 重试预算耗尽，{} 个 SubmitDropped 终态事件被放弃（计入 events_dropped）",
                    count
                );
            }
        }
    }

    /// 批量领取批内 SUBMIT attempt：单次 `pending_submits` 写锁 + admission 锁
    /// 完成整批 Queued→Writing 校验与转移，领取失败的帧从 batch 中原位移除
    /// （保持顺序）。admission 锁在整批期间持住，而 phase 迁移
    /// （begin_closing / transition_to_closed）同样需要该锁，因此批内 phase
    /// 判定与逐帧领取时完全一致。领取后必须完整写完该 frame，避免半包。
    fn claim_submit_attempts(&self, batch: &mut Vec<Outbound>) {
        if !batch
            .iter()
            .any(|outbound| outbound.submit_attempt.is_some())
        {
            return;
        }
        let mut skipped: Vec<(u32, u32)> = Vec::new();
        {
            let mut pending = self.pending_submits.write();
            let _admission = self
                .submit_admission
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let phase = self.phase();
            let allowed = phase == ConnectionPhase::Open
                || (phase == ConnectionPhase::Closing
                    && self.drain_submits_on_close.load(Ordering::SeqCst));
            let mut retained = 0usize;
            for read in 0..batch.len() {
                let key = batch[read].submit_attempt;
                let claimed = match key {
                    Some(key) => {
                        let ok = allowed
                            && pending.get_mut(&key.sequence_id).is_some_and(|entry| {
                                if entry.submission_id != key.submission_id {
                                    return false;
                                }
                                match entry.state {
                                    SubmitAttemptState::Queued { attempt }
                                        if attempt == key.attempt =>
                                    {
                                        entry.state = SubmitAttemptState::Writing {
                                            attempt: key.attempt,
                                        };
                                        true
                                    }
                                    _ => false,
                                }
                            });
                        if !ok {
                            skipped.push((key.sequence_id, key.attempt));
                        }
                        ok
                    }
                    // 非 SUBMIT 帧（control / DELIVER_RESP 等）原样保留。
                    None => true,
                };
                if claimed {
                    if retained != read {
                        batch[retained] =
                            std::mem::replace(&mut batch[read], Outbound::plain(Bytes::new()));
                    }
                    retained += 1;
                }
            }
            batch.truncate(retained);
        }
        for (sequence_id, attempt) in skipped {
            log::debug!(
                "跳过过期 SUBMIT attempt: seq_id={}, attempt={}",
                sequence_id,
                attempt
            );
        }
    }

    /// 批量完成已完整写出的 SUBMIT attempt：单次写锁处理整批
    /// Writing→AwaitingResponse（超时预算从写出时刻起算），或在写入期间已
    /// 收到响应（RespondedWhileWriting）时移除条目并释放窗口。
    fn complete_submit_attempts(&self, keys: &[SubmitAttemptKey], written_at: Instant) {
        if keys.is_empty() {
            return;
        }
        let mut pending = self.pending_submits.write();
        for key in keys {
            let should_remove = pending.get_mut(&key.sequence_id).is_some_and(|entry| {
                if entry.submission_id != key.submission_id {
                    return false;
                }
                match entry.state {
                    SubmitAttemptState::Writing { attempt } if attempt == key.attempt => {
                        entry.state = SubmitAttemptState::AwaitingResponse {
                            attempt: key.attempt,
                            written_at,
                        };
                        false
                    }
                    SubmitAttemptState::RespondedWhileWriting { attempt }
                        if attempt == key.attempt =>
                    {
                        true
                    }
                    _ => false,
                }
            });
            if should_remove {
                pending.remove(&key.sequence_id);
            }
        }
    }

    fn claim_heartbeat_attempt(&self, key: HeartbeatAttemptKey) -> bool {
        let mut pending = self.heartbeat_pending.write();
        let _admission = self
            .submit_admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.phase() != ConnectionPhase::Open {
            return false;
        }
        let Some(entry) = pending.get_mut(&key.sequence_id) else {
            return false;
        };
        if entry.heartbeat_id != key.heartbeat_id
            || !matches!(
                entry.state,
                HeartbeatAttemptState::Queued { attempt } if attempt == key.attempt
            )
        {
            return false;
        }
        entry.state = HeartbeatAttemptState::Writing {
            attempt: key.attempt,
        };
        true
    }

    fn complete_heartbeat_attempt(&self, key: HeartbeatAttemptKey, written_at: Instant) {
        let mut pending = self.heartbeat_pending.write();
        let Some(entry) = pending.get_mut(&key.sequence_id) else {
            return;
        };
        if entry.heartbeat_id == key.heartbeat_id
            && matches!(
                entry.state,
                HeartbeatAttemptState::Writing { attempt } if attempt == key.attempt
            )
        {
            entry.state = HeartbeatAttemptState::AwaitingResponse {
                attempt: key.attempt,
                written_at,
            };
        }
    }

    /// 创建延迟发布型事件的工单（仅 DELIVER 写门控路径使用）：工单在事件
    /// 发布前保持追踪（drain_event_tickets 据此等待）。
    fn make_event_ticket(&self) -> std::result::Result<EventTicket, ()> {
        let (event_tx, event_rx) = oneshot::channel();
        let guard = EventTicketGuard::new(self.event_tickets.clone());
        let item = EventSpoolItem::Event {
            event_rx,
            _depth_permit: EventDepthPermit::new(self.event_depth.clone()),
        };
        if self.event_spool_tx.try_send(item).is_err() {
            return Err(());
        }
        Ok(EventTicket {
            event_tx: Some(event_tx),
            _guard: Some(guard),
        })
    }

    /// DELIVER 写门控工单的同步准入。容量暂满且不允许溢出时返回 None，
    /// reader 释放锁后等待；预算耗尽后才沿用 emergency 工单和有界关闭。
    fn try_reserve_deferred_event(
        self: &Arc<Self>,
        overload: bool,
    ) -> Option<std::result::Result<EventTicket, EventReservationError>> {
        let mut start_overload_close = false;
        let reservation = {
            let mut admission = self
                .event_admission
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match *admission {
                EventAdmissionState::Terminal | EventAdmissionState::Sealed => {
                    Err(EventReservationError::Closed)
                }
                EventAdmissionState::Overflowed => Err(EventReservationError::Overflowed),
                EventAdmissionState::Open | EventAdmissionState::Draining => {
                    if self.event_depth.current.load(Ordering::SeqCst) < self.event_spool_capacity {
                        match self.make_event_ticket() {
                            Ok(ticket) => Ok(ticket),
                            Err(()) => {
                                *admission = EventAdmissionState::Overflowed;
                                self.event_depth.released.notify_one();
                                self.event_overflowed.store(true, Ordering::Release);
                                start_overload_close = true;
                                Err(EventReservationError::Overflowed)
                            }
                        }
                    } else {
                        if !overload {
                            return None;
                        }
                        *admission = EventAdmissionState::Overflowed;
                        self.event_depth.released.notify_one();
                        self.event_overflowed.store(true, Ordering::Release);
                        start_overload_close = true;
                        self.make_event_ticket()
                            .map_err(|()| EventReservationError::Overflowed)
                    }
                }
            }
        };

        if start_overload_close {
            self.start_event_overload_close();
        }
        Some(reservation)
    }

    /// 立即发布型事件（SubmitResp / SubmitTimeout / SubmitDropped）的投递：
    /// 事件本体直接进 spool（Direct 槽位），相比延迟工单少一次 oneshot 分配
    /// 与一次 channel 跳转。admission 语义与原 reserve_event + publish 一致：
    /// 溢出时进入 Overflowed 并触发有界关闭，但本期事件仍尽力投递一次。
    fn emit_event(self: &Arc<Self>, event: Event) -> bool {
        self.try_emit_event(event, true)
            .expect("允许溢出时不会返回待重试事件")
    }

    fn try_emit_event(
        self: &Arc<Self>,
        event: Event,
        overload: bool,
    ) -> std::result::Result<bool, Event> {
        let mut start_overload_close = false;
        let sent = {
            let mut admission = self
                .event_admission
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match *admission {
                EventAdmissionState::Terminal | EventAdmissionState::Sealed => false,
                EventAdmissionState::Overflowed => false,
                EventAdmissionState::Open | EventAdmissionState::Draining => {
                    // 与 Deferred 一致，在为当前事件计入深度前检查普通容量。
                    let has_capacity =
                        self.event_depth.current.load(Ordering::SeqCst) < self.event_spool_capacity;
                    if !has_capacity && !overload {
                        return Err(event);
                    }
                    let item = EventSpoolItem::Direct {
                        event,
                        _depth_permit: EventDepthPermit::new(self.event_depth.clone()),
                    };
                    if has_capacity {
                        match self.event_spool_tx.try_send(item) {
                            Ok(()) => true,
                            Err(_) => {
                                *admission = EventAdmissionState::Overflowed;
                                self.event_depth.released.notify_one();
                                self.event_overflowed.store(true, Ordering::Release);
                                start_overload_close = true;
                                false
                            }
                        }
                    } else {
                        *admission = EventAdmissionState::Overflowed;
                        self.event_depth.released.notify_one();
                        self.event_overflowed.store(true, Ordering::Release);
                        start_overload_close = true;
                        self.event_spool_tx.try_send(item).is_ok()
                    }
                }
            }
        };
        if start_overload_close {
            self.start_event_overload_close();
        }
        if !sent {
            self.events_dropped.fetch_add(1, Ordering::Relaxed);
        }
        Ok(sent)
    }

    /// 只有 reader 使用此等待器；准入检查和实际入队仍在同一个锁内完成。
    async fn admit_reader_event<T>(
        &self,
        started_at: Instant,
        mut attempt: impl FnMut(bool) -> Option<T>,
    ) -> T {
        if let Some(result) = attempt(false) {
            return result;
        }
        // 单 reader：注册后再次检查容量，避免许可释放与休眠之间丢失唤醒。
        let _ticket = {
            let _admission = self
                .event_admission
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            EventTicketGuard::new(self.event_tickets.clone())
        };
        let deadline = tokio::time::Instant::from_std(started_at) + self.reader_event_wait;
        let mut phase_rx = self.phase_tx.subscribe();
        loop {
            let notified = self.event_depth.released.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.phase() == ConnectionPhase::Closed || tokio::time::Instant::now() >= deadline {
                break;
            }
            if let Some(result) = attempt(false) {
                return result;
            }
            tokio::select! {
                biased;
                _ = wait_until_closed(&mut phase_rx) => break,
                _ = tokio::time::sleep_until(deadline) => break,
                _ = &mut notified => {}
            }
        }
        // 超时或关闭后沿用原有 emergency 入队、关闭与丢弃计数。
        attempt(true).expect("允许溢出时必须结束准入")
    }

    async fn reserve_reader_event(
        self: &Arc<Self>,
        started_at: Instant,
    ) -> std::result::Result<EventTicket, EventReservationError> {
        self.admit_reader_event(started_at, |overload| {
            if self.phase() == ConnectionPhase::Closed {
                Some(Err(EventReservationError::Closed))
            } else {
                self.try_reserve_deferred_event(overload)
            }
        })
        .await
    }

    async fn emit_reader_event(self: &Arc<Self>, event: Event) -> bool {
        let mut pending = Some(event);
        self.admit_reader_event(Instant::now(), |overload| {
            if self.phase() == ConnectionPhase::Closed {
                pending.take();
                self.events_dropped.fetch_add(1, Ordering::Relaxed);
                return Some(false);
            }
            match self.try_emit_event(pending.take().expect("待准入事件"), overload) {
                Ok(sent) => Some(sent),
                Err(event) => {
                    pending = Some(event);
                    None
                }
            }
        })
        .await
    }

    fn begin_event_drain(&self) {
        let mut admission = self
            .event_admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *admission == EventAdmissionState::Open {
            *admission = EventAdmissionState::Draining;
        }
    }

    fn seal_event_admission_if_idle(&self) -> bool {
        let mut admission = self
            .event_admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if matches!(
            *admission,
            EventAdmissionState::Sealed | EventAdmissionState::Terminal
        ) {
            return true;
        }
        if *self.event_tickets.pending_tx.borrow() != 0 {
            return false;
        }
        *admission = EventAdmissionState::Sealed;
        self.event_depth.released.notify_one();
        true
    }

    fn seal_event_admission(&self) {
        let mut admission = self
            .event_admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *admission != EventAdmissionState::Terminal {
            *admission = EventAdmissionState::Sealed;
            self.event_depth.released.notify_one();
        }
    }

    fn start_event_overload_close(self: &Arc<Self>) {
        log::error!(
            "CMPP event backlog/backpressure 已达到上限 {}，正在有界关闭 connection",
            self.event_spool_capacity
        );
        if !self.begin_closing(false) {
            return;
        }

        let inner = self.clone();
        let close_task = async move {
            drain_event_tickets(&inner, "event backlog 关闭").await;
            inner.finish(Some(Error::ChannelClosed));
        };
        if let Ok(runtime_handle) = tokio::runtime::Handle::try_current() {
            runtime_handle.spawn(close_task);
        } else {
            self.runtime_handle.spawn(close_task);
        }
    }

    fn start_event_dispatch_backpressure_close(self: &Arc<Self>) {
        self.event_overflowed.store(true, Ordering::Release);
        {
            let mut admission = self
                .event_admission
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if matches!(
                *admission,
                EventAdmissionState::Open | EventAdmissionState::Draining
            ) {
                *admission = EventAdmissionState::Overflowed;
                self.event_depth.released.notify_one();
            }
        }
        self.start_event_overload_close();
    }

    /// 关闭 event spool：admission 进入 Terminal，并向 dispatcher 发送终态
    /// item（其唯一退出信号）。
    ///
    /// spool 暂满时 try_send 会失败——Terminal 一旦丢失，dispatcher 将永远
    /// 阻塞在 recv() 上、事件通道永不关闭。因此失败时转入 detached 重试：
    /// dispatcher 必然持续排空 spool（消费者背压超时后进入 discard 模式），
    /// 重试必然收敛；dispatcher 已退出（channel 关闭）则放弃。
    fn close_event_spool(self: &Arc<Self>) {
        let mut admission = self
            .event_admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *admission == EventAdmissionState::Terminal {
            return;
        }
        *admission = EventAdmissionState::Terminal;
        self.event_depth.released.notify_one();
        drop(admission);
        let reason = self
            .terminal_reason
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        let item = EventSpoolItem::Terminal {
            reason,
            _depth_permit: EventDepthPermit::new(self.event_depth.clone()),
        };
        match self.event_spool_tx.try_send(item) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(item)) => {
                log::warn!("event spool 已满，Terminal 终态进入重试投递");
                let inner = self.clone();
                let retry = async move {
                    let mut item = item;
                    let mut backoff = Duration::from_millis(5);
                    loop {
                        tokio::time::sleep(backoff).await;
                        match inner.event_spool_tx.try_send(item) {
                            Ok(()) => return,
                            Err(mpsc::error::TrySendError::Full(returned)) => {
                                item = returned;
                                backoff = (backoff * 2).min(Duration::from_millis(100));
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => {
                                log::error!(
                                    "CMPP event dispatcher 已退出，无法发布 connection 终态"
                                );
                                return;
                            }
                        }
                    }
                };
                if let Ok(runtime_handle) = tokio::runtime::Handle::try_current() {
                    runtime_handle.spawn(retry);
                } else {
                    self.runtime_handle.spawn(retry);
                }
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                log::error!("CMPP event dispatcher 已退出，无法发布 connection 终态");
            }
        }
    }

    /// 统一完成 connection 终止；清理在 detached task 中继续，避免调用方取消留下半终态。
    fn finish(self: &Arc<Self>, reason: Option<Error>) {
        let reason = if self.peer_terminate_seen.load(Ordering::SeqCst) {
            Some(Error::Terminated)
        } else if self.event_overflowed.load(Ordering::Acquire) {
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
        let cleanup = async move {
            inner.fail_all_pending().await;
            inner.heartbeat_pending.write().clear();
            inner.pending_terminate.lock().await.take();
            inner.close_event_spool();
            inner.cleanup_complete_tx.send_replace(true);
        };
        if let Ok(runtime_handle) = tokio::runtime::Handle::try_current() {
            runtime_handle.spawn(cleanup);
        } else {
            self.runtime_handle.spawn(cleanup);
        }
    }
}

struct WorkerGuard {
    inner: Arc<Inner>,
}

impl Drop for WorkerGuard {
    fn drop(&mut self) {
        if self.inner.workers_remaining.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.inner.workers_complete_tx.send_replace(true);
        }
    }
}

struct TakeoverGuard {
    inner: Arc<Inner>,
}

impl Drop for TakeoverGuard {
    fn drop(&mut self) {
        self.inner.takeover_started.store(false, Ordering::SeqCst);
    }
}

fn spawn_worker<F>(inner: Arc<Inner>, future: F) -> JoinHandle<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let guard = WorkerGuard { inner };
    tokio::spawn(async move {
        let _guard = guard;
        future.await;
    })
}

/// Async CMPP 2.0 client connection。clone 成本低（通过 `Arc` 共享 state）。
pub struct CmppConnection {
    inner: Arc<Inner>,
    events_rx: Arc<Mutex<Option<mpsc::Receiver<Event>>>>,
    background_tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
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
        log::debug!(
            "CMPP CONNECT auth 详情: timestamp_str='{:010}', authenticator_source={}, password_hex={}",
            connect.timestamp,
            hex_bytes(&auth_source),
            hex_bytes(config.password.as_bytes())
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
        let (event_spool_tx, event_spool_rx) =
            mpsc::channel::<EventSpoolItem>(event_spool_capacity + EVENT_SPOOL_EMERGENCY_CAPACITY);
        let (events_tx, events_rx) = mpsc::channel::<Event>(INCOMING_CHANNEL_CAPACITY);
        let (phase_tx, _) = watch::channel(ConnectionPhase::Open);
        let (close_complete_tx, _) = watch::channel(false);
        let (cleanup_complete_tx, _) = watch::channel(false);
        let (workers_complete_tx, _) = watch::channel(false);
        let (event_tickets_pending_tx, _) = watch::channel(0usize);
        let event_depth = Arc::new(EventDepth {
            capacity: event_spool_capacity,
            ..Default::default()
        });
        let event_tickets = Arc::new(EventTicketTracker {
            pending_tx: event_tickets_pending_tx,
        });

        let inner = Arc::new(Inner {
            sequence_registry: Arc::new(SequenceRegistry::new(2, window_size + 2)),
            submission_id_generator: AtomicU64::new(1),
            heartbeat_id_generator: AtomicU64::new(1),
            submit_tx,
            control_tx,
            event_spool_tx,
            event_admission: StdMutex::new(EventAdmissionState::Open),
            event_depth,
            event_spool_capacity,
            reader_event_wait: Duration::from_millis(params.event_backpressure_timeout_ms)
                .min(Duration::from_secs(params.response_timeout)),
            event_tickets,
            event_overflowed: AtomicBool::new(false),
            unexpected_pdu_log_at: AtomicU64::new(u64::MAX),
            unexpected_pdu_suppressed: AtomicUsize::new(0),
            terminal_reason: StdMutex::new(None),
            pending_submits: RwLock::new(HashMap::with_capacity(window_size)),
            window_semaphore: Arc::new(Semaphore::new(window_size)),
            manual_batch_semaphore: Arc::new(Semaphore::new(
                window_size.min(MAX_MANUAL_SEQUENCE_BATCHES),
            )),
            submit_admission: StdMutex::new(()),
            heartbeat_pending: RwLock::new(HashMap::with_capacity(1)),
            submits_admitted: AtomicU64::new(0),
            submit_responses: AtomicU64::new(0),
            submit_retries: AtomicU64::new(0),
            submit_timeouts: AtomicU64::new(0),
            delivers_received: AtomicU64::new(0),
            events_dropped: AtomicU64::new(0),
            unexpected_pdus: AtomicU64::new(0),
            write_batches: AtomicU64::new(0),
            write_frames: AtomicU64::new(0),
            phase: AtomicU8::new(ConnectionPhase::Open as u8),
            phase_tx,
            external_handles: AtomicUsize::new(1),
            close_driver_started: AtomicBool::new(false),
            takeover_started: AtomicBool::new(false),
            drain_submits_on_close: AtomicBool::new(false),
            close_complete_tx,
            cleanup_complete_tx,
            workers_remaining: AtomicUsize::new(4),
            workers_complete_tx,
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

        let dispatcher_handle = tokio::spawn(event_dispatcher_task(
            event_spool_rx,
            events_tx,
            Arc::downgrade(&inner),
            Duration::from_millis(params.event_backpressure_timeout_ms),
        ));
        drop(dispatcher_handle);

        let writer = spawn_worker(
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
            inner.clone(),
            heartbeat_task(
                inner.clone(),
                Duration::from_secs(params.heartbeat_interval),
                inner.phase_tx.subscribe(),
            ),
        );
        let timeout = spawn_worker(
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
        // 模板复用：共享字段 clone 一次，逐段只覆盖 pk/UDH/content。
        let mut submit_template = options.build_submit_template();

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
        let mut sequence_lease = match sequence_lease {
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

        let mut pending = self.inner.pending_submits.write();
        let _admission = self
            .inner
            .submit_admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.inner.phase() != ConnectionPhase::Open {
            return Err(Error::Closed);
        }
        if sequence_lease.manual && !sequence_lease.retire() {
            drop(_admission);
            drop(pending);
            self.inner.finish(Some(Error::ChannelClosed));
            return Err(Error::ChannelClosed);
        }
        if let Some(lease) = &udh_reference_lease {
            lease.mark_exposed();
        }
        pending.insert(
            sequence_id,
            PendingSubmit {
                submission_id: key.submission_id,
                packet: bytes.clone(),
                state: SubmitAttemptState::Queued { attempt: 1 },
                _udh_reference_lease: udh_reference_lease,
                _sequence_lease: sequence_lease,
                _window_permit: permit,
            },
        );
        self.inner.submits_admitted.fetch_add(1, Ordering::Relaxed);
        queue_permit.send(Outbound::submit(bytes, key));
        Ok(sequence_id)
    }

    /// 优雅关闭 connection：发送 CMPP_TERMINATE，然后拆除。
    pub async fn close(&self) {
        if self
            .inner
            .close_driver_started
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            let inner = self.inner.clone();
            let background_tasks = self.background_tasks.clone();
            if self.inner.begin_closing(true) {
                self.inner.begin_event_drain();
                tokio::spawn(async move {
                    graceful_close_task(inner, background_tasks).await;
                });
            } else {
                tokio::spawn(async move {
                    reap_background_tasks(inner, background_tasks).await;
                });
            }
        }
        let mut complete_rx = self.inner.close_complete_tx.subscribe();
        let takeover_after = self
            .inner
            .response_timeout
            .saturating_mul(3)
            .saturating_add(Duration::from_secs(1));
        if tokio::time::timeout(takeover_after, wait_until_true(&mut complete_rx))
            .await
            .is_err()
        {
            log::warn!("CMPP close driver 未按时完成，正在当前 runtime 接管清理");
            loop {
                if *self.inner.close_complete_tx.borrow() {
                    break;
                }
                if self
                    .inner
                    .takeover_started
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    let inner = self.inner.clone();
                    let background_tasks = self.background_tasks.clone();
                    let takeover_guard = TakeoverGuard {
                        inner: inner.clone(),
                    };
                    tokio::spawn(async move {
                        let _guard = takeover_guard;
                        let reason = if inner.peer_terminate_seen.load(Ordering::SeqCst) {
                            Some(Error::Terminated)
                        } else {
                            None
                        };
                        drain_event_tickets(&inner, "接管关闭").await;
                        inner.finish(reason);
                        reap_background_tasks(inner, background_tasks).await;
                    });
                }
                let mut takeover_rx = self.inner.close_complete_tx.subscribe();
                let takeover_timeout = self.inner.response_timeout.saturating_mul(5);
                if tokio::time::timeout(takeover_timeout, wait_until_true(&mut takeover_rx))
                    .await
                    .is_ok()
                {
                    break;
                }
                log::error!("CMPP connection 接管清理未按时完成，正在重试接管");
            }
        }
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

async fn graceful_close_task(inner: Arc<Inner>, background_tasks: Arc<Mutex<Vec<JoinHandle<()>>>>) {
    log::info!("正在关闭 CMPP connection");
    let mut phase_rx = inner.phase_tx.subscribe();

    let (drain_marker, drain_written_rx) = Outbound::submit_drain_marker();
    let drain_result = tokio::time::timeout(inner.response_timeout, async {
        send_outbound_until_closed(&inner.submit_tx, drain_marker, &mut phase_rx)
            .await
            .map_err(|_| ())?;
        drain_written_rx.await.map_err(|_| ())
    })
    .await;
    inner.drain_submits_on_close.store(false, Ordering::SeqCst);
    if drain_result.is_err() {
        log::warn!("优雅关闭等待已接受 SUBMIT 排空超时");
    } else if matches!(drain_result, Ok(Err(()))) {
        log::debug!("优雅关闭的 SUBMIT 排空在 connection 关闭前未完成");
    }

    let Some(sequence_lease) = inner.sequence_registry.reserve_next() else {
        log::error!("无法为 CMPP_TERMINATE 分配 sequence id");
        inner.finish(Some(Error::ChannelClosed));
        reap_background_tasks(inner, background_tasks).await;
        return;
    };
    let term_seq = sequence_lease.id();
    let (response_tx, response_rx) = oneshot::channel();
    let written = Arc::new(AtomicBool::new(false));
    *inner.pending_terminate.lock().await = Some(PendingTerminate {
        sequence_id: term_seq,
        response_tx,
        written: written.clone(),
        _sequence_lease: sequence_lease,
    });
    let (outbound, written_rx) =
        Outbound::local_terminate(Pdu::Terminate.encode(term_seq), written);

    let close_result = tokio::time::timeout(inner.response_timeout, async {
        send_outbound_until_closed(&inner.control_tx, outbound, &mut phase_rx)
            .await
            .map_err(|_| ())?;
        written_rx.await.map_err(|_| ())?;
        tokio::select! {
            biased;
            _ = wait_until_closed(&mut phase_rx) => Err(()),
            result = response_rx => result.map_err(|_| ()),
        }
    })
    .await;

    if close_result.is_err() {
        log::warn!("CMPP TERMINATE handshake 超时");
    } else if matches!(close_result, Ok(Err(()))) {
        log::debug!("CMPP TERMINATE handshake 在 connection 关闭前未完成");
    }

    drain_event_tickets(&inner, "优雅关闭").await;

    let reason = if inner.peer_terminate_seen.load(Ordering::SeqCst) {
        Some(Error::Terminated)
    } else {
        None
    };
    inner.finish(reason);
    {
        let mut pending = inner.pending_terminate.lock().await;
        if pending
            .as_ref()
            .is_some_and(|pending| pending.sequence_id == term_seq)
        {
            pending.take();
        }
    }
    reap_background_tasks(inner, background_tasks).await;
}

async fn reap_background_tasks(
    inner: Arc<Inner>,
    background_tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
) {
    let mut phase_rx = inner.phase_tx.subscribe();
    if tokio::time::timeout(inner.response_timeout, wait_until_closed(&mut phase_rx))
        .await
        .is_err()
    {
        log::warn!("等待 CMPP connection 进入 Closed 超时，执行强制收口");
        let reason = if inner.peer_terminate_seen.load(Ordering::SeqCst) {
            Some(Error::Terminated)
        } else {
            None
        };
        inner.finish(reason);
    }

    {
        let handles = background_tasks.lock().await;
        for handle in handles.iter() {
            handle.abort();
        }
    }
    let mut workers_rx = inner.workers_complete_tx.subscribe();
    let workers_completed =
        tokio::time::timeout(inner.response_timeout, wait_until_true(&mut workers_rx))
            .await
            .is_ok();
    if !workers_completed {
        log::warn!("等待 CMPP background tasks 退出超时");
    }

    if workers_completed {
        let handles: Vec<JoinHandle<()>> = std::mem::take(&mut *background_tasks.lock().await);
        if tokio::time::timeout(inner.response_timeout, async {
            for handle in handles {
                let _ = handle.await;
            }
        })
        .await
        .is_err()
        {
            log::warn!("回收 CMPP background task handles 超时");
        }
    }
    let mut cleanup_rx = inner.cleanup_complete_tx.subscribe();
    if tokio::time::timeout(inner.response_timeout, wait_until_true(&mut cleanup_rx))
        .await
        .is_err()
    {
        log::warn!("等待 CMPP connection cleanup 完成超时，执行幂等兜底清理");
        let fallback_result = tokio::time::timeout(inner.response_timeout, async {
            inner.fail_all_pending().await;
            inner.heartbeat_pending.write().clear();
            inner.pending_terminate.lock().await.take();
            inner.close_event_spool();
            inner.cleanup_complete_tx.send_replace(true);
        })
        .await;
        if fallback_result.is_err() {
            log::error!("CMPP connection 兜底清理未按时完成");
        }
    }
    inner.close_complete_tx.send_replace(true);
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

async fn wait_until_zero(pending_rx: &mut watch::Receiver<usize>) {
    loop {
        if *pending_rx.borrow() == 0 {
            return;
        }
        if pending_rx.changed().await.is_err() {
            return;
        }
    }
}

async fn drain_event_tickets(inner: &Arc<Inner>, context: &str) {
    inner.begin_event_drain();
    let mut pending_rx = inner.event_tickets.pending_tx.subscribe();
    let drain_result = tokio::time::timeout(inner.response_timeout, async {
        loop {
            if inner.seal_event_admission_if_idle() {
                return;
            }
            wait_until_zero(&mut pending_rx).await;
        }
    })
    .await;
    if drain_result.is_err() {
        log::warn!("{}等待已接受 event 完成超时", context);
        inner.seal_event_admission();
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

async fn event_dispatcher_task(
    mut event_spool_rx: mpsc::Receiver<EventSpoolItem>,
    events_tx: mpsc::Sender<Event>,
    inner: Weak<Inner>,
    backpressure_timeout: Duration,
) {
    let mut discard_events = false;

    while let Some(item) = event_spool_rx.recv().await {
        match item {
            EventSpoolItem::Direct {
                event,
                _depth_permit,
            } => {
                dispatch_direct_event(
                    &events_tx,
                    &inner,
                    &mut discard_events,
                    event,
                    backpressure_timeout,
                )
                .await;
            }
            EventSpoolItem::Batch {
                events,
                _depth_permit,
            } => {
                for event in events {
                    dispatch_direct_event(
                        &events_tx,
                        &inner,
                        &mut discard_events,
                        event,
                        backpressure_timeout,
                    )
                    .await;
                }
            }
            EventSpoolItem::Event {
                event_rx,
                _depth_permit,
            } => {
                if discard_events {
                    if let Some(inner) = inner.upgrade() {
                        inner.events_dropped.fetch_add(1, Ordering::Relaxed);
                    }
                    continue;
                }
                let event = match event_rx.await {
                    Ok(event) => event,
                    Err(_) => {
                        // ticket 已创建但未 publish（有界清理放弃路径）。
                        if let Some(inner) = inner.upgrade() {
                            inner.events_dropped.fetch_add(1, Ordering::Relaxed);
                        }
                        continue;
                    }
                };
                if !discard_events {
                    if let Err(error) =
                        dispatch_event_with_budget(&events_tx, event, backpressure_timeout).await
                    {
                        if let Some(inner) = inner.upgrade() {
                            inner.events_dropped.fetch_add(1, Ordering::Relaxed);
                        }
                        discard_events = true;
                        match error {
                            EventDispatchError::Backpressure => {
                                log::warn!(
                                    "event receiver 背压超过 {:?}，正在关闭 connection 并有界排空",
                                    backpressure_timeout
                                );
                                if let Some(inner) = inner.upgrade() {
                                    inner.start_event_dispatch_backpressure_close();
                                }
                            }
                            EventDispatchError::Closed => {
                                log::debug!("event receiver 已丢弃；后续 event 将被有界排空");
                            }
                        }
                    }
                }
            }
            EventSpoolItem::Terminal {
                reason,
                _depth_permit,
            } => {
                if let Some(reason) = reason {
                    // 普通 event 始终通过 reserve_many(2) 发送，刻意保留一个
                    // slot 给终态，避免消费者暂时不读时 TERMINAL 永远排不到。
                    let _ = events_tx.try_send(Event::Disconnected(reason));
                }
                break;
            }
        }
    }
    log::debug!("event dispatcher task 已退出");
}

/// 转发一个已就绪的事件到公开 event channel（Direct / Batch 共用）：
/// discard 模式下仅计数，正常模式下受背压预算约束。
async fn dispatch_direct_event(
    events_tx: &mpsc::Sender<Event>,
    inner: &Weak<Inner>,
    discard_events: &mut bool,
    event: Event,
    backpressure_timeout: Duration,
) {
    if *discard_events {
        if let Some(inner) = inner.upgrade() {
            inner.events_dropped.fetch_add(1, Ordering::Relaxed);
        }
        return;
    }
    if let Err(error) = dispatch_event_with_budget(events_tx, event, backpressure_timeout).await {
        if let Some(inner) = inner.upgrade() {
            inner.events_dropped.fetch_add(1, Ordering::Relaxed);
        }
        *discard_events = true;
        match error {
            EventDispatchError::Backpressure => {
                log::warn!(
                    "event receiver 背压超过 {:?}，正在关闭 connection 并有界排空",
                    backpressure_timeout
                );
                if let Some(inner) = inner.upgrade() {
                    inner.start_event_dispatch_backpressure_close();
                }
            }
            EventDispatchError::Closed => {
                log::debug!("event receiver 已丢弃；后续 event 将被有界排空");
            }
        }
    }
}

enum EventDispatchError {
    Closed,
    Backpressure,
}

/// 向公开 event channel 发送普通事件，同时保留一个容量槽给 Disconnected。
///
/// `event_spool` 本身已经有界；这里再给消费者背压设置有限等待，避免 dispatcher
/// 在消费者永久不读取时占住一个 task。超时后调用方进入 discard 模式并继续排空
/// spool，终态仍可利用预留槽发送。
async fn dispatch_event_with_budget(
    events_tx: &mpsc::Sender<Event>,
    event: Event,
    backpressure_timeout: Duration,
) -> std::result::Result<(), EventDispatchError> {
    // 通道有空位时不创建 timeout，也不经过异步 reserve 的协作预算扣减。
    // 仍原子预留两个槽，保留 Disconnected 的位置；单 dispatcher 保持 FIFO。
    match events_tx.try_reserve_many(2) {
        Ok(mut permits) => {
            let permit = permits.next().ok_or(EventDispatchError::Closed)?;
            permit.send(event);
            return Ok(());
        }
        Err(mpsc::error::TrySendError::Closed(_)) => return Err(EventDispatchError::Closed),
        Err(mpsc::error::TrySendError::Full(_)) => {}
    }
    let mut permits = tokio::time::timeout(backpressure_timeout, events_tx.reserve_many(2))
        .await
        .map_err(|_| EventDispatchError::Backpressure)?
        .map_err(|_| EventDispatchError::Closed)?;
    let permit = permits.next().ok_or(EventDispatchError::Closed)?;
    permit.send(event);
    Ok(())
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
        let mut pending_marker: Option<Outbound> = None;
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

            if outbound.submit_drain_marker {
                // marker 的语义是“此前入队的 SUBMIT 都已写出”：先 flush 当前
                // 批次，再完成 marker（见 flush 后的处理）。
                pending_marker = Some(outbound);
                break;
            }

            if is_submit && outbound.submit_attempt.is_none() {
                log::error!("submit queue 中存在缺少 attempt metadata 的报文");
                inner.finish(Some(Error::ChannelClosed));
                break 'outer;
            }
            if let Some(key) = outbound.heartbeat_attempt {
                if !inner.claim_heartbeat_attempt(key) {
                    log::debug!(
                        "跳过过期 ACTIVE_TEST attempt: seq_id={}, attempt={}",
                        key.sequence_id,
                        key.attempt
                    );
                    continue;
                }
            }
            let phase_now = inner.phase();
            if outbound.open_only && phase_now != ConnectionPhase::Open {
                continue;
            }
            if outbound.cancel_after_peer_terminate
                && inner
                    .peer_terminate_response_written
                    .load(Ordering::Acquire)
            {
                log::debug!("peer TERMINATE 已完成响应，取消尚未写出的本地 TERMINATE");
                continue;
            }
            if let Some(started_at) = outbound.response_budget_started_at {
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
            if let Some(marker) = pending_marker {
                inner.drain_submits_on_close.store(false, Ordering::SeqCst);
                if let Some(written_tx) = marker.written_tx {
                    let _ = written_tx.send(());
                }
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
                    if let Some(key) = outbound.submit_attempt {
                        complete_keys.push(key);
                    }
                }
                inner.complete_submit_attempts(&complete_keys, written_at);
                for outbound in batch.drain(..) {
                    let Outbound {
                        heartbeat_attempt,
                        marks_peer_terminate_response,
                        written_flag,
                        event_after_write,
                        written_tx,
                        ..
                    } = outbound;
                    if let Some(key) = heartbeat_attempt {
                        inner.complete_heartbeat_attempt(key, written_at);
                    }
                    if marks_peer_terminate_response {
                        inner
                            .peer_terminate_response_written
                            .store(true, Ordering::Release);
                    }
                    if let Some(written_flag) = written_flag {
                        written_flag.store(true, Ordering::Release);
                    }
                    if let Some((ticket, event)) = event_after_write
                        && !ticket.publish(event)
                    {
                        log::error!("协议响应已写出，但 event dispatcher 已不可用");
                    }
                    if let Some(written_tx) = written_tx {
                        let _ = written_tx.send(());
                    }
                }
                if let Some(marker) = pending_marker {
                    inner.drain_submits_on_close.store(false, Ordering::SeqCst);
                    if let Some(written_tx) = marker.written_tx {
                        let _ = written_tx.send(());
                    }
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
                        Some(reservation) => reservation,
                        None => inner.reserve_reader_event(response_budget_started_at).await,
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
                    inner.heartbeat_pending.write().remove(&sequence_id);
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
                let event = Event::SubmitResp { sequence_id, msg_id, result };
                if let Err(event) = inner.try_emit_event(event, false) {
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
    let mut unknown: Vec<u32> = Vec::new();
    {
        let mut map = inner.pending_submits.write();
        let mut retained = 0usize;
        for read in 0..pending_resps.len() {
            let (sequence_id, msg_id, result) = pending_resps[read];
            let handled = match map.get(&sequence_id).map(|entry| entry.state) {
                Some(SubmitAttemptState::Writing { attempt }) => {
                    if let Some(entry) = map.get_mut(&sequence_id) {
                        entry.state = SubmitAttemptState::RespondedWhileWriting { attempt };
                    }
                    true
                }
                Some(SubmitAttemptState::RespondedWhileWriting { .. }) => false,
                Some(
                    SubmitAttemptState::Queued { .. } | SubmitAttemptState::AwaitingResponse { .. },
                ) => {
                    map.remove(&sequence_id);
                    true
                }
                None => false,
            };
            if handled {
                pending_resps[retained] = (sequence_id, msg_id, result);
                retained += 1;
            } else {
                unknown.push(sequence_id);
            }
        }
        pending_resps.truncate(retained);
    }
    inner
        .submit_responses
        .fetch_add(pending_resps.len() as u64, Ordering::Relaxed);
    for sequence_id in unknown {
        log::debug!("收到未知或重复 seq_id={} 的 SUBMIT_RESP", sequence_id);
    }
    for (index, &(sequence_id, msg_id, result)) in pending_resps.iter().enumerate() {
        if inner.event_overflowed.load(Ordering::Acquire) {
            log::debug!(
                "event backlog 关闭期间收到 SUBMIT_RESP seq_id={}，仅完成协议状态迁移",
                sequence_id
            );
            inner.events_dropped.fetch_add(1, Ordering::Relaxed);
        } else {
            let event = Event::SubmitResp { sequence_id, msg_id, result };
            if inner.try_emit_event(event, false).is_err() {
                return Some((UnpublishedResponses {
                    inner,
                    remaining: pending_resps.len() - index,
                }, index));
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
        let has_pending = !inner.heartbeat_pending.read().is_empty();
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
        let mut pending = inner.heartbeat_pending.write();
        let _admission = inner
            .submit_admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if inner.phase() != ConnectionPhase::Open {
            break;
        }
        if !pending.is_empty() {
            continue;
        }
        pending.insert(
            key.sequence_id,
            PendingHeartbeat {
                heartbeat_id: key.heartbeat_id,
                state: HeartbeatAttemptState::Queued { attempt: 1 },
                _sequence_lease: sequence_lease,
            },
        );
        queue_permit.send(Outbound::heartbeat(
            Pdu::ActiveTest.encode(key.sequence_id),
            key,
        ));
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
        let expired_heartbeat = {
            let pending = inner.heartbeat_pending.read();
            pending
                .iter()
                .find_map(|(&sequence_id, heartbeat)| match heartbeat.state {
                    HeartbeatAttemptState::AwaitingResponse {
                        attempt,
                        written_at,
                    } if now.duration_since(written_at) >= timeout => Some(HeartbeatAttemptKey {
                        sequence_id,
                        heartbeat_id: heartbeat.heartbeat_id,
                        attempt,
                    }),
                    _ => None,
                })
        };
        let mut exhausted = false;
        if let Some(key) = expired_heartbeat {
            if key.attempt >= retry_count {
                let mut pending = inner.heartbeat_pending.write();
                let still_expired = pending.get(&key.sequence_id).is_some_and(|heartbeat| {
                    heartbeat.heartbeat_id == key.heartbeat_id
                        && matches!(
                            heartbeat.state,
                            HeartbeatAttemptState::AwaitingResponse { attempt, .. }
                                if attempt == key.attempt
                        )
                });
                if still_expired {
                    pending.remove(&key.sequence_id);
                    exhausted = true;
                }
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
                    let mut pending = inner.heartbeat_pending.write();
                    let _admission = inner
                        .submit_admission
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    let valid = pending.get_mut(&key.sequence_id).is_some_and(|heartbeat| {
                        if inner.phase() != ConnectionPhase::Open
                            || heartbeat.heartbeat_id != key.heartbeat_id
                            || !matches!(
                                heartbeat.state,
                                HeartbeatAttemptState::AwaitingResponse { attempt, .. }
                                    if attempt == key.attempt
                            )
                        {
                            return false;
                        }
                        heartbeat.state = HeartbeatAttemptState::Queued {
                            attempt: next_key.attempt,
                        };
                        true
                    });
                    if valid {
                        queue_permit.send(Outbound::heartbeat(
                            Pdu::ActiveTest.encode(key.sequence_id),
                            next_key,
                        ));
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
        expired_submits.clear();
        {
            let map = inner.pending_submits.read();
            expired_submits.extend(map.iter().filter_map(|(&sequence_id, pending)| {
                match pending.state {
                    SubmitAttemptState::AwaitingResponse {
                        attempt,
                        written_at,
                    } if now.duration_since(written_at) >= timeout => Some((
                        written_at,
                        SubmitAttemptKey {
                            sequence_id,
                            submission_id: pending.submission_id,
                            attempt,
                        },
                    )),
                    _ => None,
                }
            }));
        }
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
                let retired = {
                    let mut map = inner.pending_submits.write();
                    let still_expired = map.get(&key.sequence_id).is_some_and(|pending| {
                        pending.submission_id == key.submission_id
                            && matches!(
                                pending.state,
                                SubmitAttemptState::AwaitingResponse { attempt, .. }
                                    if attempt == key.attempt
                            )
                    });
                    if !still_expired {
                        None
                    } else {
                        // Direct 事件在持有 pending 写锁时投递：事件发布与条目移除
                        // 原子化；投递失败（admission 关闭/溢出）则保留条目，下一轮
                        // 扫描重试或由 fail_all_pending 兜底（与原 reserve 语义一致）。
                        if !inner.emit_event(Event::SubmitTimeout {
                            sequence_id: key.sequence_id,
                            attempts: key.attempt,
                        }) {
                            None
                        } else {
                            map.remove(&key.sequence_id)
                                .map(|mut pending| pending._sequence_lease.retire())
                        }
                    }
                };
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
            let committed = {
                let mut map = inner.pending_submits.write();
                let _admission = inner
                    .submit_admission
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let Some(pending) = map.get_mut(&key.sequence_id) else {
                    continue;
                };
                if inner.phase() != ConnectionPhase::Open
                    || pending.submission_id != key.submission_id
                    || !matches!(
                        pending.state,
                        SubmitAttemptState::AwaitingResponse { attempt, .. }
                            if attempt == key.attempt
                    )
                {
                    false
                } else {
                    let packet = pending.packet.clone();
                    pending.state = SubmitAttemptState::Queued {
                        attempt: next_key.attempt,
                    };
                    queue_permit.send(Outbound::submit(packet, next_key));
                    true
                }
            };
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
mod performance_config_tests {
    use super::*;

    #[tokio::test]
    async fn late_response_cancels_queued_attempt_before_writer_claim() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (seen_tx, seen_rx) = oneshot::channel();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let (read, mut write) = stream.into_split();
                let mut frames = FramedRead::new(read, CmppFrameCodec);
                let login = frames.next().await.unwrap().unwrap();
                let Pdu::Connect(connect) = login.pdu else { panic!("期望 CONNECT") };
                let response = Pdu::ConnectResp(crate::pdu::ConnectResp {
                    status: 0,
                    authenticator_ismg: compute_authenticator_ismg(0, &connect.authenticator_source, "secret"),
                    version: crate::CMPP_VERSION_20,
                });
                write.write_all(&response.encode(login.sequence_id)).await.unwrap();
                let mut seen_tx = Some(seen_tx);
                while let Some(frame) = frames.next().await {
                    let frame = frame.unwrap();
                    match frame.pdu {
                        Pdu::Submit(_) => { seen_tx.take().expect("不应实际写出重传帧").send(()).unwrap(); }
                        Pdu::ActiveTest => { write.write_all(&Pdu::ActiveTestResp.encode(frame.sequence_id)).await.unwrap(); }
                        Pdu::Terminate => {
                            write.write_all(&Pdu::TerminateResp.encode(frame.sequence_id)).await.unwrap();
                            break;
                        }
                        other => panic!("意外 PDU: {:?}", other),
                    }
                }
            });
            let conn = CmppConnection::connect(CmppConfig {
                host: "127.0.0.1".into(), port: address.port() as i32,
                account: "901234".into(), password: "secret".into(),
                version: crate::CMPP_VERSION_20,
                protocol_params: crate::config::CmppProtocolParams::default(),
            }).await.unwrap();
            let mut events = conn.take_events().await.unwrap();
            let opts = SubmitOptions::new("LATE", "901234", "10690112", "13800138112");
            let seq = conn.submit(&opts, "queued", None).await.unwrap()[0];
            seen_rx.await.unwrap();
            // 状态级故障注入：模拟 timeout 已排入 attempt 2，而 writer 尚未领取。
            // 以下步骤不 await，确定性覆盖迟到响应先于批量领取的顺序。
            let (key, packet) = {
                let mut pending = conn.inner.pending_submits.write();
                let entry = pending.get_mut(&seq).unwrap();
                assert!(matches!(entry.state, SubmitAttemptState::AwaitingResponse { attempt: 1, .. }));
                entry.state = SubmitAttemptState::Queued { attempt: 2 };
                (SubmitAttemptKey { sequence_id: seq, submission_id: entry.submission_id, attempt: 2 }, entry.packet.clone())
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
        }).await.expect("排队重传取消测试超时");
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
}

#[cfg(test)]
mod burst_tests;
