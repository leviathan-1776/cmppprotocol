//! 事件准入、深度追踪、背压投递与关闭排空。

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use tokio::sync::{Notify, mpsc, oneshot, watch};

use super::Event;
use crate::error::Error;

pub(super) enum EventSpoolItem {
    /// 立即发布的事件：事件本体直接进 spool，dispatcher 收到即转发，无
    /// oneshot 中转（SubmitResp / SubmitTimeout / SubmitDropped 等热路径事件）。
    Direct {
        event: Event,
        _depth_permit: EventDepthPermit,
    },
    /// 拆连终态事件批量：一个 spool 槽携带多个 SubmitDropped，避免大窗口
    /// 拆连的事件洪峰挤占普通 spool 容量（emergency 工单槽与 Terminal 槽另行预留）。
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
pub(super) struct EventDepth {
    pub(super) capacity: usize,
    pub(super) released: Notify,
    pub(super) current: AtomicUsize,
    pub(super) peak: AtomicUsize,
}

pub(super) struct EventDepthPermit {
    depth: Arc<EventDepth>,
    count: usize,
}

impl EventDepthPermit {
    pub(super) fn new(depth: Arc<EventDepth>) -> Self {
        Self::new_n(depth, 1)
    }

    pub(super) fn new_n(depth: Arc<EventDepth>, count: usize) -> Self {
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

struct EventTicketTracker {
    pending_tx: watch::Sender<usize>,
}

pub(super) struct EventTicketGuard {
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

pub(super) struct EventTicket {
    event_tx: Option<oneshot::Sender<Event>>,
    _guard: Option<EventTicketGuard>,
}

impl EventTicket {
    pub(super) fn publish(mut self, event: Event) -> bool {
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
pub(super) enum EventReservationError {
    Overflowed,
    Closed,
}

/// 拥有事件队列及其准入状态；状态变化在同一把锁下完成。
/// 连接只负责根据溢出结果发起关闭，不直接操作这些字段。
pub(super) struct EventSpool {
    sender: mpsc::Sender<EventSpoolItem>,
    admission: StdMutex<EventAdmissionState>,
    depth: Arc<EventDepth>,
    capacity: usize,
    tickets: Arc<EventTicketTracker>,
    counters: Arc<EventCounters>,
}

pub(super) enum EmitOutcome {
    Queued,
    Dropped,
    Wait(Event),
}

pub(super) enum ReserveOutcome {
    Accepted(EventTicket),
    Wait,
    Rejected(EventReservationError),
}

#[derive(Default)]
pub(super) struct EventCounters {
    overflowed: AtomicBool,
    dropped: AtomicU64,
}

impl EventCounters {
    pub(super) fn record_dropped(&self, count: u64) {
        self.dropped.fetch_add(count, Ordering::Relaxed);
    }
}

pub(super) struct Admission<T> {
    pub(super) result: T,
    pub(super) overflowed: bool,
}

impl EventSpool {
    pub(super) fn new(capacity: usize) -> (Self, mpsc::Receiver<EventSpoolItem>) {
        // 普通容量之外预留 emergency 工单和 Terminal 槽位。
        let (sender, receiver) = mpsc::channel(capacity + 2);
        let (pending_tx, _) = watch::channel(0);
        (
            Self {
                sender,
                admission: StdMutex::new(EventAdmissionState::Open),
                depth: Arc::new(EventDepth {
                    capacity,
                    ..Default::default()
                }),
                capacity,
                tickets: Arc::new(EventTicketTracker { pending_tx }),
                counters: Arc::new(EventCounters::default()),
            },
            receiver,
        )
    }

    pub(super) fn capacity(&self) -> usize {
        self.capacity
    }

    pub(super) fn released(&self) -> &Notify {
        &self.depth.released
    }

    pub(super) fn subscribe_pending(&self) -> watch::Receiver<usize> {
        self.tickets.pending_tx.subscribe()
    }

    pub(super) fn terminal(&self, reason: Option<Error>) -> EventSpoolItem {
        EventSpoolItem::Terminal {
            reason,
            _depth_permit: EventDepthPermit::new(self.depth.clone()),
        }
    }

    pub(super) fn counters(&self) -> Arc<EventCounters> {
        self.counters.clone()
    }

    pub(super) fn overflowed(&self) -> bool {
        self.counters.overflowed.load(Ordering::Acquire)
    }

    pub(super) fn depth_peak(&self) -> usize {
        self.depth.peak.load(Ordering::Relaxed)
    }

    pub(super) fn dropped(&self) -> u64 {
        self.counters.dropped.load(Ordering::Relaxed)
    }

    pub(super) fn record_dropped(&self, count: u64) {
        self.counters.record_dropped(count);
    }

    pub(super) fn batch(&self, events: Vec<Event>) -> EventSpoolItem {
        let count = events.len();
        EventSpoolItem::Batch {
            events,
            _depth_permit: EventDepthPermit::new_n(self.depth.clone(), count),
        }
    }

    // 沿用 Tokio try_send 的所有权契约：暂满时原样返还批次供重试，避免额外堆分配。
    #[allow(clippy::result_large_err)]
    pub(super) fn try_send(
        &self,
        item: EventSpoolItem,
    ) -> Result<(), mpsc::error::TrySendError<EventSpoolItem>> {
        self.sender.try_send(item)
    }

    pub(super) fn track_reader(&self) -> EventTicketGuard {
        let _admission = self
            .admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        EventTicketGuard::new(self.tickets.clone())
    }

    pub(super) fn begin_terminal(&self) -> bool {
        let mut admission = self
            .admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *admission == EventAdmissionState::Terminal {
            return false;
        }
        *admission = EventAdmissionState::Terminal;
        self.depth.released.notify_one();
        true
    }

    /// 创建延迟发布型事件的工单（仅 DELIVER 写门控路径使用）：工单在事件
    /// 发布前保持追踪（drain_event_tickets 据此等待）。
    fn make_event_ticket(&self) -> std::result::Result<EventTicket, ()> {
        let (event_tx, event_rx) = oneshot::channel();
        let guard = EventTicketGuard::new(self.tickets.clone());
        let item = EventSpoolItem::Event {
            event_rx,
            _depth_permit: EventDepthPermit::new(self.depth.clone()),
        };
        if self.sender.try_send(item).is_err() {
            return Err(());
        }
        Ok(EventTicket {
            event_tx: Some(event_tx),
            _guard: Some(guard),
        })
    }

    /// DELIVER 写门控工单的同步准入。容量暂满且不允许溢出时返回 None，
    /// reader 释放锁后等待；预算耗尽后才沿用 emergency 工单和有界关闭。
    pub(super) fn reserve_deferred(&self, overload: bool) -> Admission<ReserveOutcome> {
        let mut start_overload_close = false;
        let reservation = {
            let mut admission = self
                .admission
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match *admission {
                EventAdmissionState::Terminal | EventAdmissionState::Sealed => {
                    Err(EventReservationError::Closed)
                }
                EventAdmissionState::Overflowed => Err(EventReservationError::Overflowed),
                EventAdmissionState::Open | EventAdmissionState::Draining => {
                    if self.depth.current.load(Ordering::SeqCst) < self.capacity {
                        match self.make_event_ticket() {
                            Ok(ticket) => Ok(ticket),
                            Err(()) => {
                                *admission = EventAdmissionState::Overflowed;
                                self.depth.released.notify_one();
                                self.counters.overflowed.store(true, Ordering::Release);
                                start_overload_close = true;
                                Err(EventReservationError::Overflowed)
                            }
                        }
                    } else {
                        if !overload {
                            return Admission {
                                result: ReserveOutcome::Wait,
                                overflowed: false,
                            };
                        }
                        *admission = EventAdmissionState::Overflowed;
                        self.depth.released.notify_one();
                        self.counters.overflowed.store(true, Ordering::Release);
                        start_overload_close = true;
                        self.make_event_ticket()
                            .map_err(|()| EventReservationError::Overflowed)
                    }
                }
            }
        };

        Admission {
            result: match reservation {
                Ok(ticket) => ReserveOutcome::Accepted(ticket),
                Err(error) => ReserveOutcome::Rejected(error),
            },
            overflowed: start_overload_close,
        }
    }

    pub(super) fn try_emit(&self, event: Event, overload: bool) -> Admission<EmitOutcome> {
        let mut start_overload_close = false;
        let delivered = {
            let mut admission = self
                .admission
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match *admission {
                EventAdmissionState::Terminal | EventAdmissionState::Sealed => false,
                EventAdmissionState::Overflowed => false,
                EventAdmissionState::Open | EventAdmissionState::Draining => {
                    // 与 Deferred 一致，在为当前事件计入深度前检查普通容量。
                    let has_capacity = self.depth.current.load(Ordering::SeqCst) < self.capacity;
                    if !has_capacity && !overload {
                        return Admission {
                            result: EmitOutcome::Wait(event),
                            overflowed: false,
                        };
                    }
                    let item = EventSpoolItem::Direct {
                        event,
                        _depth_permit: EventDepthPermit::new(self.depth.clone()),
                    };
                    if has_capacity {
                        match self.sender.try_send(item) {
                            Ok(()) => true,
                            Err(_) => {
                                *admission = EventAdmissionState::Overflowed;
                                self.depth.released.notify_one();
                                self.counters.overflowed.store(true, Ordering::Release);
                                start_overload_close = true;
                                false
                            }
                        }
                    } else {
                        *admission = EventAdmissionState::Overflowed;
                        self.depth.released.notify_one();
                        self.counters.overflowed.store(true, Ordering::Release);
                        start_overload_close = true;
                        self.sender.try_send(item).is_ok()
                    }
                }
            }
        };
        Admission {
            result: if delivered {
                EmitOutcome::Queued
            } else {
                EmitOutcome::Dropped
            },
            overflowed: start_overload_close,
        }
    }

    pub(super) fn begin_drain(&self) {
        let mut admission = self
            .admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *admission == EventAdmissionState::Open {
            *admission = EventAdmissionState::Draining;
        }
    }

    pub(super) fn seal_if_idle(&self) -> bool {
        let mut admission = self
            .admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if matches!(
            *admission,
            EventAdmissionState::Sealed | EventAdmissionState::Terminal
        ) {
            return true;
        }
        if *self.tickets.pending_tx.borrow() != 0 {
            return false;
        }
        *admission = EventAdmissionState::Sealed;
        self.depth.released.notify_one();
        true
    }

    pub(super) fn seal(&self) {
        let mut admission = self
            .admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *admission != EventAdmissionState::Terminal {
            *admission = EventAdmissionState::Sealed;
            self.depth.released.notify_one();
        }
    }

    pub(super) fn mark_overflowed(&self) {
        self.counters.overflowed.store(true, Ordering::Release);
        {
            let mut admission = self
                .admission
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if matches!(
                *admission,
                EventAdmissionState::Open | EventAdmissionState::Draining
            ) {
                *admission = EventAdmissionState::Overflowed;
                self.depth.released.notify_one();
            }
        }
    }
}

pub(super) async fn event_dispatcher_task(
    mut event_spool_rx: mpsc::Receiver<EventSpoolItem>,
    events_tx: mpsc::Sender<Event>,
    counters: Arc<EventCounters>,
    backpressure_timeout: Duration,
    mut on_backpressure: impl FnMut(),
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
                    &counters,
                    &mut discard_events,
                    event,
                    backpressure_timeout,
                    &mut on_backpressure,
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
                        &counters,
                        &mut discard_events,
                        event,
                        backpressure_timeout,
                        &mut on_backpressure,
                    )
                    .await;
                }
            }
            EventSpoolItem::Event {
                event_rx,
                _depth_permit,
            } => {
                if discard_events {
                    counters.record_dropped(1);
                    continue;
                }
                let event = match event_rx.await {
                    Ok(event) => event,
                    Err(_) => {
                        counters.record_dropped(1);
                        continue;
                    }
                };
                dispatch_direct_event(
                    &events_tx,
                    &counters,
                    &mut discard_events,
                    event,
                    backpressure_timeout,
                    &mut on_backpressure,
                )
                .await;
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
    counters: &EventCounters,
    discard_events: &mut bool,
    event: Event,
    backpressure_timeout: Duration,
    on_backpressure: &mut impl FnMut(),
) {
    if *discard_events {
        counters.record_dropped(1);
        return;
    }
    if let Err(error) = dispatch_event_with_budget(events_tx, event, backpressure_timeout).await {
        counters.record_dropped(1);
        *discard_events = true;
        match error {
            EventDispatchError::Backpressure => {
                log::warn!(
                    "event receiver 背压超过 {:?}，正在关闭 connection 并有界排空",
                    backpressure_timeout
                );
                on_backpressure();
            }
            EventDispatchError::Closed => {
                log::debug!("event receiver 已丢弃；后续 event 将被有界排空");
            }
        }
    }
}

pub(super) enum EventDispatchError {
    Closed,
    Backpressure,
}

/// 向公开 event channel 发送普通事件，同时保留一个容量槽给 Disconnected。
///
/// `event_spool` 本身已经有界；这里再给消费者背压设置有限等待，避免 dispatcher
/// 在消费者永久不读取时占住一个 task。超时后调用方进入 discard 模式并继续排空
/// spool，终态仍可利用预留槽发送。
pub(super) async fn dispatch_event_with_budget(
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

#[cfg(test)]
#[path = "event_spool_tests.rs"]
mod tests;
