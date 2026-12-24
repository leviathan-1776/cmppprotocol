//! 连接与事件队列的适配：reader 等待、背压关闭和终态排空。
use super::event_spool::{EmitOutcome, EventReservationError, EventTicket, ReserveOutcome};
use super::{ConnectionPhase, Error, Event, Inner, wait_until_closed};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};

impl Inner {
    pub(super) fn try_reserve_deferred_event(self: &Arc<Self>, overload: bool) -> ReserveOutcome {
        let admission = self.events.reserve_deferred(overload);
        if admission.overflowed {
            self.start_event_overload_close();
        }
        admission.result
    }

    /// 热路径直接入队；队列组件完成状态迁移后，连接再处理关闭与丢弃计数。
    pub(super) fn emit_event(self: &Arc<Self>, event: Event) -> bool {
        matches!(self.try_emit_event(event, true), EmitOutcome::Queued)
    }

    pub(super) fn try_emit_event(self: &Arc<Self>, event: Event, overload: bool) -> EmitOutcome {
        let sent = {
            let admission = self.events.try_emit(event, overload);
            if admission.overflowed {
                self.start_event_overload_close();
            }
            match admission.result {
                EmitOutcome::Queued => true,
                EmitOutcome::Dropped => false,
                wait @ EmitOutcome::Wait(_) => return wait,
            }
        };
        if !sent {
            self.events.record_dropped(1);
        }
        if sent {
            EmitOutcome::Queued
        } else {
            EmitOutcome::Dropped
        }
    }

    pub(super) fn begin_event_drain(&self) {
        self.events.begin_drain();
    }

    pub(super) fn start_event_dispatch_backpressure_close(self: &Arc<Self>) {
        self.events.mark_overflowed();
        self.start_event_overload_close();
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
        let _ticket = self.events.track_reader();
        let deadline = tokio::time::Instant::from_std(started_at) + self.reader_event_wait;
        let mut phase_rx = self.phase_tx.subscribe();
        loop {
            let notified = self.events.released().notified();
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

    pub(super) async fn reserve_reader_event(
        self: &Arc<Self>,
        started_at: Instant,
    ) -> std::result::Result<EventTicket, EventReservationError> {
        self.admit_reader_event(started_at, |overload| {
            if self.phase() == ConnectionPhase::Closed {
                Some(Err(EventReservationError::Closed))
            } else {
                match self.try_reserve_deferred_event(overload) {
                    ReserveOutcome::Accepted(ticket) => Some(Ok(ticket)),
                    ReserveOutcome::Wait => None,
                    ReserveOutcome::Rejected(error) => Some(Err(error)),
                }
            }
        })
        .await
    }

    pub(super) async fn emit_reader_event(self: &Arc<Self>, event: Event) -> bool {
        let mut pending = Some(event);
        self.admit_reader_event(Instant::now(), |overload| {
            if self.phase() == ConnectionPhase::Closed {
                pending.take();
                self.events.record_dropped(1);
                return Some(false);
            }
            match self.try_emit_event(pending.take().expect("待准入事件"), overload) {
                EmitOutcome::Queued => Some(true),
                EmitOutcome::Dropped => Some(false),
                EmitOutcome::Wait(event) => {
                    pending = Some(event);
                    None
                }
            }
        })
        .await
    }

    fn start_event_overload_close(self: &Arc<Self>) {
        log::error!(
            "CMPP event backlog/backpressure 已达到上限 {}，正在有界关闭 connection",
            self.events.capacity()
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

    /// 关闭 event spool：admission 进入 Terminal，并向 dispatcher 发送终态
    /// item（其唯一退出信号）。
    ///
    /// spool 暂满时 try_send 会失败——Terminal 一旦丢失，dispatcher 将永远
    /// 阻塞在 recv() 上、事件通道永不关闭。因此失败时转入 detached 重试：
    /// dispatcher 必然持续排空 spool（消费者背压超时后进入 discard 模式），
    /// 重试必然收敛；dispatcher 已退出（channel 关闭）则放弃。
    pub(super) fn close_event_spool(self: &Arc<Self>) {
        if !self.events.begin_terminal() {
            return;
        }
        let reason = self
            .terminal_reason
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        let item = self.events.terminal(reason);
        match self.events.try_send(item) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(item)) => {
                log::warn!("event spool 已满，Terminal 终态进入重试投递");
                let inner = self.clone();
                let retry = async move {
                    let mut item = item;
                    let mut backoff = Duration::from_millis(5);
                    loop {
                        tokio::time::sleep(backoff).await;
                        match inner.events.try_send(item) {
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

pub(super) async fn drain_event_tickets(inner: &Arc<Inner>, context: &str) {
    inner.begin_event_drain();
    let mut pending_rx = inner.events.subscribe_pending();
    let drain_result = tokio::time::timeout(inner.response_timeout, async {
        loop {
            if inner.events.seal_if_idle() {
                return;
            }
            wait_until_zero(&mut pending_rx).await;
        }
    })
    .await;
    if drain_result.is_err() {
        log::warn!("{}等待已接受 event 完成超时", context);
        inner.events.seal();
    }
}
