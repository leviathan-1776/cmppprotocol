//! 关闭编排、worker 回收及可恢复的完成状态。
use super::event_spool::{EventCounters, EventSpool};
use super::worker::WorkerTask;
use super::{
    CmppConnection, Error, Event, Inner, Outbound, Pdu, PendingTerminate, drain_event_tickets,
    send_outbound_until_closed, wait_until_closed, wait_until_true,
};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, mpsc, oneshot, watch};

pub(super) const SUBMIT_DROPPED_BATCH_SIZE: usize = 128;
const TEARDOWN_EVENT_RETRY_BUDGET: Duration = Duration::from_secs(5);

/// 清理进度归连接所有；取消一个执行者不会丢失已经从 pending 取出的终态。
#[derive(Default)]
struct CleanupProgress {
    terminals: Option<PendingTerminals>,
}

struct PendingTerminals {
    sequences: VecDeque<u32>,
    counters: Arc<EventCounters>,
    deadline: Instant,
}

impl PendingTerminals {
    fn new(sequences: Vec<u32>, counters: Arc<EventCounters>) -> Self {
        Self {
            sequences: sequences.into(),
            counters,
            deadline: Instant::now() + TEARDOWN_EVENT_RETRY_BUDGET,
        }
    }

    async fn publish(&mut self, events: &EventSpool) {
        let mut backoff = Duration::from_millis(1);
        while !self.sequences.is_empty() {
            if Instant::now() >= self.deadline {
                log::warn!(
                    "spool 重试预算耗尽，{} 个 SubmitDropped 计入丢弃",
                    self.sequences.len()
                );
                self.discard_remaining();
                return;
            }
            let count = self.sequences.len().min(SUBMIT_DROPPED_BATCH_SIZE);
            let mut item = events.batch(
                self.sequences
                    .iter()
                    .take(count)
                    .map(|&sequence_id| Event::SubmitDropped { sequence_id })
                    .collect(),
            );
            loop {
                if Instant::now() >= self.deadline {
                    self.discard_remaining();
                    return;
                }
                match events.try_send(item) {
                    Ok(()) => {
                        // 入队与更新进度之间没有 await；接管不会重复投递这一批。
                        self.sequences.drain(..count);
                        break;
                    }
                    Err(mpsc::error::TrySendError::Full(returned)) => {
                        item = returned;
                        let remaining = self.deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            self.discard_remaining();
                            return;
                        }
                        tokio::time::sleep(backoff.min(remaining)).await;
                        backoff = (backoff * 2).min(Duration::from_millis(20));
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        log::warn!(
                            "event dispatcher 已退出，{} 个 SubmitDropped 计入丢弃",
                            self.sequences.len()
                        );
                        self.discard_remaining();
                        return;
                    }
                }
            }
        }
    }

    fn discard_remaining(&mut self) {
        self.counters.record_dropped(self.sequences.len() as u64);
        self.sequences.clear();
    }
}

impl Drop for PendingTerminals {
    fn drop(&mut self) {
        // runtime 消失且连接最终释放时，未发布终态仍须计入共享计数器。
        self.discard_remaining();
    }
}

/// 等待本地连接关闭时无法确认完成的原因。
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CloseError {
    /// 本次调用的总等待预算耗尽；已启动的关闭任务仍在后台继续。
    #[error("等待连接关闭超时，后台清理可能仍在进行")]
    Timeout,
    /// 本轮回收未能在清理预算内确认完成；后台清理和后续回收仍可推进最终状态。
    #[error("连接关闭流程结束，但未确认所有资源清理完成")]
    CleanupIncomplete,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CloseState {
    Pending,
    Complete,
    Incomplete,
}

/// 关闭任务的单一状态发布者。等待失败不是资源终态；晚到的清理仍可推进 Complete。
pub(super) struct CloseCoordinator {
    driver_started: AtomicBool,
    takeover_started: AtomicBool,
    reaped: AtomicBool,
    state_tx: watch::Sender<CloseState>,
    cleanup_tx: watch::Sender<bool>,
    workers_tx: watch::Sender<usize>,
    cleanup: Mutex<CleanupProgress>,
}

impl CloseCoordinator {
    pub(super) fn new(workers: usize) -> Self {
        Self {
            driver_started: AtomicBool::new(false),
            takeover_started: AtomicBool::new(false),
            reaped: AtomicBool::new(false),
            state_tx: watch::channel(CloseState::Pending).0,
            cleanup_tx: watch::channel(false).0,
            workers_tx: watch::channel(workers).0,
            cleanup: Mutex::new(CleanupProgress::default()),
        }
    }

    fn start_driver(&self) -> bool {
        self.driver_started
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }

    fn start_takeover(&self) -> bool {
        if *self.state_tx.borrow() == CloseState::Complete
            || self
                .takeover_started
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
        {
            return false;
        }
        self.state_tx.send_if_modified(|state| {
            if *state != CloseState::Incomplete {
                return false;
            }
            *state = CloseState::Pending;
            true
        });
        true
    }

    fn takeover_finished(&self) {
        self.takeover_started.store(false, Ordering::SeqCst);
    }

    fn subscribe(&self) -> watch::Receiver<CloseState> {
        self.state_tx.subscribe()
    }

    pub(super) fn subscribe_workers(&self) -> watch::Receiver<usize> {
        self.workers_tx.subscribe()
    }

    pub(super) fn subscribe_cleanup(&self) -> watch::Receiver<bool> {
        self.cleanup_tx.subscribe()
    }

    pub(super) fn cleanup_completed(&self) -> bool {
        *self.cleanup_tx.borrow()
    }

    pub(super) fn worker_started(&self) {
        self.workers_tx.send_modify(|remaining| *remaining += 1);
    }

    pub(super) fn worker_finished(&self) {
        self.workers_tx.send_modify(|remaining| *remaining -= 1);
    }

    fn mark_reaped(&self) {
        self.reaped.store(true, Ordering::SeqCst);
        self.publish_completion();
    }

    fn mark_cleanup_complete(&self) {
        self.cleanup_tx.send_replace(true);
        self.publish_completion();
    }

    fn publish_completion(&self) {
        if self.reaped.load(Ordering::SeqCst) && self.cleanup_completed() {
            self.state_tx.send_replace(CloseState::Complete);
        }
    }

    fn mark_incomplete(&self) {
        self.state_tx.send_if_modified(|current| {
            if *current == CloseState::Complete {
                return false;
            }
            *current = CloseState::Incomplete;
            true
        });
        // 覆盖与最后一次清理完成并发的交错，Complete 始终具有最终优先级。
        self.publish_completion();
    }
}

impl Inner {
    pub(super) async fn cleanup(self: &Arc<Self>) {
        // 原清理、关闭 driver 和接管者共用同一把异步锁及投递进度。
        let mut progress = self.close.cleanup.lock().await;
        if self.close.cleanup_completed() {
            return;
        }
        let terminals = progress.terminals.get_or_insert_with(|| {
            PendingTerminals::new(self.pending_submits.drain(), self.events.counters())
        });
        terminals.publish(&self.events).await;
        self.heartbeat_pending.clear();
        self.pending_terminate.lock().await.take();
        self.close_event_spool();
        self.close.mark_cleanup_complete();
    }
}

struct TakeoverGuard {
    inner: Arc<Inner>,
}

impl Drop for TakeoverGuard {
    fn drop(&mut self) {
        self.inner.close.takeover_finished();
    }
}

impl CmppConnection {
    /// 请求优雅关闭，并等待最多 `8 * response_timeout + 1s`。
    ///
    /// 保留原有 `()` 返回类型；未确认清理完成时记录错误。
    /// 需要明确处理关闭结果时，请使用 [`Self::close_with_timeout`]。
    pub async fn close(&self) {
        let budget = self
            .inner
            .response_timeout
            .saturating_mul(8)
            .saturating_add(Duration::from_secs(1));
        if let Err(error) = self.close_with_timeout(budget).await {
            log::error!("CMPP close 未确认完成: {error}");
        }
    }

    /// 请求关闭，并在给定的总等待预算内确认本地资源清理结果。
    ///
    /// `Ok(())` 表示连接已关闭、四个 I/O/定时 worker 已回收、pending 清理已完成。
    /// 事件 dispatcher 可能仍在排空；返回成功不保证网关已确认 TERMINATE，
    /// 也不保证已入队短信的送达结果，调用方仍须处理事件流。
    ///
    /// 并发调用共享同一关闭流程。取消等待或返回 [`CloseError::Timeout`] 不会
    /// 取消后台关闭；超时后会尝试接管清理，后续调用可继续等待其结果。
    /// 零预算也会发起关闭，但不会等待后台任务。
    /// 清理晚于内部预算完成时，共享结果仍会更新；上次回收未完成的后续调用会尝试接管。
    ///
    /// # Errors
    ///
    /// 总等待预算耗尽返回 [`CloseError::Timeout`]；关闭任务的清理预算耗尽，
    /// 无法确认资源全部回收时返回 [`CloseError::CleanupIncomplete`]。
    pub async fn close_with_timeout(
        &self,
        budget: Duration,
    ) -> std::result::Result<(), CloseError> {
        self.start_close_driver();
        let needs_recovery = *self.inner.close.state_tx.borrow() == CloseState::Incomplete;
        if needs_recovery {
            self.start_close_takeover();
        }
        let mut state_rx = self.inner.close.subscribe();
        let takeover_after = self
            .inner
            .response_timeout
            .saturating_mul(3)
            .saturating_add(Duration::from_secs(1));
        let wait = async {
            match tokio::time::timeout(takeover_after, wait_for_close(&mut state_rx)).await {
                Ok(result) => result,
                Err(_) => {
                    self.start_close_takeover();
                    wait_for_close(&mut state_rx).await
                }
            }
        };
        match tokio::time::timeout(budget, wait).await {
            Ok(result) => result,
            Err(_) => {
                self.start_close_takeover();
                Err(CloseError::Timeout)
            }
        }
    }

    fn start_close_driver(&self) {
        if self.inner.close.start_driver() {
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
    }

    fn start_close_takeover(&self) {
        if !self.inner.close.start_takeover() {
            return;
        }
        log::warn!("CMPP close 未按时完成，正在当前 runtime 接管清理");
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
}

async fn graceful_close_task(inner: Arc<Inner>, background_tasks: Arc<Mutex<Vec<WorkerTask>>>) {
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

async fn reap_background_tasks(inner: Arc<Inner>, background_tasks: Arc<Mutex<Vec<WorkerTask>>>) {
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
    let mut workers_rx = inner.close.subscribe_workers();
    let workers_completed =
        tokio::time::timeout(inner.response_timeout, wait_for_workers(&mut workers_rx))
            .await
            .is_ok();
    let mut fully_reaped = workers_completed;
    if !workers_completed {
        log::warn!("等待 CMPP background tasks 退出超时");
    }

    if workers_completed
        && tokio::time::timeout(inner.response_timeout, async {
            let mut handles = background_tasks.lock().await;
            while let Some(handle) = handles.last_mut() {
                handle.join().await;
                handles.pop();
            }
        })
        .await
        .is_err()
    {
        log::warn!("回收 CMPP background task handles 超时");
        fully_reaped = false;
    }
    if fully_reaped {
        inner.close.mark_reaped();
    }
    let mut cleanup_rx = inner.close.subscribe_cleanup();
    if tokio::time::timeout(inner.response_timeout, wait_until_true(&mut cleanup_rx))
        .await
        .is_err()
    {
        log::warn!("等待 CMPP connection cleanup 完成超时，执行幂等兜底清理");
        let fallback_result = tokio::time::timeout(inner.response_timeout, async {
            inner.cleanup().await;
        })
        .await;
        if fallback_result.is_err() {
            log::error!("CMPP connection 兜底清理未按时完成");
            fully_reaped = false;
        }
    }
    if !fully_reaped || !inner.close.cleanup_completed() {
        inner.close.mark_incomplete();
    }
}

async fn wait_for_close(
    state_rx: &mut watch::Receiver<CloseState>,
) -> std::result::Result<(), CloseError> {
    loop {
        match *state_rx.borrow_and_update() {
            CloseState::Complete => return Ok(()),
            CloseState::Incomplete => return Err(CloseError::CleanupIncomplete),
            CloseState::Pending => {}
        }
        if state_rx.changed().await.is_err() {
            return Err(CloseError::CleanupIncomplete);
        }
    }
}

async fn wait_for_workers(workers: &mut watch::Receiver<usize>) {
    while *workers.borrow_and_update() != 0 {
        if workers.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
#[path = "close_state_tests.rs"]
mod tests;
