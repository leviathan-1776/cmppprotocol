//! 具名后台任务的退出监督；协议任务只负责正常 I/O 与状态处理。
use std::future::Future;
use std::sync::Arc;

use tokio::task::JoinHandle;

use super::{ConnectionPhase, Error, Inner};

pub(super) struct WorkerTask {
    name: &'static str,
    handle: JoinHandle<()>,
}

impl WorkerTask {
    pub(super) fn abort(&self) {
        self.handle.abort();
    }

    /// 按引用等待，关闭等待被取消时保留 handle 供后续接管。
    pub(super) async fn join(&mut self) {
        match (&mut self.handle).await {
            Ok(()) => log::debug!("CMPP {} task 已正常回收", self.name),
            Err(error) if error.is_cancelled() => {
                log::debug!("CMPP {} task 已取消并回收", self.name);
            }
            Err(error) => log::error!("CMPP {} task 回收发现异常: {}", self.name, error),
        }
    }
}

struct WorkerGuard {
    name: &'static str,
    inner: Arc<Inner>,
    returned: bool,
}

impl Drop for WorkerGuard {
    fn drop(&mut self) {
        let phase = self.inner.phase();
        let panicked = std::thread::panicking();
        if panicked
            || phase == ConnectionPhase::Open
            || (!self.returned && phase != ConnectionPhase::Closed)
        {
            let reason = if panicked {
                "panic"
            } else if self.returned {
                "在连接仍打开时返回"
            } else {
                "在预期关闭前被取消"
            };
            log::error!("CMPP {} task {}，正在关闭连接", self.name, reason);
            self.inner
                .finish(Some(Error::Io(std::io::Error::other(format!(
                    "CMPP {} task {}",
                    self.name, reason
                )))));
        }
        self.inner.close.worker_finished();
    }
}

pub(super) fn spawn_worker<F>(name: &'static str, inner: Arc<Inner>, future: F) -> WorkerTask
where
    F: Future<Output = ()> + Send + 'static,
{
    inner.close.worker_started();
    // 在 spawn 前创建 guard，覆盖尚未首次 poll 就被取消的情况。
    let guard = WorkerGuard {
        name,
        inner,
        returned: false,
    };
    WorkerTask {
        name,
        handle: tokio::spawn(async move {
            let mut guard = guard;
            future.await;
            guard.returned = true;
        }),
    }
}
