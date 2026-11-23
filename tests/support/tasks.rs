//! mock 任务统一收尾：只接受明确请求的取消，其余失败必须使测试失败。
use std::time::Duration;
use tokio::task::JoinHandle;

pub async fn finish(mut task: JoinHandle<()>, cancel: bool) {
    if cancel {
        task.abort();
    }
    match tokio::time::timeout(Duration::from_secs(5), &mut task).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) if cancel && error.is_cancelled() => {}
        Ok(Err(error)) => panic!("mock ISMG 任务失败: {error}"),
        Err(_) => {
            task.abort();
            panic!("mock ISMG 未及时退出");
        }
    }
}
