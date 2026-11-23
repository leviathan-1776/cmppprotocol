//! 发送一条短信，等待各分片的提交终态，然后关闭连接并排空事件。
//! 运行：cargo run --example send_sms -- <host> <port> <account> <password> <dest> <text>

use std::collections::HashSet;
use std::time::Duration;

use cmppprotocol::{CmppConfig, CmppConnection, Error, Event, SubmitOptions};
use tokio::sync::watch;

type ExampleResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

#[tokio::main]
async fn main() -> ExampleResult {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 7 {
        eprintln!("用法: send_sms <host> <port> <account> <password> <dest> <text>");
        std::process::exit(2);
    }
    let config = CmppConfig::new(&args[1], args[2].parse::<u16>()?, &args[3], &args[4]);
    let connection = CmppConnection::connect(config).await?;
    let options = SubmitOptions::new("SVC", &args[3], "10690001", &args[5]);
    // 示例的本地等待预算；耗尽只表示结果未知，不自动重发。
    send_and_close(&connection, &options, &args[6], Duration::from_secs(30)).await
}

async fn send_and_close(
    connection: &CmppConnection,
    options: &SubmitOptions,
    content: &str,
    budget: Duration,
) -> ExampleResult {
    let mut events = connection.take_events().await.ok_or(Error::ChannelClosed)?;
    let (completed_tx, mut completed_rx) = watch::channel(HashSet::<u32>::new());
    let mut consumer = tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            println!("{event:?}");
            let sequence = match event {
                Event::SubmitResp { sequence_id, .. }
                | Event::SubmitTimeout { sequence_id, .. }
                | Event::SubmitDropped { sequence_id } => Some(sequence_id),
                Event::Deliver(_) => None,
                Event::Disconnected(_) => break,
            };
            if let Some(sequence_id) = sequence {
                completed_tx.send_modify(|completed| {
                    completed.insert(sequence_id);
                });
            }
        }
    });

    // 接收任务先启动，响应即使早于 submit 返回也会保留，不会漏掉完成通知。
    let submitted: cmppprotocol::Result<()> = async {
        let sequences = connection.submit(options, content, None).await?;
        println!("已入队分片: {sequences:?}");
        tokio::time::timeout(budget, async {
            loop {
                if sequences
                    .iter()
                    .all(|id| completed_rx.borrow().contains(id))
                {
                    return Ok(());
                }
                completed_rx.changed().await.map_err(|_| Error::Closed)?;
            }
        })
        .await
        .map_err(|_| Error::Timeout)?
    }
    .await;

    // 提交失败或等待超时也执行关闭，并等待剩余事件消费完成。
    let closed = connection.close_with_timeout(budget).await;
    let drained: ExampleResult = match tokio::time::timeout(budget, &mut consumer).await {
        Ok(result) => result.map_err(Into::into),
        Err(_) => {
            consumer.abort();
            match consumer.await {
                Err(error) if !error.is_cancelled() => return Err(error.into()),
                _ => {}
            }
            Err(Error::Timeout.into())
        }
    };
    submitted?;
    closed?;
    drained
}
