//! 仅用于测试与本地联调的 Mock CMPP 2.0 服务端示例。
//!
//! **不要用于生产环境**：示例没有 TLS、限流、去重、持久化或真实网关的窗口/重试控制。
//!
//! 运行：
//! `cargo run --example mock_server -- [bind_addr] [account] [password]`
//!
//! 默认监听 `127.0.0.1:7890`，内置单账号 `123456` / `mock`，受理 SUBMIT 后返回成功响应
//! 和 `DELIVRD` 状态报告，并在每次受理后回发一条 UCS2 上行短信。
//!
//! 示例采用每连接单任务顺序循环，避免在 `tokio::select!` 中取消 `next_event()` 触发
//! “自动应答写出期间被取消”的已知边界。需要异步业务工作时，应在业务层排队并保持连接所有权。
use cmppprotocol::encoding::SmsEncoding;
use cmppprotocol::server::{MoMessage, ServerConnection, ServerEvent};
use cmppprotocol::{DeliverReport, MsgIdGenerator, Result};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let bind_addr = args.next().unwrap_or_else(|| "127.0.0.1:7890".into());
    let account = args.next().unwrap_or_else(|| "123456".into());
    let password = args.next().unwrap_or_else(|| "mock".into());

    let listener = TcpListener::bind(&bind_addr).await?;
    println!("Mock CMPP 2.0 服务端监听 {bind_addr}（账号 {account}，仅测试用途）");
    let accounts = Arc::new(HashMap::from([(account, password)]));
    // 同一网关的多个连接共享同一个消息标识生成器。
    let ids = Arc::new(MsgIdGenerator::new(1001)?);

    loop {
        let (stream, peer) = listener.accept().await?;
        let accounts = accounts.clone();
        let ids = ids.clone();
        tokio::spawn(async move {
            if let Err(error) = serve(stream, accounts, ids).await {
                eprintln!("{peer} 会话结束: {error}");
            }
        });
    }
}

async fn serve(
    stream: TcpStream,
    accounts: Arc<HashMap<String, String>>,
    ids: Arc<MsgIdGenerator>,
) -> Result<()> {
    let login = ServerConnection::accept(stream).await?;
    let Some(password) = accounts.get(login.source_addr()) else {
        return login.reject(2).await;
    };
    if !login.verify_password(password) {
        return login.reject(3).await;
    }
    let mut conn = login.approve(Some(password.as_str())).await?;

    loop {
        let Some(event) = conn.next_event().await? else {
            break;
        };
        match event {
            ServerEvent::Submit(request) => {
                println!(
                    "收到 SUBMIT seq={} 内容={:?} 分片={:?}",
                    request.sequence_id, request.content, request.fragment
                );
                let msg_id = ids.next();
                let result = 0;
                conn.respond(&request, msg_id, result).await?;
                let submit = &request.submit;
                if result == 0 && submit.registered_delivery == 1 {
                    let now = jiff::Timestamp::now()
                        .to_zoned_datetime(jiff::tz::TimeZone::fixed(jiff::tz::offset(8)))
                        .strftime("%y%m%d%H%M")
                        .to_string();
                    for dest in &submit.dest_terminal_ids {
                        let report = DeliverReport {
                            msg_id,
                            stat: "DELIVRD".into(),
                            submit_time: now.clone(),
                            done_time: now.clone(),
                            dest_terminal_id: dest.clone(),
                            smsc_sequence: 0,
                        };
                        conn.send_report(report, &submit.src_id, &submit.service_id)
                            .await?;
                    }
                }
                // 每收到一次提交就立即回发一条上行短信，便于本地联调接收链路。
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
                result,
                ..
            } => {
                println!("收到 DELIVER_RESP seq={sequence_id} result={result}");
            }
        }
    }
    println!("连接已结束（收到 TERMINATE 或对端关闭）");
    Ok(())
}
