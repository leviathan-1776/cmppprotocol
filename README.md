# cmppprotocol

基于 Rust 和 Tokio 的 CMPP 2.0 协议库。客户端（SP）使用 `CmppConnection`，服务端（ISMG）使用 `server::ServerConnection`。

## 功能概览

- 支持 CMPP 2.0 客户端登录和连接管理。
- 提供 Mock 服务端，支持登录认证、提交应答、上行短信和状态报告。
- 支持发送普通短信和长短信。
- 支持 ASCII、UCS2 编码以及中文短信。
- 支持接收短信上行（MO）和状态报告（Report）。
- 通过事件接收发送结果、上行消息、状态报告和连接状态变化。
- 客户端自动处理心跳、连接关闭以及发送响应超时。

## 环境要求

- Rust 1.85 或更高版本
- 支持 Tokio 的异步运行时
- 客户端需要可访问的 CMPP 2.0 网关，服务端由业务层提供已接受的 TCP 连接

## 添加依赖

在项目的 `Cargo.toml` 中添加：

```toml
[dependencies]
cmppprotocol = { path = "../cmppprotocol" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

如果使用已发布的 crate，也可以将 `path` 替换为对应的版本号。

## 快速开始

完整的 [send_sms 示例](examples/send_sms.rs) 同时用于 API 文档的编译检查，展示以下顺序：

1. 建立连接并启动事件消费任务。
2. 提交短信，等待返回序列号对应的终态事件，或达到本地等待预算。
3. 关闭连接，并等待事件消费任务退出。

```bash
cargo run --example send_sms -- <host> <port> <account> <password> <dest> "Hello World"
```

示例中的服务代码 `SVC` 和接入号 `10690001` 需要替换为网关分配的值。提交响应、超时和送达报告会打印出来；本地等待超时表示结果未知，示例不会自动重发。

`submit` 返回各短信分片对应的序列号，只表示已经交给连接处理。`SubmitResp` 是网关提交响应，最终送达状态需要结合状态报告判断。

## 发送短信

使用 `SubmitOptions::new` 设置常用的发送字段，再调用 `submit`：

```rust,no_run
let options = SubmitOptions::new("SVC", "901234", "10690001", "13800138000");
let sequence_ids = connection.submit(&options, "这是一条短信", None).await?;
println!("已提交 {} 个短信分片", sequence_ids.len());
```

短信内容较长时，库会自动进行分片并使用 UDH 组织成长短信。调用方仍应根据业务需要限制内容长度，并为发送结果做好重试或人工处理安排。

自动分片对纯 ASCII 内容使用 ASCII，对其他内容使用 UTF-16BE（`SmsEncoding::Ucs2`）。需要显式编码为 GBK 时，可使用 `encoding::try_encode_content`；ASCII 或 GBK 无法表示输入字符时返回 `Error::Config`，不会截断或替换字符。原有 `encode_content` 保留返回类型，但遇到这些非法输入会 panic。

如果需要设置更多 SUBMIT 字段，可以在 `SubmitOptions` 上继续配置；未配置的字段使用库提供的默认值。

## 接收事件

事件接收器需要持续消费，常见事件包括：

- `Event::SubmitResp`：收到短信网关响应，可根据 `result` 判断发送结果。
- `Event::SubmitTimeout`：等待响应超时，表示结果可能未知，不应直接认定网关未受理。
- `Event::SubmitDropped`：连接关闭前没有收到响应。
- `Event::Deliver`：收到短信上行或状态报告。
- `Event::Disconnected`：连接异常断开，并携带断开原因。

建议在独立的 Tokio task 中持续处理事件，并在业务侧记录序列号、手机号和消息内容等必要信息。

主动关闭完成后，事件流排空并结束；异常断开时通常会收到 `Disconnected`。断线重连需要由调用方根据业务场景实现。

需要确认本地清理结果时，使用带总等待预算的关闭接口：

```rust,no_run
match connection.close_with_timeout(std::time::Duration::from_secs(10)).await {
    Ok(()) => println!("连接和后台 worker 已清理"),
    Err(error) => eprintln!("尚未确认清理完成：{error}"),
}
```

`CloseError::Timeout` 表示本次等待预算耗尽，后台关闭仍可继续；`CloseError::CleanupIncomplete` 表示清理流程未能确认全部资源回收。并发调用共享关闭流程，取消等待不会取消后台关闭。成功返回后仍应消费剩余事件；成功只确认本地清理，不代表网关确认 TERMINATE 或短信送达。

原有 `close().await` 保留 `()` 返回类型，最多等待 `8 * response_timeout + 1s`，未确认完成时记录错误。

## 配置连接

`CmppConfig` 主要包含以下信息：

| 字段              | 说明                                                   |
| ----------------- | ------------------------------------------------------ |
| `host`            | ISMG 主机地址                                          |
| `port`            | ISMG 端口                                              |
| `account`         | SP 账号                                                |
| `password`        | SP 密码                                                |
| `version`         | CMPP 协议版本，CMPP 2.0 使用 `CMPP_VERSION_20`         |
| `protocol_params` | 协议连接参数，通常使用 `CmppProtocolParams::default()` |

登录失败、配置错误、网络错误和协议解析错误都会通过 `Result` 或事件返回，调用方应记录错误并根据错误类型决定是否重连。

`CmppConfig` 的普通和详细 `Debug` 输出均会将密码替换为 `<redacted>`。

可用 `CmppConfig::new(host, port, account, password)` 创建默认的 CMPP 2.0 配置；该入口的端口类型为 `u16`，协议参数采用默认值。

## 使用建议

1. 连接建立后尽快启动事件消费任务。
2. 为每次发送保存返回的序列号，结合事件记录最终处理结果。
3. 超时或连接断开时，先确认业务是否允许重发，避免产生重复短信。
4. 断线后重新创建连接并重新登录，不要继续使用已经关闭的连接。
5. 对状态报告和短信上行做好幂等处理，因为网关可能在重连后再次推送未确认消息。

## Mock 服务端接入

服务端用于测试 CMPP 2.0 客户端。业务层监听 TCP，每条连接启动一个 Tokio 任务，同一网关共享一个消息标识生成器。下面的业务示例按需返回状态报告，并在登录后每分钟模拟一次上行短信。示例使用 `jiff` 生成报告时间，实际接入时可沿用业务项目的时间库。

```rust
use cmppprotocol::{DeliverReport, MsgIdGenerator, Result};
use cmppprotocol::encoding::SmsEncoding;
use cmppprotocol::server::{MoMessage, ServerConnection, ServerEvent};
use std::{collections::HashMap, sync::Arc};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Duration, Instant, interval_at};

async fn run(listener: TcpListener, accounts: HashMap<String, String>) -> Result<()> {
    let accounts = Arc::new(accounts);
    let ids = Arc::new(MsgIdGenerator::new(1001)?);
    loop {
        let (stream, peer) = listener.accept().await?;
        let accounts = accounts.clone();
        let ids = ids.clone();
        tokio::spawn(async move {
            if let Err(err) = serve(stream, &accounts, &ids).await {
                eprintln!("{peer} {err}");
            }
        });
    }
}

async fn serve(
    stream: TcpStream,
    accounts: &HashMap<String, String>,
    ids: &MsgIdGenerator,
) -> Result<()> {
    let login = ServerConnection::accept(stream).await?;
    let Some(password) = accounts.get(login.source_addr()) else {
        return login.reject(2).await;
    };
    if !login.verify_password(password) {
        return login.reject(3).await;
    }
    let mut conn = login.approve(Some(password)).await?;
    let period = Duration::from_secs(60);
    let mut mo_timer = interval_at(Instant::now() + period, period);
    loop {
        let event = tokio::select! {
            event = conn.next_event() => event?,
            _ = mo_timer.tick() => {
                conn.send_mo(MoMessage {
                    src_terminal_id: "13800138000".into(),
                    dest_id: "10690001".into(),
                    service_id: "MO".into(),
                    content: "测试上行".into(),
                    encoding: SmsEncoding::Ucs2,
                }, ids).await?;
                continue;
            }
        };
        let Some(event) = event else { break };
        match event {
            ServerEvent::Submit(request) => {
                let msg_id = ids.next();
                let result = 0; // 示例模拟受理成功
                conn.respond(&request, msg_id, result).await?;

                let submit = &request.submit;
                if result == 0 && submit.registered_delivery == 1 {
                    let now = jiff::Timestamp::now()
                        .to_zoned_datetime(jiff::tz::TimeZone::fixed(jiff::tz::offset(8)))
                        .strftime("%y%m%d%H%M").to_string();
                    for dest in &submit.dest_terminal_ids {
                        let report = DeliverReport {
                            msg_id,
                            stat: "DELIVRD".into(),
                            submit_time: now.clone(),
                            done_time: now.clone(),
                            dest_terminal_id: dest.clone(),
                            smsc_sequence: 0,
                        };
                        conn.send_report(report, &submit.src_id, &submit.service_id).await?;
                    }
                }
            }
            ServerEvent::DeliverResp { sequence_id, result, .. } => {
                println!("下发应答 seq={sequence_id} result={result}");
            }
        }
    }
    Ok(())
}
```

应答结果码、失败比例、报告状态和上行定时器由 cmppserver 等业务层决定。协议库只负责收发和编解码。`respond(&request, msg_id, result)` 借用请求，应答后仍可读取原始 `submit`、解码正文 `content` 和分片信息 `fragment`。同一请求重传会再次交给业务层。

- `next_event()` 自动应答心跳和对端关闭，返回 `None` 时结束循环。主动关闭可调用 `conn.close().await`。
- `send_report` 沿用原受理的消息标识。标准状态可用 `DELIVRD`、`UNDELIV` 等，模拟自定义网关时也可传 `ERR:01`。描述状态的 `stat` 最多 7 个 ASCII 字节，不能包含 NUL。
- `send_mo(message, ids)` 发送上行短信，支持 ASCII、UCS2、GBK 和自动分片。可用 `send_deliver` 发送自行构造的 DELIVER。
- 下发方法直接写入 TCP，返回序列号。对端应答由后续 `next_event()` 返回。一个连接内顺序处理，业务层应尽快返回事件循环。
- Mock 服务端不做提交去重、自动业务应答、窗口控制或超时重发。客户端原有机制保持不变。

### 免认证登录联调

本地 `cmppserver` 收到合法的 CMPP 2.0 CONNECT 后直接调用 `login.approve(None)`，不校验账号密码，返回的 `AuthenticatorISMG` 为全零。Client 默认会校验这个摘要，因此仅在连接免认证 Mock 服务时关闭网关校验。

```rust
use cmppprotocol::CmppConfig;

let mut config = CmppConfig::new("127.0.0.1", 7890, "123456", "mock");
config.protocol_params.verify_authenticator = false;
```

Client 仍会检查本地配置。账号需为 1～6 字节的 ASCII 字符串且不能包含 NUL，密码不能为空。连接正常认证的网关时保留默认校验。

## 项目范围

本项目支持 CMPP 2.0 的 CONNECT、SUBMIT、DELIVER、ACTIVE_TEST、TERMINATE 及对应响应。以下能力由其他组件负责或尚未支持。

- CMPP 3.0；
- 服务端 TCP 监听、账号管理和跨连接长短信重组；
- 自动重连策略；
- 业务层的短信模板、计费和消息幂等服务。

## 开发检查

GitHub Actions 在 Linux 和 Windows 上检查库、运行 Clippy 和测试；格式检查为阻断项。
独立任务使用 Rust 1.85.0 验证最低支持版本，并使用固定版本的 `cargo-llvm-cov` 生成 HTML、LCOV 和按文件统计的覆盖率摘要，报告保存在 `source-coverage` 构件中。
覆盖率先建立可核对的基线，不设置未经实测的百分比门槛。单元测试已拆为独立 `*_tests.rs` 文件；报告排除这些文件、测试辅助文件、集成测试、示例和基准，仅统计生产源码。稳定工具链任务统计行、区域和函数覆盖，不将其声称为分支覆盖率。

SUBMIT、DELIVER 和 CONNECT 的定长文本字段按字节长度校验，并拒绝非 ASCII 和内嵌 NUL。
`try_*` 编码入口返回 `Error::Config`；对应的非 `try_*` 编码入口会 panic。连接发送会在申请资源前校验 SUBMIT 字段。

`SubmitOptions::try_build_short_submit` 返回 `Result<Option<Submit>>`：需要分片是 `Ok(None)`，无效配置保留原始错误；旧 `build_short_submit` 继续将两者表示为 `None`。

连接内部由 `PendingSubmits` 管理提交状态迁移，`CloseCoordinator` 发布资源回收状态，`OutboundKind` 区分互斥消息用途。事件分发器仅持有计数器和背压通知；UDH 租约释放实际所属池，冷却边界测试使用显式时间。

## API 兼容策略

0.1.x 优先新增构造函数、`try_*` 入口和内部组件，保留既有枚举匹配方式与结构体构造方式。为 `Event`、`Error` 补加 `#[non_exhaustive]`、新增其变体或改变公开字段，均按破坏性变更安排到后续不兼容版本，并提供迁移说明；本轮不直接改变这些类型。新增的可扩展类型从首次公开时使用 `#[non_exhaustive]`，例如 `CloseError`。

## 许可证

MIT
