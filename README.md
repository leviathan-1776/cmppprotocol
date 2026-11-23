# cmppprotocol

一个基于 Rust 和 Tokio 的 CMPP 2.0 客户端协议库，用于通过 TCP 长连接连接短信网关（ISMG），发送短信并接收短信上行和状态报告。

## 功能概览

- 支持 CMPP 2.0 客户端登录和连接管理。
- 支持发送普通短信和长短信。
- 支持 ASCII、UCS2 编码以及中文短信。
- 支持接收短信上行（MO）和状态报告（Report）。
- 通过事件接收发送结果、上行消息、状态报告和连接状态变化。
- 自动处理心跳、连接关闭以及发送响应超时。

## 环境要求

- Rust 1.85 或更高版本
- 支持 Tokio 的异步运行时
- 可访问 CMPP 2.0 ISMG 网关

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

| 字段 | 说明 |
| --- | --- |
| `host` | ISMG 主机地址 |
| `port` | ISMG 端口 |
| `account` | SP 账号 |
| `password` | SP 密码 |
| `version` | CMPP 协议版本，CMPP 2.0 使用 `CMPP_VERSION_20` |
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

## 项目范围

本项目仅实现 CMPP 2.0 的客户端侧能力，不包含：

- CMPP 3.0；
- ISMG 服务端；
- 自动重连策略；
- 业务层的短信模板、计费和消息幂等服务。

## 开发检查

`tests/`、`examples/` 和 `scripts/` 纳入版本控制；本地压测报告与原始数据保持忽略，贡献者文档正常纳入版本控制。

GitHub Actions 在 Linux 和 Windows 上检查库、运行 Clippy 和测试；格式检查为阻断项。
独立任务使用 Rust 1.85.0 验证最低支持版本，并使用固定版本的 `cargo-llvm-cov` 生成 HTML、LCOV 和按文件统计的覆盖率摘要，报告保存在 `source-coverage` 构件中。
覆盖率先建立可核对的基线，不设置未经实测的百分比门槛。单元测试已拆为独立 `*_tests.rs` 文件；报告排除这些文件、测试辅助文件、集成测试、示例和基准，仅统计生产源码。稳定工具链任务统计行、区域和函数覆盖，不将其声称为分支覆盖率。

SUBMIT、DELIVER 和 CONNECT 的定长文本字段按字节长度校验，并拒绝非 ASCII 和内嵌 NUL。
`try_*` 编码入口返回 `Error::Config`；对应的非 `try_*` 编码入口会 panic。连接发送会在申请资源前校验 SUBMIT 字段。

`SubmitOptions::try_build_short_submit` 返回 `Result<Option<Submit>>`：需要分片是 `Ok(None)`，无效配置保留原始错误；旧 `build_short_submit` 继续将两者表示为 `None`。

连接内部由 `PendingSubmits` 管理提交状态迁移，`CloseCoordinator` 发布资源回收状态，`OutboundKind` 区分互斥消息用途。事件分发器仅持有计数器和背压通知；UDH 租约释放实际所属池，冷却边界测试使用显式时间。

开发与发布步骤见 [贡献指南](CONTRIBUTING.md)、[架构说明](docs/architecture.md)、[发布流程](docs/releasing.md) 和 [变更记录](CHANGELOG.md)。CI 同时检查文档链接、PR 的公开 API 兼容性以及发布包的独立构建与测试。

## API 兼容策略

0.1.x 优先新增构造函数、`try_*` 入口和内部组件，保留既有枚举匹配方式与结构体构造方式。为 `Event`、`Error` 补加 `#[non_exhaustive]`、新增其变体或改变公开字段，均按破坏性变更安排到后续不兼容版本，并提供迁移说明；本轮不直接改变这些类型。新增的可扩展类型从首次公开时使用 `#[non_exhaustive]`，例如 `CloseError`。

## 许可证

MIT
