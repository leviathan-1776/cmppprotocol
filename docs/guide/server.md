# Mock 服务端指南

> **定位：仅用于测试与本地联调，不用于生产环境。** `server` 模块是单连接顺序处理的 Mock CMPP 2.0 服务端：没有 TLS、限流、认证失败锁定、提交去重、持久化、在途窗口、超时重发或跨连接长短信重组，也不应直接暴露到公网。生产网关请使用真实 ISMG 或在业务层补齐这些能力。

## 典型接入流程

1. 业务层监听 TCP 并接受连接；每条连接交给一个 Tokio 任务顺序处理（库本身不启动后台任务）。
2. 调用 `ServerConnection::accept(stream).await`，在 10 秒内读取首帧 CONNECT，检查版本号（仅接受 `0x20`）并保留同一次读取缓冲中的后续帧；失败时返回 `Error::Decode`、`Error::Auth` 等。
3. 对 `PendingLogin`：
   - `source_addr()` 读取账号；
   - `verify_password(password)` 只比对 `AuthenticatorSource`，不发送响应；`approve` 本身不校验密码；
   - 通过后调用 `approve(Some(password)).await` 得到连接；`password` 用于生成 `AuthenticatorISMG`；
   - 或调用 `reject(status).await` 发送非零 status 的 CONNECT_RESP 并结束连接；`reject(0)` 返回 `Error::Config`。
4. 循环调用 `conn.next_event().await`：
   - `ServerEvent::Submit(SubmitRequest)`：业务层决定 `result` 和 `msg_id`，调用 `conn.respond(&request, msg_id, result).await`；应答后仍可读取 `request.submit`、`request.content` 和 `request.fragment`；
   - `ServerEvent::DeliverResp { sequence_id, msg_id, result }`：业务层下发的 DELIVER 收到客户端应答；
   - `Ok(None)`：收到对端 TERMINATE 并已自动应答，或对端在无 TERMINATE 的情况下正常关闭连接（EOF）；循环结束；
   - `Err(_)`：协议解码、I/O 或其他错误，结束会话并丢弃连接。
5. 需要主动关闭时调用 `conn.close().await`：发送 TERMINATE 并最多等待 5 秒接收同序列号的 TERMINATE_RESP；等待期间会应答收到的 TERMINATE 和 ACTIVE_TEST，忽略其他报文；若先收到对端 TERMINATE，写出 TERMINATE_RESP 成功后立即返回 `Ok(())`。超时返回 `Error::Timeout`，连接先关闭返回 `Error::Closed`。

完整可运行示例见仓库中的 [examples/mock_server.rs](../../examples/mock_server.rs)，示例采用单任务顺序循环，避免在 `select!` 中取消 `next_event()`：

```bash
cargo run --example mock_server -- 127.0.0.1:7890 123456 mock
```

## 事件与请求处理

`SubmitRequest` 的字段：

| 字段 | 说明 |
| --- | --- |
| `sequence_id` | 原 SUBMIT 的序列号；`respond` 自动沿用 |
| `submit` | 完整原始 `Submit` PDU（`Box<Submit>`） |
| `fragment` | 长短信 UDH 信息：`reference`、`total`、`number`，仅当解析到拼接 UDH 时存在 |
| `content` | 按 `msg_fmt` 解码后的正文 |

- 客户端超时重传会再次作为新的 `SubmitRequest` 交给业务层；协议库不做去重。需要幂等时由业务层维护去重缓存。
- 每个分片独立处理并按片应答；业务层如要跨片、跨连接重组，应使用 `fragment`、来源号码、业务代码和接入号等信息。
- 服务端可解析 8 位和 16 位 UDH 拼接信息（IEI `0x00` / `0x08`）；其他合法 IE 会被跳过并正确剥离 UDH。UDH 结构非法或拼接 IE 取值非法时不会报错，`fragment` 为 `None`，`content` 基于未剥离 UDH 的原始 body 解码；若业务依赖严格 UDH 校验，应自行检查 `request.submit.msg_content`。
- `tp_udhi == 0` 时 `fragment` 为 `None`，`content` 直接按 `msg_fmt` 解码。
- `respond` 返回 `Result<()>`，使用 `request.sequence_id` 写出针对该请求的 SUBMIT_RESP。

`next_event()` 的自动行为：

- 等待读取期间收到 `ACTIVE_TEST` 会立即回 `ACTIVE_TEST_RESP`；
- 收到 `ACTIVE_TEST_RESP` 时忽略；
- 连续 180 秒未读到报文会主动发送 `ACTIVE_TEST`；
- 收到 `TERMINATE` 时回 `TERMINATE_RESP` 并返回 `Ok(None)`；对端正常关闭连接（EOF）时也返回 `Ok(None)`；
- 登录前只接受 CONNECT；登录成功后再次收到 CONNECT 或其他非预期命令返回 `Error::Decode`。

### 取消安全限制

`next_event()` 在等待读取期间可以取消；但它在内部自动应答 `ACTIVE_TEST` / `TERMINATE` 时会执行写操作。如果取消发生在写操作因发送缓冲满而挂起期间，可能只写出半帧并破坏连接上的后续帧解析，同时已经读取到的报文会丢失。

测试业务如果把 `next_event()` 放进 `tokio::select!` 与业务定时器合并，应注意不要在对端长期不读或连接高背压下随意取消；更稳妥的方式是每个连接用单任务顺序处理事件。该限制是当前 Mock 服务端的已知边界，生产环境不要依赖它承载不可信或高背压流量。

## 主动下发

### `send_report(report, sp_number, service_id)`

- 使用 `report.try_encode()` 生成 60 字节状态报告正文；
- 自动填充 `Dest_Id = sp_number`、`Service_Id = service_id`、`Src_Terminal_Id = report.dest_terminal_id`、`registered_delivery = 1`、`msg_fmt = 0`；
- 标准 `stat` 如 `DELIVRD`、`UNDELIV`，自定义值如 `ERR:01`；`stat` 最多 7 个 ASCII 字节且不能含 NUL；
- 时间字段必须为有效的 `YYMMDDhhmm`（年份 2000～2099）；
- 返回本次 DELIVER 的 sequence id，客户端应答由后续 `next_event()` 的 `DeliverResp` 返回。字段校验失败或写失败返回 `Error`。

业务通常沿用原 SUBMIT 受理时 `respond` 的 `msg_id`，并从 `request.submit.src_id` / `service_id` 取接入号与业务代码：

```rust,no_run
let report = DeliverReport {
    msg_id,
    stat: "DELIVRD".into(),
    submit_time: "2612241200".into(),
    done_time: "2612241201".into(),
    dest_terminal_id: "13800138000".into(),
    smsc_sequence: 0,
};
conn.send_report(report, &request.submit.src_id, &request.submit.service_id).await?;
```

### `send_mo(message, ids)`

`MoMessage` 包含 `src_terminal_id`、`dest_id`、`service_id`、`content`、`encoding`：

- `SmsEncoding::Ascii` 仅接受 ASCII；非 ASCII 返回 `Error::Config`；
- `SmsEncoding::Ucs2` 使用 UTF-16BE；
- `SmsEncoding::Gbk` 使用 GBK，无法表示的字符返回 `Error::Config`；
- 支持自动长短信分片：超过单条限制时按 6 字节 UDH 拆分，每个分片通过 `ids.next()` 分配独立 `msg_id`，返回各分片 sequence id 列表；
- `dest_id`（最多 21 字节）、`service_id`（最多 10 字节）、`src_terminal_id`（最多 21 字节）必须是 ASCII 且不能含 NUL，否则写出时返回 `Error::Config`。

### `send_deliver(deliver)`

直接写出一条自行构造的 `Deliver` 并返回 sequence id。调用方负责构造正确的正文、`registered_delivery`、`msg_fmt`、`tp_udhi` 和字段长度校验；对端应答由后续 `next_event()` 返回。

### 写入顺序与并发

- 同一连接内的操作必须通过同一个 `&mut ServerConnection` 顺序调用；`send_*` 直接写 TCP，不与事件循环并行；
- 业务层应快速处理事件，避免阻塞 `next_event()`；需要异步耗时工作时，应在业务侧设计队列和连接所有权；
- `send_*` 返回的 sequence id 仅用于关联后续 `DeliverResp`，不代表客户端已接收消息正文；
- `respond` 不改变请求内容，业务可在应答后继续读取 `submit` 构造报告。

## `MsgIdGenerator`

`MsgIdGenerator` 生成 CMPP 2.0 的 8 字节消息标识：

- 高 26 位为按北京时间（UTC+8）打包的月、日、时、分、秒；
- 中间 22 位为 `gateway_id`，构造时必须在 `0..=(1 << 22) - 1` 范围内，否则返回 `Error::Config`；
- 低 16 位为原子递增循环序号，按网络字节序输出；
- 同一网关的多个连接应共享同一个 `MsgIdGenerator`（如 `Arc<MsgIdGenerator>`）；也可由业务层自行分配 `msg_id`；
- 序号为 16 位循环，重启后从 0 开始；极高并发或同一秒内重启时业务层不应假设跨进程、跨重启全局唯一。

## 免认证登录联调（不用于生产）

`approve` 不会自行比对密码；`login.approve(None)` 跳过 `verify_password`，并在 CONNECT_RESP 中返回全零 `AuthenticatorISMG`。客户端默认会校验该摘要，只有联调客户端显式设置 `config.protocol_params.verify_authenticator = false` 才能连接成功。该模式仅用于本地联调，不要在可信网络之外启用；生产环境保持认证校验。

## 生产使用清单

如果需要面向真实客户端或暴露网络，请至少补齐：

- TLS/VPN 或网络隔离，避免 CMPP 2.0 明文 TCP 直接暴露；
- 账号认证、失败限流、连接数和资源上限；
- 提交去重、重试/超时策略、在途窗口和跨连接长短信重组；
- 状态报告持久化、审计、监控和优雅停机；
- 使用真实的 ISMG 或成熟的网关实现，不将本模块作为生产网关使用。
