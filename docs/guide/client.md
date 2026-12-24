# 客户端（SP）指南

`CmppConnection` 负责 CMPP 2.0 客户端连接、登录握手、SUBMIT 发送、入站 DELIVER、心跳、超时重传和优雅关闭。业务层负责重连策略、幂等、计费和最终送达结果判断。

## 生命周期

1. 使用 `CmppConfig::new(host, port, account, password)` 创建配置；需要调整超时、窗口或事件队列时，再修改 `protocol_params`，字段参考 [配置参考](configuration.md)。
2. 调用 `CmppConnection::connect(config).await`。函数在完成 TCP 连接和 CONNECT/CONNECT_RESP 握手后才返回；登录失败、配置错误、网络错误或解析错误通过 `Result` 返回。
3. 连接建立后尽快调用 `connection.take_events().await` 取得事件接收器并持续消费。接收器只能取走一次；连接句柄可以克隆，但事件接收器仍只有一份。
4. 调用 `connection.submit(&options, content, base_sequence_id).await` 提交短信；每个短信用一个或多个 sequence id 表示，结果通过事件流返回。详见 [短信提交与编码](submit.md)。
5. 收到 `Event::Deliver` 时解析状态报告或上行短信，详见 [接收 DELIVER 与状态报告](deliver.md)。
6. 需要主动关闭时调用 `connection.close_with_timeout(budget).await`，并继续消费剩余事件直到事件流结束。`close().await` 保留旧接口，最多等待 `8 * response_timeout + 1s`，失败只记录日志。

连接阶段单向迁移，`is_closed()` 表示不再接收新的提交，并不代表后台 worker 和事件队列已经清理完成。

## 登录与认证

客户端按 CMPP 2.0 计算 `AuthenticatorSource`，并在收到 CONNECT_RESP 后检查：

- `status == 0`，否则返回 `Error::Auth(status)`；
- 默认校验 `AuthenticatorISMG`，默认参数 `verify_authenticator = true`。摘要不匹配返回 `Error::AuthenticatorMismatch`。

部分网关会返回全零摘要或实现不完整的认证。只有确认网关可信或使用本地 Mock 时，才考虑设置 `config.protocol_params.verify_authenticator = false`；这会跳过对网关摘要的校验，不应作为生产环境的默认做法。安全边界见 [安全策略](../../SECURITY.md)。

`CmppConfig` 的普通和详细 `Debug` 输出都会将密码替换为 `<redacted>`；业务日志仍应避免输出明文密码和完整认证摘要。

## 事件消费

事件通过有界队列和内部事件缓冲投递，消费者必须持续读取：

| 事件 | 含义 |
| --- | --- |
| `Event::SubmitResp` | 收到对应 SUBMIT 的网关响应，`result == 0` 表示受理成功 |
| `Event::SubmitTimeout` | 在重试预算内未收到响应，`attempts` 为完整写出的尝试次数，不代表网关未受理 |
| `Event::SubmitDropped` | 连接在收到响应前拆除，结果未知；重发可能重复 |
| `Event::Deliver` | 入站 DELIVER，可能是状态报告或上行短信 |
| `Event::Disconnected(Error)` | 连接异常拆除及原因；正常本地关闭通过事件流结束表示 |

- 使用 `submit` 返回的 `sequence_id` 关联 `SubmitResp` / `SubmitTimeout` / `SubmitDropped`，不要用 `msg_id` 关联提交请求；`msg_id` 是网关在 `SubmitResp` 中分配的标识，后续状态报告通过它关联。
- `Event::msg_id_hex` 或 `DeliverReport::msg_id_hex` 可将 8 字节消息标识转为小写十六进制。
- 正常消费时，每个被接受的 sequence id 应收到三种终态之一；如果事件积压、消费者关闭或关闭阶段投递预算耗尽，事件可能被丢弃，缺失终态表示结果未知，不能直接视为发送失败。
- 消费者长时间阻塞会触发背压；超过 `event_backpressure_timeout_ms` 或事件缓冲容量限制可能丢弃事件并触发连接收口。应保证事件消费任务独立运行并及时处理。

连接不会自动重连。断线后应将连接视为不可用，重新创建连接并重新登录；对重试、重复提交和状态报告缺失做业务幂等设计。

## 超时、重传与窗口

- `window_size` 限制同时等待响应的 SUBMIT 数量，长短信每个分片各占一个名额。`submit` 仅在窗口已满时等待，超过窗口限制会按背压处理；`window_size` 必须在 1..=16384，超过 256 会记录 warning。
- `response_timeout` 用于 SUBMIT 和心跳的响应超时检查，也约束 DELIVER_RESP 的写入与入队预算；`retry_count` 为总尝试次数预算（含首次），实际重试 `retry_count - 1` 次。
- 超时重传沿用原 sequence id，可能使网关重复受理；重试预算耗尽后发布 `Event::SubmitTimeout`。`submit` 返回的 sequence id 只表示已经交给连接，不表示网关已受理或终端已收到。
- `heartbeat_interval` 控制心跳，`read_idle_timeout` 控制读空闲超时；心跳和业务超时由连接后台 worker 维护。
- 提交中途失败（包括连接关闭或分片无法入队）返回 `Error::PartialSubmit`，其中 `sequence_ids` 是已经入队的部分，首个分片就失败时可能为空；已入队部分应等待终态或按结果未知处理，未入队部分可以按业务策略重发。
- `connect_with_udh_reference_cooldown` 可指定已上线 8-bit UDH 引用号的冷却时间（默认 300 秒，范围 1ns..=24h），降低迟到分片被新长短信错误重组的概率。

## 关闭

`close_with_timeout(budget)` 发起本地关闭，等待连接、后台 worker 和 pending 清理完成：

- `Ok(())` 表示本地清理完成，不保证网关已经确认 TERMINATE，也不保证已入队短信的送达结果；调用方仍需继续消费事件直到事件流结束。
- `CloseError::Timeout` 表示本次等待预算耗尽，后台关闭仍会继续；并发调用共享同一关闭流程，取消等待不会取消后台关闭。
- `CloseError::CleanupIncomplete` 表示清理流程结束但无法确认所有资源已回收，后续调用可以继续等待或尝试接管。
- 零等待预算也会发起关闭，但不会等待后台任务。

`close().await` 保留 `()` 返回类型，内部使用较长的固定预算并在失败时记录错误；需要明确处理关闭结果时优先使用 `close_with_timeout`。

## 运行指标

`connection.metrics()` 返回 `ConnectionMetrics` 瞬时快照，适合周期采集用于监控和容量评估，不参与协议状态判断。主要计数器包括：

- `submits_admitted`、`submit_responses`、`submit_retries`、`submit_timeouts`；
- `delivers_received`、`events_dropped`、`unexpected_pdus`；
- `submits_in_flight`、`window_size`；
- `write_batches`、`write_frames`（可估算平均写批次大小）；
- `event_depth_peak`（事件 spool 峰值，不含公开事件通道缓存）。

计数从连接建立开始累计。指标异常时结合 [错误与故障排查](troubleshooting.md) 和服务端日志分析。

## 错误处理

所有协议、I/O 和配置错误统一使用 `Error`，`Error::is_retryable()` 给出重试倾向但不代表重发安全：已入队或已送达的短信可能已经被网关受理。错误变体、可重试性和常见问题见 [错误与故障排查](troubleshooting.md)。
