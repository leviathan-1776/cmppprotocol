# 错误与故障排查

## `Error` 一览

| 变体 | 常见原因 | `is_retryable()` | 处理建议 |
| --- | --- | --- | --- |
| `Io(io::Error)` | 网络中断、连接重置、写失败 | 是 | 关闭并重建连接，结合幂等决定是否重发 |
| `Connect(String)` | DNS/连接失败、握手写入或响应超时 | 是 | 检查主机、端口、网络和 `connect_timeout` 后重连 |
| `Decode(String)` | 帧长度或 PDU 字段非法、非预期命令、尾随字节 | 否 | 检查对端协议兼容性和线包；先排查根因再重试 |
| `Auth(status)` | CONNECT_RESP 返回非零状态（1 结构错误、2 源地址错误、3 认证失败、4 版本过高、5 版本过低等） | 否 | 核对账号、密码、版本与网关配置 |
| `AuthenticatorMismatch` | ISMG 摘要与本地计算不一致，常见于全零摘要或密码错误 | 否 | 核对密钥和网关实现；仅在可信 Mock 下考虑关闭校验 |
| `Timeout` | 读空闲超时、客户端 DELIVER_RESP 入队/写出超时、Mock 服务端 accept/close 超时 | 是 | 超时事件表示结果未知，先确认幂等再重发 |
| `Closed` | 连接已关闭或对端关闭 | 是 | 重新建立连接后重试 |
| `ChannelClosed` | 内部发送通道关闭（writer 已退出） | 是 | 连接已不可用，重建连接 |
| `Terminated` | 对端发送 TERMINATE | 是 | 对端主动关闭，重建连接前检查对端原因 |
| `PartialSubmit { sequence_ids, source }` | 提交中途失败（连接关闭或分片无法入队） | 取决于 `source` | `sequence_ids` 为已入队部分（可能为空）；已入队部分等待终态或按结果未知处理，未入队部分可重发 |
| `ResourceExhausted(String)` | 8-bit UDH 引用号全部占用或处于冷却 | 是 | 退避后重试；不要当作配置错误 |
| `Config(String)` | 配置、字段、编码、分片数、报告字段非法 | 否 | 修正输入，不应原样重试 |

`Error::is_retryable()` 只表示“从错误类别看是否值得重试”，不保证重发安全。`SubmitResp` 结果码由网关定义，需要结合协议文档和业务协议判断。

## 常见问题

### 登录返回 `AuthenticatorMismatch`

客户端默认严格校验 CONNECT_RESP 的 `AuthenticatorISMG`：

- 核对账号、密码是否与网关一致；
- 确认网关使用项目一致的摘要算法（见 [协议兼容性](compatibility.md)）；
- 全零摘要通常说明网关未实现该字段。仅当地址可信或本地 Mock 联调时，才设置 `config.protocol_params.verify_authenticator = false`，不要在生产环境关闭。日志会记录摘要校验失败，但不会输出明文密码或摘要值。

### 登录返回 `Auth(4)` 或 `Auth(5)`

版本不被接受：`4` 表示版本过高，`5` 表示版本过低。CMPP 2.0 必须使用 `CMPP_VERSION_20 = 0x20`；检查 `CmppConfig.version` 是否被修改。Mock 服务端也按同一规则返回版本拒绝码并断开连接。

### 提交后长时间没有 `SubmitResp`

检查：

1. 事件消费任务是否一直运行，是否被阻塞导致事件队列背压或丢弃；
2. `response_timeout`、`retry_count` 是否适合当前网关延迟；
3. 是否收到 `SubmitTimeout` / `SubmitDropped`；缺失终态时结果为未知，不要直接按发送失败重发；
4. 是否被 `window_size` 限流但未意识到 `submit` 正在等待窗口许可。

`SubmitTimeout` 的 `attempts` 是完整写出的尝试次数，网关可能已经受理其中任意一次。

### 事件通道背压或 `events_dropped` 增加

事件消费者处理太慢或没有持续消费，可能触发 `event_backpressure_timeout_ms` / 队列容量限制。将事件消费放入独立 Tokio 任务并及时转发，避免在事件循环里执行长时间阻塞操作；事件丢失时未收到终态的提交结果未知。

### 状态报告解析为 `None` 或字段乱码

- 确认该 DELIVER 的 `registered_delivery == 1` 且 `msg_content` 至少 60 字节；
- 检查 `stat` 是否超过 7 字节、是否为 ASCII，时间字段是否为有效 `YYMMDDhhmm`；注意 `DeliverReport::parse` 只读取固定 60 字节，不校验这些字段；
- 自定义网关可能使用非标准报告格式，需要业务层按原始字节解析；
- 上行短信长短信包含 UDH 时，注意 `decode_msg_content` 只按 6 字节 UDH 剥离，其他格式请先自行解析 UDH，见 [接收 DELIVER 与状态报告](deliver.md)。

### 长短信分片失败或重复

- `Error::Config`：字段超长、非 ASCII、含 NUL、目的地超过 255 或分片超过 255；
- `Error::ResourceExhausted`：8-bit UDH 引用号池暂时耗尽，退避重试；
- `Error::PartialSubmit`：`sequence_ids` 为已入队部分（可能为空），应等待终态事件或按结果未知处理；仅未入队部分适合重发；
- 超时重传和业务重发都可能造成重复短信，需业务侧幂等或人工核对。

### Mock 服务端无法被客户端连接

- `approve` 不会自行校验密码，Mock 的 `approve(None)` 会返回全零 `AuthenticatorISMG`；客户端必须显式设置 `verify_authenticator = false` 才能连接，需要认证时应先调用 `verify_password`；
- 检查客户端账号长度不超过 6 字节、密码非空、版本为 `0x20`；
- 检查服务端是否被对端关闭或返回 `Error::Decode`（首帧必须为 CONNECT，登录后禁止再次 CONNECT）；
- Mock 仅用于测试，不要用于生产网关；其他边界见 [Mock 服务端指南](server.md)。

### 日志与敏感信息

- `CmppConfig` 的 `Debug` 输出会隐藏密码，客户端认证日志不会输出密码或完整认证摘要；业务日志仍需避免打印密码、完整认证摘要和完整手机号/短信正文等敏感信息；
- 客户端日志可能包含账号、主机、端口和连接状态，排查问题时注意脱敏；
- 报告安全漏洞请按 [安全策略](../../SECURITY.md) 私下联系维护者。
