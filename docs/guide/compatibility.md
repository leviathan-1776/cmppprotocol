# 协议兼容性与实现差异

## 支持范围

本项目实现 CMPP 2.0 的以下命令：

| 命令 | 客户端（SP） | Mock 服务端（ISMG） | 说明 |
| --- | --- | --- | --- |
| `CMPP_CONNECT` / `CMPP_CONNECT_RESP` | 发送 / 接收 | 接收 / 发送 | 登录握手、版本检查、认证摘要 |
| `CMPP_SUBMIT` / `CMPP_SUBMIT_RESP` | 发送 / 接收 | 接收 / 发送 | 短信提交与受理响应 |
| `CMPP_DELIVER` / `CMPP_DELIVER_RESP` | 接收 / 自动应答 | 发送 / 接收 | MO 与状态报告；客户端自动应答 result=0 |
| `CMPP_ACTIVE_TEST` / `CMPP_ACTIVE_TEST_RESP` | 定时发送 / 自动应答 | 自动发送 / 自动应答 | 心跳 |
| `CMPP_TERMINATE` / `CMPP_TERMINATE_RESP` | 主动/被动关闭 | 主动关闭 / 被动应答 | 优雅拆除 |

未支持的协议能力包括：CMPP 3.0、`CMPP_QUERY`、`CMPP_CANCEL` 等其他命令、服务端 TCP 监听和账号体系、跨连接长短信重组、自动重连策略、业务计费和消息幂等。上述能力需要业务层或真实网关提供。

## 认证与连接

- 按 CMPP 2.0 计算 `AuthenticatorSource = MD5(Source_Addr + 9×0x00 + shared_secret + timestamp)`，其中 `timestamp` 是 `MMDDHHMMSS` 打包的 `u32`；`AuthenticatorISMG` 由 `compute_authenticator_ismg` 计算。
- `Connect::new` 使用 UTC 生成 `timestamp`；认证摘要和帧内 timestamp 一致，因此不依赖双方时钟一致，但网关如果校验时间戳新鲜度，需要确认时区差异。
- 客户端默认严格校验收到的 `AuthenticatorISMG`；宽容网关返回全零摘要或自定义实现时，只能在确认可信或 Mock 联调时关闭 `verify_authenticator`。
- 版本仅接受 `0x20`。Mock 服务端拒绝其他版本时：高于 `0x20` 返回 status `4`，低于 `0x20` 返回 status `5`，随后断开连接。
- CMPP 2.0 使用明文 TCP，没有 TLS；协议认证摘要基于 MD5，不是现代密码学 KDF。传输安全必须依赖网络隔离、VPN 或 TLS 隧道等外部手段。

## 编码与长短信

- 高层 `submit` 自动选择 ASCII（纯 ASCII）或 UCS2（其他内容），不会自动选择 GBK；需要 GBK 时使用 `try_encode_content(..., SmsEncoding::Gbk)` 或 Mock 服务端 `send_mo(..., encoding: Gbk)`。
- 单条短信 `Msg_Content` 最多 140 字节；长短信每个分片使用 6 字节 UDH（`05 00 03 <ref> <total> <seq>`），payload 最大 134 字节，最多 255 片；自动分片保留 UTF-16 代理对等字符边界。
- GBK 中 `€` 在 `encoding_rs` 编码下占 1 字节（`0x80`），服务端 GBK 分片长度按该规则计算；ASCII 和 GBK 编码遇到不可表示字符返回 `Error::Config`，不会静默截断或替换。
- 发往网关的长短信仅使用 8 位引用号的 6 字节 UDH；UDH 引用号由进程内跨连接共享池维护占用和冷却，同一重组域全部占用或冷却时返回 `Error::ResourceExhausted`，可使用 `connect_with_udh_reference_cooldown` 调整冷却（默认 300 秒，范围 1ns..=24h）。
- Mock 服务端解析提交请求时支持 8 位和 16 位 UDH 引用号；客户端接收的 `Deliver` 不会自动重组长短信，业务层需自行解析 UDH 并重组。
- `decode_msg_content` 在 `tp_udhi == 1` 时固定剥离 6 字节 UDH；遇到 16 位引用号或其他格式 UDH 时，请业务层先自行剥离 UDH，再以 `tp_udhi = 0` 调用解码，避免错位。详见 [接收 DELIVER 与状态报告](deliver.md)。

## 状态报告与 `Msg_Id`

- 客户端把 `registered_delivery == 1` 且正文至少 60 字节的 DELIVER 作为状态报告解析；`DeliverReport::parse` 读取前 60 字节（`8 + 7 + 10 + 10 + 21 + 4`），忽略多余尾字节。
- `DeliverReport::try_encode()` 输出固定 60 字节；时间字段为 `YYMMDDhhmm`（年份按 2000～2099 解释），`stat` 最多 7 个 ASCII 字节，超长、非 ASCII、NUL 或无效日期返回 `Error::Config`。
- `MsgIdGenerator` 按北京时间（UTC+8）打包月、日、时、分、秒高 26 位，随后 22 位网关编号和 16 位循环序号；`gateway_id` 必须小于 `1 << 22`。同一秒内重启、超过 16 位序号或使用多个独立生成器可能产生重复，业务可自行分配 `msg_id`。
- Mock 服务端 `send_report` 沿用调用方传入的 `msg_id`，并使用传入的 `sp_number`、`service_id` 填充 `Dest_Id`、`Service_Id`（示例按约定传入原提交的 `src_id`、`service_id`）；状态码和报告时机完全由业务层决定。

## 超时、重试与关闭语义

- 客户端 `response_timeout` 用于 SUBMIT/心跳响应超时及 DELIVER_RESP 写入/入队预算，重试沿用原 sequence id；`retry_count` 是总尝试次数（含首次），不是额外重试次数。
- 客户端自动应答入站 `ACTIVE_TEST` 和 `DELIVER`（result=0）；`DELIVER_RESP` 写出失败或超时可能触发连接关闭。
- 客户端 `Event::Deliver` 在 `DELIVER_RESP` 成功写出后才发布；业务不需要也不应该手动再应答 DELIVER，否则会产生重复响应。
- 正常本地关闭时事件流结束；异常拆除发布 `Event::Disconnected(Error)`。`close_with_timeout` 返回成功仅表示本地清理完成，不保证网关确认 TERMINATE 或短信送达。
- Mock 服务端固定使用 10 秒 CONNECT 超时、180 秒心跳间隔和 5 秒 TERMINATE_RESP 等待；`close()` 等待期间若先收到对端 `TERMINATE`，写出 `TERMINATE_RESP` 成功后立即返回 `Ok(())`。不维护窗口、去重、重试或事件队列。

## 生产可用性标识

| 功能 | 状态 | 说明 |
| --- | --- | --- |
| 客户端 `CmppConnection` | 可用于集成，但需业务实现重连和幂等 | 默认严格认证、有界资源、带取消清理 |
| Mock 服务端 `server` | **仅测试/本地联调，不建议用于生产** | 单连接顺序处理，无生产网关所需的防护和持久化 |
| `verify_authenticator = false` | **仅 Mock 或可信隔离联调** | 跳过网关摘要校验，存在认证绕过风险 |
| 明文 TCP | 协议限制 | 必须通过可信网络/VPN/TLS 隧道保护 |
| `encode_content` / `split_content` / `build_submits` | 适合可信输入 | 非法输入会 panic，外部输入请用 `try_*` 或 `submit` |

安全问题报告方式见 [安全策略](../../SECURITY.md)。
