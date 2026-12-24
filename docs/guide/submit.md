# 短信提交与编码

## `SubmitOptions`

使用 `SubmitOptions::new(service_id, msg_src, src_id, dest)` 创建必填路由字段，其余字段使用 CMPP 2.0 常用默认值：

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `service_id` | 无 | 业务代码，最多 10 字节 |
| `msg_src` | 无 | 消息源（SP 账号），最多 6 字节 |
| `src_id` | 无 | 源地址/接入号，最多 21 字节 |
| `dest_terminal_ids` | 必填单个号码 | 目的终端号码列表，最多 255 个 |
| `registered_delivery` | `1` | 是否请求状态报告 |
| `msg_level` | `0` | 消息优先级 |
| `fee_user_type` | `2` | 计费用户类型 |
| `fee_terminal_id` | 空 | 计费终端号码，最多 21 字节 |
| `fee_type` | `"01"` | 计费类型 |
| `fee_code` | `"000000"` | 计费代码，最多 6 字节 |
| `tp_pid` | `0` | GSM TP-PID |
| `valid_time` | 空 | 有效期，最多 17 字节 |
| `at_time` | 空 | 定时发送时间，最多 17 字节 |

可通过字段直接赋值或使用 `dest_terminal_ids`、`registered_delivery`、`msg_level`、`fee` 等 builder 方法修改。所有定长文本字段按字节长度校验，必须为 ASCII 且不能包含 NUL；非 ASCII 字符或超长字段会返回 `Error::Config`。

构造 PDU 时：

- `try_build_submits(content)` / `try_build_short_submit(content)` 返回 `Result`，配置无效或无法编码时保留具体错误；
- `build_submits(content)` 在配置无效或超过分片限制时 panic；`build_short_submit(content)` 将配置无效与需要分片都表示为 `None`。处理外部输入时优先使用 `try_*` 入口；
- `submit(&options, content, None)` 由连接按内容自动编码和分片，返回各分片的 sequence id；需要指定长短信起始序列号时传入 `Some(base_sequence_id)`。

## 自动编码与长短信分片

连接的高层 `submit` 路径按以下规则选择字符集：

- 纯 ASCII 内容使用 ASCII（`Msg_Fmt = 0`），每个字符 1 字节；
- 其他内容使用 UCS2 / UTF-16BE（`Msg_Fmt = 8`），可无损表示全部 Unicode 字符，包括代理对和 emoji；
- 单条未分片短信的 `Msg_Content` 最多 140 字节；超过后拆分为多个分片，每个分片添加 6 字节 UDH（`05 00 03 <ref> <total> <seq>`），payload 最大 134 字节；
- UDH 总片数和片号使用 8 位字段，最多 255 片；超过时返回 `Error::Config`（`split_content` / `build_submits` 等非 `try_*` 入口会 panic）；
- 字符边界始终被保留，不会把 UTF-16 代理对或 UTF-8 字符拆开；
- 长短信每个分片独立占用发送窗口并分别收到 `SUBMIT_RESP` / 超时事件；同一长短信的各分片使用相同的 UDH 引用号。

自动分片不会选择 GBK。需要 GBK 编码时，可以使用 `encoding::try_encode_content(content, SmsEncoding::Gbk)` 进行无损编码，或使用 Mock 服务端的 `send_mo(..., encoding: Gbk)`；GBK 无法表示的字符会返回 `Error::Config`，不会静默替换。`€` 在 `encoding_rs` 的 GBK 编码中占 1 字节，服务端 GBK 分片长度按该规则计算。高层 `submit` 目前不会发送 GBK 格式的 SUBMIT。

其他编码入口：

- `encoding::try_encode_content`：按指定字符集编码完整内容，不拆分；ASCII/GBK 不可表示时返回 `Error::Config`。
- `encoding::encode_content`：旧接口，不可表示时 panic。
- `encoding::try_split_content` / `encoding::split_content`：按自动编码规则拆分并返回 `SmsSegment` 列表；`split_content` 在超过 255 片时 panic。

## 提交窗口、超时与重传

`CmppConnection::submit` 是非阻塞提交：只有发送窗口已满时才等待许可。窗口大小由 `window_size` 控制；长短信的每个分片各占一个名额。SUBMIT 的响应超时由 `response_timeout` 控制，自动重传重试总次数由 `retry_count` 控制（`retry_count = 3` 表示首次尝试加 2 次重试，沿用相同 sequence id）。

超时事件 `Event::SubmitTimeout { attempts, .. }` 中的 `attempts` 是完整写出的尝试次数，不代表网关未收到；重试可能产生重复短信，调用方应结合业务幂等和实际网关行为决定是否重发整条短信。

返回的 `sequence_id` 用于关联事件：

- `Event::SubmitResp { sequence_id, msg_id, result }`：收到网关响应；
- `Event::SubmitTimeout { sequence_id, attempts }`：重试预算耗尽；
- `Event::SubmitDropped { sequence_id }`：连接拆除前未收到响应。

`msg_id` 与状态报告的关联见 [接收 DELIVER 与状态报告](deliver.md)；`sequence_id` 与 `msg_id` 的区别见 [术语表](../../GLOSSARY.md)。

## UDH 引用号与重复风险

- 自动长短信的 8-bit UDH 引用号从进程启动时的随机起点滚动选择，并由进程内跨连接共享的引用号池维护占用和冷却；引用号在分片终结前保持占用，实际写出后释放时进入冷却期，避免刚上线的长短信引用号立刻复用。
- 同一实际 `Src_Id + Dest_Terminal_Id` 重组域（多目的地时需同时检查全部相关目的地）的 8-bit 引用号数量有限；全部占用或处于冷却中时，`submit` 立即返回 `Error::ResourceExhausted`，应按业务策略退避后重试，不能视为配置错误。
- `connect_with_udh_reference_cooldown` 可以调整冷却时间；默认 300 秒，允许 1ns..=24h。
- 该共享池只协调同一个进程内的连接；多进程、多实例部署或网关侧的长短信重组仍可能存在迟到分片碰撞和重复，业务层仍需考虑幂等与去重。

## 错误与幂等建议

- 配置、定长字段、编码或分片数非法返回 `Error::Config`，应修正输入而不是重试；
- 窗口满时 `submit` 等待许可；连接关闭或发送队列关闭会返回 `Error::Closed`、`Error::ChannelClosed` 或 `Error::PartialSubmit`；
- `Error::PartialSubmit` 的 `sequence_ids` 是已经入队的部分（首个分片就失败时可能为空），已入队部分应等待终态或按结果未知处理，未入队部分才适合按配置重发；
- 业务重启、断线重连和超时重发都可能造成重复短信，需要业务侧以消息唯一键、下游幂等或人工核对控制风险；
- 更多错误分类见 [错误与故障排查](troubleshooting.md)。
