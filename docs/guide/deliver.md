# 接收 DELIVER 与状态报告

网关通过 `CMPP_DELIVER` 向 SP 下发两类消息：上行短信（MO）和状态报告（Report）。客户端收到后会自动以 `result = 0` 应答 `CMPP_DELIVER_RESP`，并在应答帧完整写出后通过 `Event::Deliver(Deliver)` 发布事件；若应答写出或入队失败、超时，可能收不到该事件并触发连接异常。

## 区分状态报告与上行短信

使用 `Deliver::report()` 判断：

```rust,no_run
let Some(report) = deliver.report() else {
    // 上行短信：按 deliver.msg_fmt / tp_udhi 解码 msg_content
    return;
};
println!("msg_id={} stat={} dest={}", report.msg_id_hex(), report.stat, report.dest_terminal_id);
```

- `registered_delivery == 1` 且 `msg_content` 至少 60 字节时，`report()` 返回 `Some(DeliverReport)`；
- 其他 DELIVER 按上行短信处理；
- 状态报告通过 `Deliver` 的 `msg_id` 关联原 `SUBMIT_RESP` 中的消息标识，而不是通过 sequence id 关联。`SubmitResp { sequence_id, msg_id, .. }` 中 sequence id 用于关联提交请求，`msg_id` 用于后续状态报告和业务对账。

## `DeliverReport` 字段

| 字段 | 含义 | 约束 |
| --- | --- | --- |
| `msg_id` | 原 SUBMIT 的 8 字节消息标识 | 8 字节 |
| `stat` | 最终状态，如 `DELIVRD`、`UNDELIV`、`EXPIRED` | 最多 7 个 ASCII 字节，不能包含 NUL |
| `submit_time` | 提交时间，`YYMMDDhhmm` | 10 位数字，必须是有效的日期时间，年份按 2000～2099 解释 |
| `done_time` | 完成时间，`YYMMDDhhmm` | 同上 |
| `dest_terminal_id` | 目标终端号码 | 最多 21 个 ASCII 字节，不能包含 NUL |
| `smsc_sequence` | SMSC 序号 | `u32` |

- `DeliverReport::parse(content)` 在内容不足 60 字节时返回 `None`；内容达到 60 字节时读取前 60 字节，忽略之后的多余字节，不额外校验字段字符或日期有效性。
- `DeliverReport::try_encode()` 生成固定 60 字节正文并校验上述 ASCII、长度和有效日期时间约束；字段非法返回 `Error::Config`。
- 状态报告正文编码为 60 字节是客户端解析器的前提；自定义编码或字段超长会导致 `report()` 无法按预期解析，业务层需保留原始字节处理非标准格式。
- `DeliverReport::msg_id_hex()` 与 `Event::msg_id_hex()` 返回相同格式的小写十六进制字符串。

## 上行短信（MO）

`Event::Deliver` 中的 `Deliver` 保留完整原始字段：`dest_id`、`service_id`、`src_terminal_id`、`msg_fmt`、`tp_udhi`、`registered_delivery` 和 `msg_content`。

解码正文：

- 使用 `decode_msg_content(deliver.msg_fmt, deliver.tp_udhi, &deliver.msg_content)` 处理 ASCII（`0`）、UCS2/UTF-16BE（`8`）和 GBK（`15`）；未知 `msg_fmt` 按 UTF-8 有损解码；
- 当 `tp_udhi == 1` 且 `msg_content` 长度大于 6 时，`decode_msg_content` 直接跳过前 6 字节，不检查这 6 字节是否真的是本项目自动分片使用的 UDH（`05 00 03 <ref> <total> <seq>`）；
- 如果收到的是其他 UDH 格式（例如 16 位引用号 UDH、包含多个信息元素的 UDH，或带 UDH 但正文为空的 6 字节报文），请不要直接依赖该剥离逻辑：先自行解析并剥离 UDH，再将 `tp_udhi` 传 `0` 调用 `decode_msg_content`，否则可能残留或误删正文首字节；
- ASCII 遇非法 UTF-8 或 UCS2 遇奇数字节/破坏的代理项时采用有损解码；GBK 解码对非法字节序列也会替换，需要严格校验时可先检查原始字节。

客户端不会自动重组长短信，也不会对重复推送去重。长短信的每个分片作为独立 DELIVER 事件到达，业务层应根据 UDH 中的参考号、总片数和片号、来源号码及业务时间去重和重组；重连后网关可能再次推送未确认消息，处理应保持幂等。

## 状态报告缺失与结果判断

- `SUBMIT_RESP` 的 `result == 0` 仅表示网关已受理提交，不代表终端已收到短信；
- 状态报告可能缺失、延迟或重连后重复推送；业务应设置等待预算并明确“结果未知”状态，不要仅凭本地超时认定发送失败；
- `stat` 字符串和结果码的取值由网关定义，标准值可参考 CMPP 2.0 规范，Mock 场景可用 `DELIVRD`、`UNDELIV`、`ERR:01` 等；
- 如需按报告时间做业务判断，注意 `submit_time` / `done_time` 的字段仅包含 `YYMMDDhhmm`，没有显式时区；Mock 示例按北京时间生成。

Mock 服务端生成状态报告的调用方式见 [Mock 服务端指南](server.md)。
