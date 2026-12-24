# 配置参考

## `CmppConfig`

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `host` | `String` | 网关主机名或 IP，不能为空 |
| `port` | `i32` | 网关端口，有效范围 1..=65535 |
| `account` | `String` | SP 账号（CONNECT 的 `Source_Addr`），1～6 个 ASCII 字节，不能包含 NUL |
| `password` | `String` | 共享密钥/密码，不能为空；`Debug` 输出替换为 `<redacted>` |
| `version` | `u8` | 仅支持 CMPP 2.0，即 `CMPP_VERSION_20 = 0x20` |
| `protocol_params` | `CmppProtocolParams` | 连接、超时、窗口、事件队列和 TCP 参数 |

常用构造：

```rust
let mut config = CmppConfig::new("127.0.0.1", 7890, "123456", "secret");
config.protocol_params.response_timeout = 30;
```

`CmppConfig::new` 的端口参数类型为 `u16`，会自动设置版本 `0x20` 和默认协议参数。连接前 `connect` 会统一校验所有字段，校验失败返回 `Error::Config`。

## `CmppProtocolParams`

| 字段 | 默认值 | 有效范围/约束 | 说明 |
| --- | --- | --- | --- |
| `heartbeat_interval` | `180` 秒 | `> 0` | 心跳检测间隔 |
| `response_timeout` | `60` 秒 | `> 0` | SUBMIT、心跳及 DELIVER_RESP 的响应超时基准 |
| `retry_count` | `3` | `> 0` | 总尝试次数预算，实际重试 `N - 1` 次 |
| `window_size` | `16` | `1..=16384` | 同时在途的 SUBMIT 数量上限；超过 `256` 时连接会记录 warning |
| `connect_timeout` | `10` 秒 | `> 0` | TCP 建连、CONNECT 写出、CONNECT_RESP 读取各自独立超时 |
| `read_idle_timeout` | `300` 秒 | `> 0` | 读空闲超时 |
| `verify_authenticator` | `true` | 布尔 | 是否校验 CONNECT_RESP 的 `AuthenticatorISMG` |
| `event_backpressure_timeout_ms` | `1000` 毫秒 | `> 0` | 公开事件通道持续背压的等待预算 |
| `event_spool_capacity` | `256` | `1..=16384` | 事件 spool 普通槽位容量；连接内部还会按窗口计算下限，并额外预留 emergency 和 Terminal 槽位各 1 个 |
| `write_batch_max_frames` | `64` | `1..=16384` | 每批最多写出的协议帧数 |
| `write_batch_max_bytes` | `65536`（64 KiB） | `> 0` | 组批字节阈值；最后一帧可能使总量略超阈值，不拆帧 |
| `tcp_nodelay` | `true` | 布尔 | 是否启用 `TCP_NODELAY` |
| `tcp_keepalive_secs` | `Some(60)` | `None` 禁用；启用时 `> 0` 且毫秒值不超过 `u32::MAX` | TCP keepalive 空闲时间 |
| `tcp_keepalive_interval_secs` | `10` | 启用 keepalive 时 `> 0` 且毫秒值不超过 `u32::MAX` | TCP keepalive 探测间隔 |

所有字段都需要通过 `config.protocol_params` 修改，例如：

```rust
use cmppprotocol::CmppProtocolParams;

config.protocol_params = CmppProtocolParams {
    window_size: 32,
    response_timeout: 30,
    retry_count: 2,
    verify_authenticator: true,
    ..CmppProtocolParams::default()
};
```

## 调优建议

- **窗口与吞吐**：稳态在途吞吐受 `window_size / response_timeout` 约束。增大窗口前先确认网关支持；超过 256 时库只记录 warning，不会替网关做兼容限制。窗口过大还会放大事件队列和内存占用。
- **超时与重试**：`response_timeout` 过短会增加无谓重传和重复提交风险；过长会拖慢失败感知。`retry_count` 是总尝试次数，重试沿用原 sequence id，网关可能重复受理。
- **事件消费**：`event_spool_capacity` 和 `event_backpressure_timeout_ms` 不能代替持续消费。消费者长时间阻塞会触发背压，可能丢弃事件并导致未收到终态的提交结果未知；应单独运行事件消费任务并监控 `ConnectionMetrics`。
- **写批次**：默认 64 帧 / 64 KiB 适合大多数场景；延迟敏感或大报文场景可适当调小，高吞吐场景可在确认对端读能力后调大。
- **TCP 参数**：默认启用 `TCP_NODELAY` 和 keepalive；隧道、NAT 或云负载均衡环境可根据中间设备空闲超时调整 keepalive。
- **认证校验**：保持 `verify_authenticator = true`。仅在可信隔离网络或本地 Mock 联调时临时关闭，风险见 [安全策略](../../SECURITY.md)。
- **UDH 冷却**：需要调整长短信 8-bit 引用号冷却时间时使用 `CmppConnection::connect_with_udh_reference_cooldown(config, cooldown)`，冷却范围 1ns..=24h，默认 300 秒。

## Mock 服务端固定参数

`server::ServerConnection` 不复用 `CmppProtocolParams`：接受 CONNECT 的超时固定为 10 秒，心跳间隔固定为 180 秒，主动 `close()` 最多等待 5 秒接收 TERMINATE_RESP（若先收到对端 TERMINATE，应答写出成功后立即返回）。这些固定值面向测试和本地 Mock，生产级网关控制需要业务层自行实现或使用真实网关。
