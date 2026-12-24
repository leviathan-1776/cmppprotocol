# 性能与基准

本页说明仓库内的基准和压测入口。性能结果受 CPU、编译 profile、Tokio 运行时、内核、是否启用 TCP_NODELAY、消息大小、目的号码数量、消费者速度和 Mock 网关实现影响，跨机器比较前应固定这些条件并多次重复；不要把某次结果当作生产容量承诺。

## Criterion 微基准

`benches/protocol.rs` 使用 Criterion 7，覆盖：

- `msg_id_hex`：消息标识转十六进制；
- `pdu_encode_submit_1dest` / `pdu_encode_submit_10dest`：SUBMIT 编码（1 个和 10 个目的地）；
- `pdu_decode_submit_1dest`：SUBMIT 解码；
- `codec_decode_two_frames`：同一缓冲中的连续两帧解码；
- `split_short_ascii` / `split_long_ucs2_8seg`：短 ASCII 与 500 个中文字符（8 段 UCS2）的拆分。

```bash
cargo bench --bench protocol
cargo bench --bench protocol -- --warm-up-time 1 --measurement-time 2
```

第二条命令用于快速检查，数值只适合同机粗筛。修改 PDU 字段、编码器、分片器或 `msg_id_hex` 后对比同一环境的基线结果，并结合测试确认语义未变。

## 文本解码微基准

`benches/decode_content.rs` 是独立 harness，不依赖 Criterion，输出 CSV：

```text
sample,iterations,ns_per_call,allocations_per_call,bytes_per_call
```

覆盖空内容、短/长 ASCII（UCS2 模式输入）、短/长中文、emoji、混合内容、不成对代理项、带 6 字节 UDH 的中文、奇数字节和仅 UDH 等样本。分配统计通过本地计数分配器获取，分配轮次与计时轮次分离。

```bash
cargo bench --bench decode_content -- 500000
```

参数为每个样本的迭代次数（默认 `500000`）。该报告展示单次调用耗时与分配情况，不包含网络 I/O 或连接调度。

## 端到端压测示例

`examples/loadtest.rs` 启动进程内 Mock ISMG 和可配置并发提交者，使用真实 TCP 与 `CmppConnection` 测量稳态吞吐、延迟、写入批次、事件深度、重传/丢弃和交付 acknowledgements：

```bash
cargo run --release --example loadtest -- duration=10 window=64 delay_ms=50 parallel=8 dest_count=1
```

### 常用参数

未在命令行给出的参数使用以下默认值：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `duration` | `10` | 稳态持续时间（秒），另加 60 秒外部超时预算 |
| `window` | `64` | 连接发送窗口大小 |
| `delay_ms` | `50` | Mock 网关模拟的 SUBMIT 响应延迟；稳态理论上限约为 `window / delay` |
| `parallel` | `8` | 并发提交调用数；`0` 可仅压 DELIVER 链路 |
| `dest_count` | `1` | 单个 SUBMIT 携带的目的号码数量 |
| `long` | `0` | `1` 时发送 500 个中文字符（8 段 UCS2）长短信 |
| `connections` | `1` | 并发连接数（1..=128） |
| `deliver_window` | `0` | 非零时启用 DELIVER 窗口压测 |
| `alloc` | `0` | `1` 时统计整个进程的成功分配/重分配请求；包含 Mock 网关和统计器，必须与吞吐轮次分开看 |
| `server_nodelay` | `1` | Mock 网关是否启用 `TCP_NODELAY` |
| `batch_frames` | `64` | 客户端每批最多写出的帧数 |
| `batch_bytes` | `65536` | 客户端组批字节阈值 |
| `spool_capacity` | `256` | 客户端事件 spool 容量 |
| `event_timeout_ms` | `1000` | 客户端公开事件通道背压预算（毫秒） |
| `event_batch` | `1` | 压测消费者每批取事件数量（1..=256），只调整压测消费者 |
| `udh_cooldown_ms` | 未指定 | 覆盖长短信 UDH 引用冷却时间（协议库默认 300 秒） |

`mode=isolated` 会进入 `examples/support/isolated_loadtest.rs` 的 v2 场景模式，使用独立网关进程、同连接预热、窗口/排空阶段以及 `LATENCY`/`RESOURCE`/`GATEWAY`/`RESULT_V2`/`PROCESS`/`COMPLETE` 等 schema=2 输出；其参数和报告格式以源文件顶部注释及各输出字段为准，适合对客户端与网关做隔离测量。

### 输出与健康条件

标准模式同时打印每个连接的提交/响应/超时/丢弃、抽样延迟、`submit()` 最长窗口阻塞、`ConnectionMetrics`（重传、超时、丢弃事件、在途数、写批次/平均批大小、事件峰值）以及：

- `CONSUMER event_batch=... batches=...`：消费者批次数；
- `DELIVER_LATENCY samples=... p50_us=... p95_us=... p99_us=...`；
- `RESULT ... segments=... responses=... submit_rate=... deliver_sent=... deliver_acked=... delivers=... deliver_rate=... retries=... loss_signals=... timeouts=... closed=... exhausted=... latency_samples=... allocations=... allocated_bytes=...`。

示例在结束时会断言：`segments == responses`，`loss_signals/timeouts/closed` 均为 0，且 `deliver_sent == deliver_acked == delivers`；不满足即视为不健康运行并失败。连接在测试期间提前关闭或 UDH 引用池耗尽的轮次不能当作稳态吞吐，应调整 `window`、`delay_ms`、`event_timeout_ms`、消费者速度或 `udh_cooldown_ms` 后重测。

事件消费者必须跟上响应速率；`events_dropped=0` 本身不表示连接未提前关闭，需同时查看 `closed`、`timeouts` 和 stderr 日志。`alloc=1` 的计数包含测试网关和统计侧，只用于同环境对比分配趋势。

## 本地报告与数据

性能分析过程中产生的数据和临时报告保存在被 `.gitignore` 忽略的位置，不提交到版本库：

- `docs/performance-data/`、`docs/performance-candidates/`、`docs/local-performance/`；
- `docs/performance-*.md`、`docs/*-optimization*.md`、`docs/isolated-loadtest.md`、`docs/code-analysis.md`；
- `*.pdf`（包括重复的 `docs/CMPP-2.0.pdf`；根目录已跟踪的 `CMPP-2.0.pdf` 保留）。

架构、用户指南、测试、性能与发布说明等长期文档正常入库并随 crate 发布；本地报告和 PDF 不随发布包分发。
