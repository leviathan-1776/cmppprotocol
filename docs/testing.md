# 测试说明

## 测试分层

仓库测试全部使用本地 in-process Mock 或真实 TCP loopback，不依赖外部网关、真实账号或网络服务。集成测试监听 `127.0.0.1:0`，每个用例使用独立端口。

### 单元测试

单元测试位于 `src/**/*_tests.rs`，与实现同目录分离：

- `codec_tests`：完整帧、半帧、连续多帧和超长长度前缀。
- `config_tests`、`error_tests`：配置范围校验与错误可重试分类。
- `encoding_tests`、`submit_tests`：ASCII/UCS2 编码、长短信切分、代理对保护和 `SubmitOptions` 构造。
- `pdu_tests`：各 PDU 编解码往返、短 body、多目的地和消息标识十六进制。
- `connection/pending_tests`、`heartbeat_tests`：写后计时、响应与重传的身份校验、迟到响应使排队重传失效、窗口许可释放。
- `connection/sequence_tests`、`udh_tests`：序列号退休隔离、手工批量序列号冲突、UDH 租约释放与冷却边界。
- `connection/event_spool_tests`、`connection_state_tests`、`burst_tests`：事件容量、紧急槽和终态槽、背压预算、批量事件深度跟踪、写响应与取消交错。
- `connection/close_tests`、`close_state_tests`：关闭接管、取消等待不取消后台清理、晚到清理恢复完成、worker panic/提前退出监督、总关闭预算和清理超时分类。

这些测试使用显式时间、通道门控或协议确认推进状态，不通过固定 `sleep` 猜测执行顺序。

### 集成测试

| 文件 | 覆盖重点 |
| --- | --- |
| `tests/protocol_vectors.rs` | CONNECT 摘要和固定字节样本；期望摘要由独立脚本按协议输入离线计算，不由被测实现生成 |
| `tests/protocol_boundaries.rs` | 任意拆分点分帧、截断/尾随字节、非法头、未知命令、内嵌计数越界和 8-bit 长度边界 |
| `tests/encoding_contract.rs` | ASCII/UCS2/GBK 显式编码、不可表示字符报错、传统入口 panic 边界、定长字段拒绝非 ASCII/NUL/超长、`Debug` 脱敏 |
| `tests/segmentation_boundaries.rs` | 单条/多条边界、255/256 分片边界、`try_build_short_submit` 错误保留、未知/截断正文解码 |
| `tests/integration.rs` | 客户端登录、提交与状态报告、流水线提交、写批次限制与指标、断线丢弃、部分提交与优雅关闭、错误摘要拒绝、大窗口/阻塞消费者拆连、UDH 耗尽和提交超时尝试计数 |
| `tests/fault_injection.rs` | 响应乱序、丢失响应后的同包重传、重复/迟到响应不重复发布终态、心跳耗尽拆连、阻塞消费者精确丢弃计数 |
| `tests/burst_delivery.rs` | 真实 TCP 批量写入下当前线程与多线程运行时保持帧顺序 |
| `tests/server_mock.rs` | Mock 服务端公开 API：登录批准/拒绝/版本拒绝、客户端与 Mock 的 SUBMIT+状态报告+MO 往返、`MsgIdGenerator` 校验与打包、`DeliverReport::try_encode` 往返和非法字段 |

`tests/server_mock.rs` 是新增 Mock 服务端公开行为的回归入口；修改 `server` 模块时至少保持其编译并通过。示例 `send_sms.rs` 通过 `src/lib.rs` 的 `no_run` 文档块在 doc test 中编译检查；`examples/mock_server.rs` 以及其他示例/基准由 `cargo clippy --all-targets` 和发布包 job 编译检查。文档示例默认不访问真实网关。

## 运行测试

在仓库根目录使用稳定工具链：

```bash
cargo test --locked
cargo test --locked --test server_mock
```

运行单个测试或显示输出时在测试名后过滤或追加相应参数即可；CI 使用完整 `cargo test --locked`。测试覆盖的并发交错依赖 Tokio 当前线程/多线程调度，部分故障用例设置 1 秒级响应超时和整体超时，网络或 CI 特别缓慢时应先检查环境负载，而不是直接增大协议常量掩盖时序问题。

## CI 检查

`.github/workflows/ci.yml` 包含以下 job：

- **check**（Ubuntu 和 Windows）：`cargo check --locked --lib`、`cargo clippy --locked --all-targets -- -D warnings`、`cargo test --locked`、`cargo rustdoc --locked --lib -- -D rustdoc::broken_intra_doc_links`；Ubuntu 额外运行 `cargo fmt --all -- --check`。
- **msrv**：使用 Rust 1.85.0 执行 `cargo check --locked --lib`。
- **coverage**：使用固定版本 `cargo-llvm-cov 0.9.2` 运行库与测试，生成 HTML、LCOV 和摘要并上传 `source-coverage` 构件（保留 14 天）。
- **api**（仅 pull request）：使用 Rust 1.99.0 与固定版本 `cargo-semver-checks 0.51.0` 对比 PR 基线提交的公开 API。
- **package**：执行 `cargo package --locked`，再从解包目录运行 `cargo check --all-targets --locked` 与 `cargo test --locked`，验证发布包可独立构建和测试。

格式化检查目前是阻断项；本地提交前只需格式化自己改动的文件，避免全项目无关格式化。

## 覆盖率口径

CI 的忽略规则排除 `tests/`、`examples/`、`benches/`、`*_tests.rs` 和 `test_support.rs`，只统计生产源码。稳定工具链报告行、区域和函数覆盖，不将其称为分支覆盖率。

首次成功运行后可在 `source-coverage` 构件中查看未覆盖路径并记录基线；当前不设置未经实测的百分比门槛。重点关注：

- 清理接管、响应与重传的竞态分支；
- 心跳/提交超时与迟到响应；
- 序列号退休、UDH 租约和冷却边界；
- 畸形帧、截断 PDU 与非法定长字段；
- Mock 服务端的登录、应答、状态报告和上行短信公开 API。

测试通过不等于生产就绪：仓库没有真实网关兼容性矩阵、线上 TLS 终止、长期稳定性或真实运营商计费验证，部署前仍需结合目标网关做联调和幂等设计。
