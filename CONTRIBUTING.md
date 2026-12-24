# 贡献指南

项目实现 CMPP 2.0 客户端、Mock 服务端、PDU 编解码和短信分片。业务层重连、幂等与计费由使用方负责。提交变更前请先阅读 [架构说明](docs/architecture.md)、[用户指南](docs/guide/README.md) 和 [API 兼容策略](README.md#api-兼容策略)。

## 开发环境与检查

库的最低 Rust 版本（MSRV）为 **1.85.0**；日常检查使用 stable，CI 覆盖 Linux 和 Windows。测试使用本地 in-process Mock ISMG，不需要真实网关账号。

```bash
cargo fmt --all -- --check
cargo check --locked --lib
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo +1.85.0 check --locked --lib
cargo rustdoc --locked --lib -- -D rustdoc::broken_intra_doc_links
cargo package --list --locked
```

提交前只格式化改动涉及的文件，不要对全项目做无关格式化。请在 PR 中写明问题、行为变化、实际完成的验证以及未完成验证的原因。提交信息采用 `type(scope): 简体中文说明`，例如 `fix(connection): 保留取消清理时未发布的终态`。

## 修改边界

- 协议状态迁移放在所属组件内；锁序和取消安全约束见 [架构说明](docs/architecture.md)。
- 修复竞态时使用 channel、门控或显式时间控制交错，不通过固定 sleep 猜测执行顺序。
- 单元测试放在同目录的 `*_tests.rs`；公开行为和 Mock 网关用例放在 `tests/`；新增 Mock 服务端公开 API 测试见 `tests/server_mock.rs`。
- mock 任务必须等待并传播失败。主动取消只接受 `JoinError::is_cancelled()`，不能忽略 panic。
- 线包样本应说明字段来源与生成方式；期望值不通过被测编码器临时生成。
- 修改公开类型时遵循 [API 兼容策略](README.md#api-兼容策略)，并检查 PR 中的 API 对比结果。新增可扩展类型应从首次公开时使用 `#[non_exhaustive]`。
- 新增或修改示例时确保 `cargo clippy --all-targets` 能编译检查；能在文档中运行的示例优先放在 `examples/` 并由文档链接引用。
- 新增或修改文档时同步检查相对链接，并更新 [变更记录](CHANGELOG.md) 的对应条目。
- Mock 服务端和 `verify_authenticator = false` 是测试/联调功能，不得在文档中宣传为生产可用，也不要默认开启不安全配置。

## 测试与覆盖率

测试组织、故障注入和 CI 说明见 [测试说明](docs/testing.md)，基准与压测方法见 [性能与基准](docs/performance.md)。

CI 使用固定版本 `cargo-llvm-cov` 生成 `source-coverage` 构件，包含 HTML、LCOV 和摘要。生产文件与测试文件分开统计：排除 `tests/`、`examples/`、`benches/`、`*_tests.rs` 和 `test_support.rs`。

首次成功运行后记录生产模块的行、区域和函数覆盖基线；后续 PR 说明核心模块的覆盖变化及新增场景。当前不填写未经实测的百分比，也不将行覆盖率视为并发交错或分支覆盖率。重点检查清理接管、响应与重传竞争、资源释放及畸形线包分支。

## 文档与示例

- [发送示例](examples/send_sms.rs) 同时作为库文档示例编译；修改使用方式时更新这一份源码。
- [Mock 服务端示例](examples/mock_server.rs) 用于本地联调和文档引用，禁止作为生产服务部署。
- 用户指南位于 [docs/guide](docs/guide/README.md)，架构与设计边界说明位于 [docs/architecture.md](docs/architecture.md)。
- 维护者按照 [发布流程](docs/releasing.md) 检查发布包和变更记录。

本地性能数据继续保存在被忽略的目录（如 `docs/performance-data/`、`docs/local-performance/` 和 `docs/performance-*.md`），不要提交到版本库；架构、使用、测试与贡献文档正常入库。

## 安全问题

请勿在公开 Issue 中披露安全漏洞；报告方式和支持范围见 [安全策略](SECURITY.md)。

## 许可证

提交贡献即表示同意以 [MIT License](LICENSE) 许可该贡献。
