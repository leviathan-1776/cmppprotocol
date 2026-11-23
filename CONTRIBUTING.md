# 贡献指南

项目实现 CMPP 2.0 客户端、PDU 编解码和短信分片。业务层重连、幂等与计费由使用方负责。

## 开发环境与检查

库的最低 Rust 版本为 1.85.0；日常检查使用 stable。CI 覆盖 Linux 和 Windows，测试使用本地 mock ISMG，不需要真实网关账号。

```bash
cargo fmt --all -- --check
cargo check --locked --lib
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo +1.85.0 check --locked --lib
cargo rustdoc --locked --lib -- -D rustdoc::broken_intra_doc_links
```

提交前只格式化改动涉及的文件。请在 PR 中写明问题、行为变化、实际完成的验证以及未完成验证的原因。提交信息采用 `type(scope): 简体中文说明`，例如 `fix(connection): 保留取消清理时未发布的终态`。

## 修改边界

- 协议状态迁移放在所属组件内；锁序和取消安全约束见 [架构说明](docs/architecture.md)。
- 修复竞态时使用 channel、门控或显式时间控制交错，不通过固定 sleep 猜测执行顺序。
- 单元测试放在同目录的 `*_tests.rs`；公开行为和 mock 网关用例放在 `tests/`。
- mock 任务必须等待并传播失败。主动取消只接受 `JoinError::is_cancelled()`，不能忽略 panic。
- 线包样本应说明字段来源与生成方式；期望值不通过被测编码器临时生成。
- 修改公开类型时遵循 [API 兼容策略](README.md#api-兼容策略)，并检查 PR 中的 API 对比结果。

## 覆盖率

CI 使用 `cargo-llvm-cov` 生成 `source-coverage` 构件，包含 HTML、LCOV 和摘要。生产文件与测试文件分开统计：排除 `tests/`、`examples/`、`benches/`、`*_tests.rs` 和 `test_support.rs`。

首次成功运行后记录生产模块的行、区域和函数覆盖基线；后续 PR 说明核心模块的覆盖变化及新增场景。当前不填写未经实测的百分比，也不将行覆盖率视为并发交错或分支覆盖率。重点检查清理接管、响应与重传竞争、资源释放及畸形线包分支。

## 文档与发布

[发送示例](examples/send_sms.rs) 同时作为库文档示例编译；修改使用方式时更新这一份源码。维护者按照 [发布流程](docs/releasing.md) 检查发布包和变更记录。

本地性能数据继续保存在忽略的 `docs/performance-data/`，新本地分析报告可放入 `docs/local-performance/`。既有本地报告保留原路径与忽略规则；架构、使用与贡献文档正常入库。
