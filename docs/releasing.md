# 发布流程

## 支持范围

当前版本为 `0.1.0`，最低 Rust 版本为 1.85.0；CI 配置验证 Linux 和 Windows。版本是否已经发布以 crates.io 和仓库 Release 为准，工作区版本号不代表发布状态。

## 发布前检查

1. 将待发布改动整理入版本控制，确认工作区干净，更新 `Cargo.toml` 版本和 `CHANGELOG.md`，为行为变化提供迁移说明。
2. 确认 CI 的格式、Clippy、测试、MSRV、文档与发布包检查全部成功；检查覆盖率构件中核心模块的未覆盖路径。
3. 对照上一发布版本检查公开 API。PR 的 API job 对照目标分支基线；发布前还应对照上一发布 tag，避免多次 PR 累积破坏兼容性。
4. 检查发布清单，确认必需源码、单元测试文件、集成测试和文档共用的发送示例均已包含。分析脚本和本地性能数据不在 crate 发布清单内。

```bash
cargo package --list --locked
cargo package --locked
```

`cargo package` 会校验压缩包可以独立构建。CI 还会从解包后的 `target/package/<名称>-<版本>/` 运行测试，验证发布包没有依赖仓库外的辅助文件。

## API 对比

API job 使用 Rust 1.99.0 与固定版本 `cargo-semver-checks 0.51.0` 配对，独立于库的最低支持版本。更新工具时同时核对其支持的 rustdoc 格式；[工具文档](https://github.com/obi1kenobi/cargo-semver-checks/tree/v0.51.0#readme) 说明了基线选择和支持范围。

```bash
cargo +1.99.0 semver-checks --baseline-rev <上一发布tag>
```

静态 API 检查不能证明错误语义、关闭时序或重试行为兼容，这些需要维护者结合测试和变更记录审查。新增错误变体、改变公开字段、补加 `non_exhaustive` 或调整错误返回类别，都应按 [兼容策略](../README.md#api-兼容策略) 处理。

下一不兼容版本可以评估 `Connect(String)` 保留原始 I/O 错误链、以及配置和解码错误的结构化分类。0.1.x 保留现有变体及构造方式，本轮不通过替换错误类别隐式改变调用方行为。

## 发布

维护者完成检查后手动执行 crates.io 发布、创建版本 tag 和 Release，并核对发布页面的文档与仓库链接。当前 CI 只做检查，不持有发布凭证，也不自动发布。Release 内容应对应最终变更记录和已成功完成的验证。
