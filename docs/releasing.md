# 发布流程

## 支持范围

当前工作区版本为 `0.1.2`，最低 Rust 版本（MSRV）为 1.85.0；CI 在 Linux 和 Windows 上检查。版本是否已经发布以 crates.io、git tag 和仓库 Release 为准，工作区版本号不代表发布状态。

## 发布前检查

1. 确认待发布改动已整理入版本控制且工作区干净；更新 `Cargo.toml` 版本，将 [变更记录](../CHANGELOG.md) 中对应条目的发布状态补充为最终结果，并为不兼容或行为变化提供迁移说明。
2. 确认 CI 的格式、Clippy、测试、MSRV、rustdoc 链接、覆盖率、API 对比和发布包检查全部成功；检查覆盖率构件中核心模块的未覆盖路径。测试与静态检查说明见 [测试说明](testing.md)。
3. 对照上一发布版本检查公开 API。PR 的 API job 对照目标分支基线；发布前还应对照上一发布 tag，避免多次 PR 累积破坏兼容性。
4. 检查发布清单：`Cargo.toml` 的 `include` 应包含源码、测试、基准、示例、`README.md`、`CHANGELOG.md`、`CONTRIBUTING.md`、`SECURITY.md`、`SUPPORT.md`、`GLOSSARY.md`、`LICENSE`、`docs/architecture.md`、`docs/releasing.md`、`docs/testing.md`、`docs/performance.md` 和 `docs/guide/**`。本地性能数据、分析文档和 CMPP 规范 PDF 不随 crate 分发；仓库根目录的 `CMPP-2.0.pdf` 由版本控制保留，`.gitignore` 只忽略 PDF 副本。

```bash
cargo package --list --locked
cargo package --locked
```

`cargo package` 会校验压缩包可以独立构建。CI 还会从解包后的 `target/package/<名称>-<版本>/` 运行 `cargo check --all-targets --locked` 和 `cargo test --locked`，验证发布包没有依赖仓库外的辅助文件。

## API 对比

API job 使用 Rust 1.99.0 与固定版本 `cargo-semver-checks 0.51.0` 配对，独立于库的最低支持版本。更新工具时同时核对其支持的 rustdoc 格式；[工具文档](https://github.com/obi1kenobi/cargo-semver-checks/tree/v0.51.0#readme) 说明了基线选择和支持范围。

```bash
cargo +1.99.0 semver-checks --baseline-rev <上一发布tag>
```

静态 API 检查不能证明错误语义、关闭时序或重试行为兼容，这些需要维护者结合测试和变更记录审查。新增错误变体、改变公开字段、补加 `non_exhaustive` 或调整错误返回类别，都应按 [兼容策略](../README.md#api-兼容策略) 处理。

下一不兼容版本可以评估 `Connect(String)` 保留原始 I/O 错误链、以及配置和解码错误的结构化分类。0.1.x 保留现有变体及构造方式，本轮不通过替换错误类别隐式改变调用方行为。

## 发布步骤

维护者完成检查后手动执行发布；当前 CI 只做检查，不持有发布凭证，也不自动发布。

1. 将 `Cargo.toml` 中的版本与 `CHANGELOG.md` 对应条目保持一致；候选版本验证通过后创建并推送版本 tag，例如 `v0.1.2`。tag 应指向通过全部检查的同一个提交。
2. 在干净、已检出该 tag 的工作区执行 `cargo publish --locked`，核对 crates.io 上的版本、发布文件和文档构建结果。
3. 在仓库 Release 中填写与 [变更记录](../CHANGELOG.md) 一致的发布说明，列出版本范围、MSRV、重要兼容变化和生产使用边界（Mock 服务端、`verify_authenticator = false`、明文 TCP）。不要只粘贴提交列表。
4. 核对 docs.rs 页面、README 链接、示例和发布包内容；如发现发布包缺失或有误，按 crates.io 规则撤销并发布新的补丁版本，不覆盖已发布版本。

## 安全补丁发布

收到漏洞报告后按 [安全策略](../SECURITY.md) 私下确认和修复，避免在修复发布前公开细节。补丁发布应：

- 在 `CHANGELOG.md` 中单独列出安全修复及受影响版本，避免泄露未公开的利用细节；
- 针对受影响的 `0.1.x` 版本完成测试与回归检查，并发布新的补丁版本；
- 发布后更新 GitHub Security Advisory，说明修复版本和缓解建议，再决定是否公开更多技术细节。
