# 支持说明

本项目处于 `0.1.x` 预发布阶段，由维护者按可用时间提供社区支持，不承诺商业 SLA。当前支持的版本、最低 Rust 版本和 CI 覆盖范围见 [README](README.md) 与 [安全策略](SECURITY.md)。

## 获取帮助

- **使用问题与缺陷**：在 GitHub Issues 提交，先搜索已有 Issue。请附上 `cmppprotocol` 版本、Rust 版本、操作系统、最小复现代码或线包（脱敏后），以及已经尝试过的排查步骤。
- **安全漏洞**：不要公开提交 Issue，按 [安全策略](SECURITY.md) 通过 GitHub Security Advisory 私下报告。
- **文档入口**：[用户指南](docs/guide/README.md)、[配置参考](docs/guide/configuration.md)、[错误与故障排查](docs/guide/troubleshooting.md)。
- **变更与版本**：[变更记录](CHANGELOG.md)；版本是否可用以 crates.io 和仓库 Release 为准。

## 支持范围

客户端 `CmppConnection` 按文档提供协议收发和故障处理能力；业务重连、幂等、计费和最终送达判断由使用方实现。`server` 模块和 `verify_authenticator = false` 仅用于测试、Mock 或可信隔离联调，不属于生产支持范围，使用风险见 [安全策略](SECURITY.md)。

提交 Issue 前请移除真实账号、密码、网关地址、手机号和短信正文等敏感信息。
