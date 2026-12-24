# 用户指南

本目录按使用场景组织 CMPP 2.0 客户端、Mock 服务端和相关协议行为说明。建议先阅读 [README](../../README.md) 的快速开始，再按需查阅以下文档：

| 文档 | 适用场景 |
| --- | --- |
| [客户端指南](client.md) | 连接、登录、事件消费、超时重传、关闭和运行指标 |
| [短信提交与编码](submit.md) | `SubmitOptions`、ASCII/UCS2/GBK、长短信分片、UDH 与重试 |
| [接收 DELIVER 与状态报告](deliver.md) | 区分 MO 与状态报告、`DeliverReport`、长短信重组与幂等 |
| [配置参考](configuration.md) | `CmppConfig`、`CmppProtocolParams` 默认值、约束和调优 |
| [Mock 服务端指南](server.md) | `ServerConnection`、登录准入、`respond`、`send_report`、`send_mo`、`MsgIdGenerator`（仅测试用途） |
| [协议兼容性与实现差异](compatibility.md) | 支持命令矩阵、编码/UDH/摘要/报告差异、生产可用性标识 |
| [错误与故障排查](troubleshooting.md) | 错误变体、可重试性、常见问题排查 |

## 相关文档

- [架构说明](../architecture.md)：连接状态机、组件职责、锁序和关闭取消
- [测试说明](../testing.md)：单元测试、集成测试、故障注入、覆盖率和 CI
- [性能与基准](../performance.md)：Criterion 基准、`loadtest` 示例和测量注意事项
- [贡献指南](../../CONTRIBUTING.md) · [安全策略](../../SECURITY.md) · [变更记录](../../CHANGELOG.md) · [发布流程](../releasing.md) · [术语表](../../GLOSSARY.md)

## 生产使用提示

- 客户端连接不自动重连，业务层负责重连、幂等和超时重发策略；
- Mock 服务端（`server` 模块）仅用于测试与本地联调，不建议用于生产环境；
- `verify_authenticator = false` 仅用于 Mock 或可信隔离联调，生产保留默认校验；
- CMPP 2.0 使用明文 TCP，必须通过可信网络、VPN 或 TLS 隧道保护。
