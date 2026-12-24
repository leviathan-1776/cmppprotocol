# 变更记录

本项目采用 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/) 风格记录用户可见变化，版本号遵循语义化版本。发布状态以 crates.io 和仓库 Release 为准；当前工作区版本为 `0.1.2`，以下 `0.1.2` 条目汇总 `0.1.0` 之后的全部变更。

## 0.1.2

### 新增

- 新增仅用于测试和本地联调的 Mock 服务端模块 `server`：`ServerConnection`、`PendingLogin`、`ServerEvent`、`SubmitRequest`、`Fragment` 和 `MoMessage`。支持 CONNECT 准入/拒绝、SUBMIT 应答、状态报告、上行短信、DELIVER 主动下发、心跳、TERMINATE 关闭以及 8 位/16 位 UDH 拼接信息解析。
- 新增 `MsgIdGenerator`（crate 根重导出），按北京时间、22 位网关编号和 16 位循环序号生成 8 字节消息标识。
- 新增 `DeliverReport::try_encode`，生成固定 60 字节状态报告正文并校验 ASCII/长度/日期字段。
- 新增 `CmppConnection::close_with_timeout`、`CloseError`、`CmppConfig::new` 和 `SubmitOptions::try_build_short_submit`。
- 新增 `encoding::try_encode_content` 的显式 GBK 支持及服务端 GBK 上行短信自动分片；不可表示字符返回 `Error::Config`，不再截断或替换。
- 新增编码边界、固定协议样本、序列号、UDH、心跳、关闭竞态及 Mock 服务端公开 API 集成测试。
- 新增 `examples/mock_server.rs` 可编译示例，以及用户指南、配置参考、协议兼容性、测试与性能说明、安全策略、发布流程和术语表等文档。
- 新增 Linux/Windows 检查、MSRV 检查、生产源码覆盖率、文档链接检查、PR API 对比和发布包验证的 CI 配置。

### 修复

- 定长协议文本字段拒绝超长、非 ASCII 和内嵌 NUL；显式编码拒绝无法无损表示的内容。
- 认证日志不再输出密码或认证摘要，`CmppConfig` 的 `Debug` 输出隐藏密码。
- 关闭等待具有总预算；晚到的清理结果能够恢复为完成状态。
- 清理串行执行并保留待发布终态，防止接管提前封闭事件队列；取消后可恢复进度，最终放弃的事件计入丢弃。
- 后台 worker 异常返回、取消或 panic 会触发连接收口，任务回收记录名称和退出类别。
- 长短信 GBK 分片长度按 `encoding_rs` 实际编码计算（`€` 占 1 字节），并限制最多 255 片。

### 维护与文档

- 提交、心跳、事件准入、关闭及 worker 监督拆分为独立组件；测试代码拆为独立 `*_tests.rs` 文件。
- mock 任务收尾统一传播失败；发送示例按事件完成条件等待，并在关闭后排空消费者。
- 收窄 Tokio 特性并明确 crate 发布文件清单，文档和示例随发布包提供，本地性能数据和 PDF 不随 crate 分发。
- 恢复并完善贡献指南、架构说明、发布流程和安全策略。

### 兼容说明

- 保留既有公开枚举和结构体字段，`close()` 继续返回 `()`。
- 非 `try_*` 编码入口遇到原先可能静默截断的非法输入会 panic；处理外部输入时改用对应 `try_*` 方法。
- `build_short_submit` 仍用 `None` 表示需要分片或配置无效；`try_build_short_submit` 保留错误原因。
- Mock 服务端与 `verify_authenticator = false` 仅用于测试/可信隔离联调，不适用于生产环境；CMPP 2.0 为明文 TCP。
- `CloseError` 标记为 `#[non_exhaustive]`；新增的 Mock 服务端公开类型尚未标记 `#[non_exhaustive]`，后续扩展其字段或变体按不兼容变更处理；0.1.x 优先以新增入口保持兼容。

## 0.1.0

- 初始版本：CMPP 2.0 客户端连接、PDU 编解码、短信编码与长短信分片、事件通道、心跳、超时重传和优雅关闭。
