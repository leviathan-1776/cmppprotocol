# 连接状态与组件边界

## Mock 服务端

服务端只处理单条 CMPP 2.0 连接。业务层负责 TCP 监听、账号查询和模拟结果，每个连接可独立运行在一个 Tokio 任务中。协议库不启动后台任务。

1. `ServerConnection::accept(stream)` 在 10 秒内读取 CONNECT，检查版本并保留已读的后续报文。业务层可调用 `verify_password(password)` 比对摘要，再决定调用 `approve(Some(password))` 或 `reject(status)`。免认证的 Mock 服务可直接调用 `approve(None)`，响应中的 AuthenticatorISMG 为全零，联调客户端需设置 `config.protocol_params.verify_authenticator = false`。
2. `next_event()` 顺序读取报文，返回 SUBMIT 或 DELIVER_RESP。收到 SUBMIT 后由业务层调用 `respond`，协议库沿用请求序列号。长短信按片返回，支持解析 8 位和 16 位 UDH 引用号。
3. `send_report`、`send_mo` 和 `send_deliver` 直接写出报文。调用方可用返回的序列号关联响应。模拟成功率、状态报告内容及发送时机由业务层决定。
4. 等待读取期间自动应答 ACTIVE_TEST，连续 180 秒未读到报文会发起心跳。收到 TERMINATE 后应答并返回 `None`。主动 `close()` 发送 TERMINATE，最多等待 5 秒接收应答。

同一连接内一次执行一个操作，不维护去重缓存、事件队列、在途窗口或重试任务。下文的并发、重试和关闭机制仅适用于客户端。

## 客户端组件职责

| 组件 | 拥有的状态与职责 |
| --- | --- |
| `codec` / `pdu` | 字节流分帧、字段边界校验、PDU 编解码 |
| `encoding` / `submit` | 字符编码、分片计划和 SUBMIT 构造 |
| `connection` | 建连、公开发送接口、I/O 与定时调度 |
| `connection/pending` | SUBMIT attempt 状态、窗口许可和序列号租约 |
| `connection/heartbeat` | 单个在途心跳及其排队、写出、响应和重传状态 |
| `connection/event_spool` | 事件准入、工单、容量与投递计数；不依赖连接状态 |
| `connection/event_routing` | 将 reader 等待和队列背压接入连接关闭流程 |
| `connection/close` | 关闭驱动、任务回收、串行且可恢复的清理进度 |
| `connection/worker` | 具名 worker 的退出监督及 JoinError 分类 |
| `connection/sequence` / `udh` | 序列号隔离、长短信引用租约与冷却 |

I/O 任务仍通过 `Inner` 连接组件。修改状态机时优先通过组件方法操作，不重新暴露底层容器或把状态判断复制回任务中。

## 状态和锁序

连接阶段单向迁移：`Open → Closing → Closed`，异常也可以由 `Open` 直接进入 `Closed`。`is_closed()` 在不再接收新提交时返回 true，不等价于资源已经回收。

SUBMIT 状态为 `Queued → Writing → AwaitingResponse`。写入尚未收尾时收到响应则进入 `RespondedWhileWriting`：响应事件由 reader 发布，窗口许可等到写入收尾再释放。重传必须重新核对 submission 和 attempt 身份，迟到响应可使排队中的重传失效。

心跳同样从完整写出开始计算响应超时，但只允许一个在途请求。响应、过期处理和重传都由心跳组件校验身份，旧扫描结果不能修改新状态。

需要同时持有的锁按 pending → submit admission 获取。同步锁的临界区不跨 await；组件的入队回调只使用已经取得的通道许可。关闭清理使用异步 Mutex 串行执行，允许在锁内等待事件投递，这是显式的流程所有权。

## 关闭与取消

`finish` 先封闭提交准入，再安排清理。清理从 pending 取走的序列号保存在连接拥有的共享进度中；投递成功后同步更新进度。执行者取消时锁释放、进度保留，接管者继续处理相同状态和原有投递时限。

事件投递完成或已明确计入丢弃后才封闭 spool，并发布 cleanup 完成。`Complete` 同时要求 worker 已回收和 cleanup 已完成；等待超时不撤销后台清理，`Incomplete` 可以在后续清理完成后恢复。

`close_with_timeout` 成功后 dispatcher 仍可能正在向消费者排空已准入事件。调用方应持续消费并等待消费任务结束。异常断开发布 `Disconnected`；正常本地关闭通过事件通道结束表示。

worker 在预期关闭前异常退出时触发连接收口；JoinHandle 由关闭流程按引用等待，取消等待不会丢掉回收句柄。panic 保留日志中的任务名称，同时以现有 `Error::Io` 传达连接终止，保持公开枚举兼容。

## 修改后的验证重点

- 清理接管不能越过原清理发布 Terminal，取消前后不得重复投递或漏计丢弃。
- pending 移除、终态发布和窗口释放的交错保持一致。
- 序列号退休隔离、UDH 冷却边界和心跳写后计时保持原语义。
- mock 失败必须传到测试主任务；固定协议样本与编解码往返测试互补。
