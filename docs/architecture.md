# 架构说明

## 范围与边界

本库同时提供 CMPP 2.0 客户端（SP）和仅用于测试/本地联调的 Mock 服务端（ISMG）：

- 客户端 `CmppConnection` 负责 TCP 建连、登录握手、SUBMIT 编解码与发送、入站 DELIVER 自动应答、心跳、超时重传、事件投递和关闭清理；不负责业务重连、计费、消息幂等或跨进程去重。
- Mock 服务端 `server::ServerConnection` 使用独立公开类型，复用帧、PDU 和认证算法，保持客户端公开接口、默认值和运行行为不变。它只处理单连接会话，不监听 TCP、不管理账号体系，也不提供生产网关所需的窗口控制、去重缓存、重试调度、持久化或 TLS；业务层负责 TCP 监听、多连接管理、登录准入、提交决策、投递策略以及按需跨连接重组长短信，协议库负责登录交互、认证摘要校验、SUBMIT 应答、主动下发、序列号、心跳和关闭。登录前只允许 CONNECT，版本仅接受 `0x20`，登录失败响应后断开且登录成功后禁止再次登录；每条连接由业务任务顺序处理，每个 SUBMIT 独立应答。同一网关的多个连接若各自从相同计数值开始，可能在同一秒生成重复消息标识，业务层应指定网关编号并共享 `MsgIdGenerator`，或自行分配消息标识。使用说明见 [Mock 服务端指南](guide/server.md)。

## 客户端生命周期

1. `CmppConnection::connect(config)` 先校验配置和 UDH 冷却时间，再对 TCP 建连、CONNECT 写出和 CONNECT_RESP 读取分别施加 `connect_timeout` 超时（三个阶段独立计时，总耗时最长可达约三倍）。
2. 登录响应 status 非零返回 `Error::Auth(status)`；默认还会校验 `AuthenticatorISMG`，不匹配返回 `Error::AuthenticatorMismatch`。只有握手成功后才创建并启动运行期任务。
3. 握手成功后启动事件 dispatcher、writer、reader、heartbeat 和 timeout 任务。调用方通过 `take_events()` 取走唯一一份事件接收器并持续消费。
4. `submit()` 校验共享字段、规划编码与分片、申请窗口/引用号/序列号并将尝试放入队列；响应、超时、丢弃、DELIVER 和断线通过 `Event` 返回。
5. 主动关闭由 `close_with_timeout(budget)` 或 `close()` 发起；正常本地关闭以事件通道结束表示，异常断开或对端 TERMINATE 通过 `Event::Disconnected` 通知。

连接阶段单向迁移：`Open → Closing → Closed`，异常也可以由 `Open` 直接进入 `Closed`。`is_closed()` 在不再接收新提交时返回 `true`，不等价于后台任务和事件队列已回收。客户端不自动重连，断线后应重建连接并重新登录。

## 客户端组件职责

| 组件 | 拥有的状态与职责 |
| --- | --- |
| `codec` / `pdu` | 字节流分帧、字段边界校验、PDU 编解码、认证摘要计算 |
| `encoding` / `submit` | 字符编码、分片计划、长短信 UDH 和 SUBMIT 构造 |
| `connection` | 建连、登录握手、公开发送接口、I/O 与定时调度 |
| `connection/pending` | SUBMIT attempt 状态、窗口许可和序列号租约 |
| `connection/heartbeat` | 单个在途心跳及其排队、写出、响应和重传状态 |
| `connection/event_spool` | 事件准入、工单、容量与投递计数；不依赖连接状态 |
| `connection/event_routing` | 将 reader 等待和队列背压接入连接关闭流程 |
| `connection/close` | 关闭驱动、任务回收、串行且可恢复的清理进度 |
| `connection/worker` | 具名 worker 的退出监督及 JoinError 分类 |
| `connection/sequence` / `udh` | 序列号隔离、跨连接共享的 UDH 引用租约与冷却 |

I/O 任务仍通过 `Inner` 连接组件。修改状态机时优先通过组件方法操作，不重新暴露底层容器或把状态判断复制回任务中。

## SUBMIT 生命周期与超时

SUBMIT attempt 状态为 `Queued → Writing → AwaitingResponse`。写入尚未收尾时收到响应则进入 `RespondedWhileWriting`：响应事件由 reader 发布，窗口许可等到写入收尾再释放。重传必须重新核对 submission 和 attempt 身份，迟到响应可使排队中的重传失效。

- 响应超时只从原始 attempt 完整写出到 socket 后开始计算，排队等待或未写完的时间不计入；`attempts` 表示完整写出的尝试次数。
- 重传沿用原 sequence id，最多达到 `retry_count` 次尝试；预算耗尽时发布 `Event::SubmitTimeout`。网关可能已经受理其中任意一次，因此重发是否安全由业务决定。
- 连接拆除时，尚未终结的 SUBMIT 作为 `Event::SubmitDropped` 排空；事件投递预算耗尽或消费者阻塞时会丢弃并计入 `events_dropped`，缺失终态表示结果未知。
- `submit()` 返回的 sequence id 仅表示分片已经入队；发送中途失败返回 `Error::PartialSubmit`，`sequence_ids` 是已入队的分片（可能为空），未入队部分才会重发。
- 长短信的每个分片独立占用窗口、独立重传并产生各自的终态事件。自动分片按内容选择 ASCII 或 UCS2；8-bit UDH 引用号来自进程内跨连接共享池，同一重组域的全部 256 个引用号都在占用或冷却时立即返回 `Error::ResourceExhausted`。

## DELIVER、心跳与 TERMINATE

- reader 收到 `CMPP_DELIVER` 后预留延迟事件工单，向 control 队列提交 `DELIVER_RESP(result = 0)`。只有响应帧完整写出后，writer 才通过工单发布 `Event::Deliver`；入队或写出超时、失败会拆除连接。业务层不应再手动应答 DELIVER。
- reader 收到 `ACTIVE_TEST` 时通过 control 队列自动回复 `ACTIVE_TEST_RESP`。heartbeat 任务按 `heartbeat_interval` 发起 `ACTIVE_TEST`；同一时刻最多一个在途心跳，其响应超时同样从完整写出后开始，重传耗尽时以连接关闭收场。
- 对端发送 `TERMINATE` 时，reader 在 `response_timeout` 内写出 `TERMINATE_RESP`，发起关闭并以 `Event::Disconnected(Error::Terminated)` 结束异常事件流。
- 本地 `close_with_timeout` 先封闭提交准入并等待已入队 SUBMIT 写出（最多 `response_timeout`），再发送 `TERMINATE` 并等待响应（最多 `response_timeout`），随后排空延迟事件工单、执行幂等清理、回收任务并发布清理结果。`close()` 使用 `8 * response_timeout + 1s` 固定总预算，失败只记录日志。

## 事件流与背压

事件先进入有界 spool，再由后台 dispatcher 投递到公开的有界事件通道；公开通道为终态 `Disconnected` 预留槽位，dispatcher 发送普通事件也受 `event_backpressure_timeout_ms` 约束。

- 消费者必须持续读取事件；长期阻塞会导致普通事件等待超时并进入丢弃模式，同时触发连接收口，后续事件计数但不保证逐个送达。
- `event_spool_capacity` 设有有效下限（按窗口大小推导），并额外保留紧急槽和 Terminal 槽；拆连时的多个 `SubmitDropped` 会按批装入 spool 槽，因此容量按 spool item 计数而不是事件个数。
- 事件成功投递后才更新清理进度；清理执行者被取消时，未投递终态保留在连接共享的清理进度中并由接管者继续处理，超过投递预算的部分计入 `events_dropped`。
- `ConnectionMetrics` 是瞬时观测快照，不参与状态判断；`write_batches`/`write_frames` 统计成功写出的批次数与帧数，`event_depth_peak` 只统计 spool 工单深度，不包含公开事件通道缓存。

## Mock 服务端

服务端只处理单条 CMPP 2.0 连接。业务层负责 TCP 监听、账号查询和模拟结果，每个连接可独立运行在一个 Tokio 任务中；协议库不启动后台任务。

1. `ServerConnection::accept(stream)` 在 10 秒内读取 CONNECT，检查版本并保留同一次读取中已收到的后续报文。非 `0x20` 版本在写出拒绝响应后返回 `Error::Auth(status)`。业务层可调用 `verify_password(password)` 比对摘要，再决定调用 `approve(Some(password))` 或 `reject(status)`；免认证 Mock 可调用 `approve(None)`，响应中的 `AuthenticatorISMG` 为全零，联调客户端需设置 `config.protocol_params.verify_authenticator = false`；`reject(0)` 返回 `Error::Config`。
2. `next_event()` 顺序读取报文，返回 `SUBMIT` 或 `DELIVER_RESP`。收到 `SUBMIT` 后由业务层调用 `respond`，协议库沿用请求序列号并允许应答后继续读取请求字段。长短信按片返回，解析器支持 8 位和 16 位 UDH 引用号及其他可跳过信息元素；无法解析的 UDH 保留在原始 `msg_content` 中并令 `fragment` 为 `None`。
3. `send_report`、`send_mo` 和 `send_deliver` 直接写出报文，返回的序列号可由后续 `next_event()` 的 `DeliverResp` 关联。模拟成功率、状态报告内容及发送时机由业务层决定；`send_report` 使用 `DeliverReport::try_encode` 生成固定 60 字节正文。
4. 等待读取期间自动应答 `ACTIVE_TEST`，连续 180 秒未读到报文会发起心跳；收到 `TERMINATE` 后应答并返回 `None`。主动 `close()` 发送 `TERMINATE`，最多等待 5 秒接收同序列号的 `TERMINATE_RESP`，期间会应答收到的 `TERMINATE`/`ACTIVE_TEST`；若先收到对端 `TERMINATE`，写出 `TERMINATE_RESP` 成功后立即返回 `Ok(())`。

同一连接内一次执行一个操作，不维护去重缓存、事件队列、在途窗口或重试任务。**已知取消边界**：`next_event()` 在纯读取等待时可以取消，但其内部自动应答 `ACTIVE_TEST`/`TERMINATE` 时会写 socket；若 `write_all` 因发送缓冲满而挂起时被取消，可能留下半帧并破坏后续分帧解析，且已经读到的报文会丢失。测试业务避免在高背压下用 `select!` 随意取消 `next_event()`，更稳妥的是每连接单任务顺序循环。下文的并发、重试和关闭机制仅适用于客户端；Mock 服务端不可用于生产环境。

## 状态和锁序

心跳同样从完整写出开始计算响应超时，但只允许一个在途请求。响应、过期处理和重传都由心跳组件校验身份，旧扫描结果不能修改新状态。

需要同时持有的锁按 pending → submit admission 获取。同步锁的临界区不跨 await；组件的入队回调只使用已经取得的通道许可。关闭清理使用异步 Mutex 串行执行，允许在锁内等待事件投递，这是显式的流程所有权。UDH 池按重组域分桶，跨桶申请按 bucket id 升序同时加锁以避免死锁。

## 关闭与取消

`finish` 先封闭提交准入，再安排清理。清理从 pending 取走的序列号保存在连接拥有的共享进度中；投递成功后同步更新进度。执行者取消时锁释放、进度保留，接管者继续处理相同状态和原有投递时限。

事件投递完成或已明确计入丢弃后才封闭 spool，并发布 cleanup 完成。`Complete` 同时要求四个具名 worker 已回收和 cleanup 已完成；等待超时不撤销后台清理，`Incomplete` 可以在后续清理完成后恢复。

`close_with_timeout` 成功后 dispatcher 仍可能正在向消费者排空已准入事件。调用方应持续消费并等待消费任务结束。异常断开发布 `Disconnected`；正常本地关闭通过事件通道结束表示。

worker 在预期关闭前异常退出时触发连接收口；JoinHandle 由关闭流程按引用等待，取消等待不会丢掉回收句柄。panic 保留日志中的任务名称，同时以现有 `Error::Io` 传达连接终止，保持公开枚举兼容。

## 修改后的验证重点

- 清理接管不能越过原清理发布 Terminal，取消前后不得重复投递或漏计丢弃。
- pending 移除、终态发布和窗口释放的交错保持一致。
- 序列号退休隔离、UDH 冷却边界和心跳写后计时保持原语义。
- Mock 服务端的 `next_event()` 自动应答与大背压取消边界保持有文档说明，不引入隐蔽的取消安全回归。
- mock 失败必须传到测试主任务；固定协议样本与编解码往返测试互补。
- 文档、示例与 `Cargo.toml` 的 `include` 清单保持同步，发布包和本地忽略规则不冲突。
