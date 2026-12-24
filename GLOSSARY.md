# 术语表

本表说明 CMPP 2.0 协议、短信业务和本库实现中使用的术语。字段编码、长短信和错误处理细节见 [用户指南](docs/guide/README.md)。

## 角色与连接

**服务提供商（SP）**

主动登录网关、提交下行短信并接收上行短信和状态报告的一方。本库中由 `CmppConnection` 实现。

**短信网关（ISMG）**

接受 SP 登录和短信提交，向 SP 转发上行短信和状态报告的一方。本库的 `server` 模块仅提供用于测试和本地联调的 Mock ISMG，不用于生产网关。

**CMPP 会话**

SP 与网关在一条连接上建立的协议交互关系。同一账号可以拥有多个会话；登录握手成功后会话进入业务通信阶段。

**连接标识（Sequence_Id）**

一次协议请求及其对应响应在同一会话内的关联标识。同一请求超时重发时沿用原序列号；提交接口返回的序列号用于关联 `SubmitResp`/`SubmitTimeout`/`SubmitDropped`，状态报告则用 `Msg_Id` 关联。

**消息标识（Msg_Id）**

网关赋予消息的 8 字节标识。状态报告正文中的消息标识指向原提交响应中的消息标识；`MsgIdGenerator` 可按北京时间、网关编号和循环序号生成该标识。

**认证摘要（AuthenticatorSource / AuthenticatorISMG）**

CONNECT 和 CONNECT_RESP 中用于校验共享密钥的 MD5 摘要。客户端默认校验 `AuthenticatorISMG`；关闭 `verify_authenticator` 只应用于可信隔离环境或本地 Mock。

## 命令与消息

**CONNECT / CONNECT_RESP**

登录请求与响应。CMPP 2.0 使用版本 `0x20`，响应 status 非零表示登录被拒绝。

**SUBMIT / SUBMIT_RESP**

短信提交请求与受理响应。`SUBMIT_RESP.result == 0` 仅表示网关受理，不代表终端已收到短信。

**DELIVER / DELIVER_RESP**

网关向 SP 下发上行短信或状态报告的请求，以及 SP 的应答。客户端自动以 `result = 0` 应答 `DELIVER`，并在应答写出后发布 `Event::Deliver`。

**上行短信（MO）**

由移动终端发给 SP、经网关通过 DELIVER 转发的短信，与状态报告通过 `Deliver::report()` 区分。

**状态报告（Report）**

网关通过 DELIVER 向 SP 通知某次提交在指定目标号码上的投递结果。正文通常包含 `Msg_Id`、`Stat`、提交/完成时间、目标号码和 SMSC 序号。

**心跳（ACTIVE_TEST / ACTIVE_TEST_RESP）**

用于检测链路存活的请求与响应。客户端按 `heartbeat_interval` 主动发送并自动应答对端心跳；响应超时后沿用原 sequence id 重传，`retry_count` 是含首次的总尝试次数，耗尽后以 `Error::Closed` 关闭连接。

**TERMINATE / TERMINATE_RESP**

会话关闭请求与响应。收到 TERMINATE 时自动应答；客户端本地关闭会等待对端 `TERMINATE_RESP` 或超时；Mock 服务端 `close()` 最多等待 5 秒，若先收到对端 `TERMINATE`，会在应答写出成功后立即返回。

## 编码、分片与状态

**短信分片**

长短信拆分后独立提交和应答的一个部分。分片参考号、总片数和片号用于识别所属长短信及分片顺序。每个分片独立占用发送窗口并分别产生提交终态事件。

**字符集（SmsEncoding / Msg_Fmt）**

本库支持 ASCII（`Msg_Fmt = 0`）、UCS2 / UTF-16BE（`Msg_Fmt = 8`）和 GBK（`Msg_Fmt = 15`）。客户端自动分片使用 ASCII 或 UCS2；需要 GBK 时通过显式编码入口或 Mock 服务端上行短信使用。

**用户数据头（UDH）**

长短信分片开头的用户数据头。本库自动分片使用 6 字节 UDH：`05 00 03 <ref> <total> <seq>`；带 UDH 时每个分片最多承载 134 字节正文，未分片短信最多 140 字节。

**分片参考号**

长短信各分片在用户数据头（UDH）中共享的 8 位或 16 位标识。同一条上行长短信的分片共享参考号，各自拥有独立的消息标识；自动下行分片使用 8 位引用号，并在进程内跨连接共享池中占用和冷却。

**发送窗口（window_size）**

一方可同时等待对端应答的请求数量上限。长短信的每个分片各占一个名额；`submit()` 仅在窗口已满时等待许可。

**终态事件**

提交请求的最终结果事件：`SubmitResp`（收到网关响应）、`SubmitTimeout`（重试预算耗尽）或 `SubmitDropped`（连接拆除前未收到响应）。事件丢失或消费者阻塞时可能缺失，缺失终态表示结果未知。

**结果未知**

本地超时、连接断开或事件丢弃后，无法确认网关是否已受理或终端是否已收到短信。此时重发可能造成重复短信，业务侧需要幂等或人工核对。

**Mock 服务端**

本库 `server` 模块提供的单连接、顺序处理、无后台任务的测试用 ISMG 实现；不包括 TLS、限流、去重、持久化、在途窗口和重试调度，不应部署到生产环境。
