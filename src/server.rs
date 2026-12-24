//! 用于测试及 Mock 的 CMPP 2.0 服务端。每条 TCP 连接由一个业务任务顺序处理。
//!
//! # 非生产用途
//!
//! 本模块仅用于测试、本地联调和协议演示，不建议用于生产网关。它不提供 TLS、限流、
//! 认证失败锁定、提交去重、持久化、在途窗口、超时重发或跨连接长短信重组，也不启动
//! 后台任务；每个连接同一时间只顺序执行一个操作。
//!
//! # 取消安全
//!
//! [`ServerConnection::next_event`] 在等待读取时可以取消，但其自动应答
//! `ACTIVE_TEST`/`TERMINATE` 时会写 socket；若在 `write_all` 因发送缓冲满而挂起时取消，
//! 可能写出半帧并破坏后续分帧解析，同时已经读取到的报文会丢失。其他 `send_*` 和
//! `respond` 也直接写 TCP，高背压下应避免随意取消正在进行的写操作。
mod submit;

pub use submit::{Fragment, SubmitRequest};

use crate::{
    CMPP_VERSION_20, CmppFrameCodec, Connect, ConnectResp, Deliver, DeliverReport, Error,
    MsgIdGenerator, Pdu, Result, SubmitResp, compute_authenticator_ismg,
    compute_authenticator_source,
    encoding::{SmsEncoding, prepare_content},
};
use std::time::Duration;
use tokio::{
    io::AsyncWriteExt,
    net::TcpStream,
    time::{Instant, timeout, timeout_at},
};
use tokio_stream::StreamExt;
use tokio_util::codec::FramedRead;

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(180);

/// 等待业务层决定是否允许登录的连接。
///
/// 由 [`ServerConnection::accept`] 返回；业务层应读取 [`Self::source_addr`] 并按需
/// 调用 [`Self::verify_password`]，随后调用 [`Self::approve`] 或 [`Self::reject`] 完成握手。
pub struct PendingLogin {
    connection: ServerConnection,
    sequence: u32,
    request: Connect,
}

impl PendingLogin {
    /// 返回 CONNECT 请求中的 SP 账号（`Source_Addr`）。
    pub fn source_addr(&self) -> &str {
        &self.request.source_addr
    }

    /// 仅比对 AuthenticatorSource，不发送响应。
    pub fn verify_password(&self, password: &str) -> bool {
        let req = &self.request;
        compute_authenticator_source(&req.source_addr, password, req.timestamp)
            == req.authenticator_source
    }

    /// 允许登录，写出 `status = 0` 的 CONNECT_RESP 并返回运行期连接。
    ///
    /// 本方法不校验请求中的 `AuthenticatorSource`；需要认证时应先调用
    /// [`Self::verify_password`]。
    ///
    /// `password` 仅用于生成 `AuthenticatorISMG`；传 `None` 时返回全零摘要，适用于
    /// 免认证 Mock。客户端默认会校验摘要，只有显式设置
    /// `verify_authenticator = false` 的联调客户端才能连接免认证 Mock；生产环境不要跳过校验。
    ///
    /// # Errors
    ///
    /// 写出响应时的编码或 I/O 错误通过 [`Error`] 返回。
    pub async fn approve(self, password: Option<&str>) -> Result<ServerConnection> {
        let digest = password.map_or([0; 16], |password| {
            compute_authenticator_ismg(0, &self.request.authenticator_source, password)
        });
        self.finish(0, digest).await
    }

    /// 以非零 `status` 拒绝登录，写出 CONNECT_RESP 并结束连接。
    ///
    /// # Errors
    ///
    /// `status == 0` 返回 [`Error::Config`]；写出响应失败时返回对应的编码或 I/O 错误。
    pub async fn reject(self, status: u8) -> Result<()> {
        if status == 0 {
            return Err(Error::Config("拒绝登录必须使用非零状态码".into()));
        }
        self.finish(status, [0; 16]).await?;
        Ok(())
    }

    async fn finish(
        mut self,
        status: u8,
        authenticator_ismg: [u8; 16],
    ) -> Result<ServerConnection> {
        let response = ConnectResp {
            status,
            authenticator_ismg,
            version: CMPP_VERSION_20,
        };
        self.connection
            .write(self.sequence, Pdu::ConnectResp(response))
            .await?;
        Ok(self.connection)
    }
}

/// 服务端顺序事件循环返回的业务事件。
#[derive(Debug)]
pub enum ServerEvent {
    /// 收到一个 SUBMIT 请求（长短信按片返回）。
    Submit(SubmitRequest),
    /// 收到业务层此前下发 DELIVER 的 DELIVER_RESP。
    DeliverResp {
        /// 原下发 DELIVER 的序列号。
        sequence_id: u32,
        /// 客户端回显的 8 字节消息标识。
        msg_id: [u8; 8],
        /// 客户端返回的结果码。
        result: u8,
    },
}

/// 用于通过 [`ServerConnection::send_mo`] 下发的上行短信内容。
#[derive(Debug)]
pub struct MoMessage {
    /// 上行终端号码（DELIVER 的 `Src_terminal_Id`），最多 21 个 ASCII 字节。
    pub src_terminal_id: String,
    /// 接收方 SP 接入号（DELIVER 的 `Dest_Id`），最多 21 个 ASCII 字节。
    pub dest_id: String,
    /// 业务代码（DELIVER 的 `Service_Id`），最多 10 个 ASCII 字节。
    pub service_id: String,
    /// 短信正文，按 `encoding` 编码；超长时自动分片。
    pub content: String,
    /// 正文编码。`Ascii` 仅接受 ASCII，`Gbk` 遇到不可表示字符返回 `Error::Config`。
    pub encoding: SmsEncoding,
}

/// 单条连接的读写和序列号。没有后台任务，丢弃连接即释放 TCP 流。
///
/// 所有方法直接操作同一个 TCP 流，不提供并发访问；业务层应通过 `&mut self` 顺序调用。
/// 仅用于测试与本地 Mock，生产使用边界见模块文档。
pub struct ServerConnection {
    io: FramedRead<TcpStream, CmppFrameCodec>,
    sequence: u32,
    // 业务定时器可能取消 next_event，重新等待读取时沿用原截止时间。
    heartbeat_deadline: Instant,
}

impl ServerConnection {
    /// 读取首帧 CONNECT 并校验版本，保留同一次读取中已收到的后续报文。
    ///
    /// 最多等待 10 秒；仅接受 CMPP 2.0（`0x20`）。首帧不是 CONNECT 时返回
    /// [`Error::Decode`]；版本高于或低于 `0x20` 时分别写出 status 为 `4` 或 `5` 的
    /// CONNECT_RESP，并返回 [`Error::Auth`]。拒绝时连接在本值被丢弃后关闭。
    ///
    /// # Errors
    ///
    /// 读取超时返回 [`Error::Timeout`]，对端在首帧前关闭返回 [`Error::Closed`]，
    /// 解码或写出失败返回对应的 [`Error`]。
    pub async fn accept(stream: TcpStream) -> Result<PendingLogin> {
        let mut io = FramedRead::new(stream, CmppFrameCodec);
        let frame = timeout(Duration::from_secs(10), io.next())
            .await
            .map_err(|_| Error::Timeout)?
            .ok_or(Error::Closed)??;
        let Pdu::Connect(request) = frame.pdu else {
            return Err(Error::Decode("首帧必须为 CONNECT".into()));
        };
        let login = PendingLogin {
            connection: Self {
                io,
                sequence: 0,
                heartbeat_deadline: Instant::now() + HEARTBEAT_INTERVAL,
            },
            sequence: frame.sequence_id,
            request,
        };
        if login.request.version != CMPP_VERSION_20 {
            let status = if login.request.version > CMPP_VERSION_20 {
                4
            } else {
                5
            };
            login.reject(status).await?;
            return Err(Error::Auth(status));
        }
        Ok(login)
    }

    async fn write(&mut self, sequence: u32, pdu: Pdu) -> Result<()> {
        let bytes = pdu.try_encode(sequence)?;
        self.io.get_mut().write_all(&bytes).await?;
        Ok(())
    }

    async fn send(&mut self, pdu: Pdu) -> Result<u32> {
        let sequence = self.sequence.wrapping_add(1);
        self.write(sequence, pdu).await?;
        self.sequence = sequence;
        Ok(sequence)
    }

    /// 等待下一个业务事件，自动处理心跳和对端关闭；返回 `None` 时结束会话。
    ///
    /// 收到 `ACTIVE_TEST` 时自动以原序列号回复 `ACTIVE_TEST_RESP`；收到
    /// `TERMINATE` 时回复 `TERMINATE_RESP` 并返回 `None`；连续 180 秒未读到报文会主动
    /// 发送 `ACTIVE_TEST`。对端正常关闭连接（EOF，未发送 `TERMINATE`）时同样返回
    /// `Ok(None)`。登录成功后收到非 SUBMIT/DELIVER_RESP/心跳/TERMINATE 的命令
    /// 返回 [`Error::Decode`]。
    ///
    /// # 取消安全
    ///
    /// 等待读取期间取消是安全的，但内部自动应答 `ACTIVE_TEST`/`TERMINATE` 时会执行
    /// socket 写操作。如果取消发生在写操作因发送缓冲满而挂起期间，可能只写出半帧并破坏
    /// 后续帧解析，同时已读取的报文会丢失。不要在高背压下用 `tokio::select!` 随意取消
    /// 本方法；优先采用每连接单任务顺序循环。
    ///
    /// # Errors
    ///
    /// 解码、I/O 或非预期命令返回对应的 [`Error`]，调用方应结束会话。
    pub async fn next_event(&mut self) -> Result<Option<ServerEvent>> {
        loop {
            let frame = match timeout_at(self.heartbeat_deadline, self.io.next()).await {
                Ok(Some(frame)) => frame?,
                Ok(None) => return Ok(None),
                Err(_) => {
                    self.send(Pdu::ActiveTest).await?;
                    self.heartbeat_deadline = Instant::now() + HEARTBEAT_INTERVAL;
                    continue;
                }
            };
            self.heartbeat_deadline = Instant::now() + HEARTBEAT_INTERVAL;
            let sequence_id = frame.sequence_id;
            match frame.pdu {
                Pdu::Submit(submit) => {
                    return Ok(Some(ServerEvent::Submit(SubmitRequest::new(
                        sequence_id,
                        submit,
                    ))));
                }
                Pdu::DeliverResp(resp) => {
                    return Ok(Some(ServerEvent::DeliverResp {
                        sequence_id,
                        msg_id: resp.msg_id,
                        result: resp.result,
                    }));
                }
                Pdu::ActiveTest => self.write(sequence_id, Pdu::ActiveTestResp).await?,
                Pdu::ActiveTestResp => {}
                Pdu::Terminate => {
                    self.write(sequence_id, Pdu::TerminateResp).await?;
                    return Ok(None);
                }
                _ => return Err(Error::Decode("服务端收到非预期的 CMPP 命令".into())),
            }
        }
    }

    /// 使用原序列号写出 SUBMIT_RESP，调用方可继续使用请求字段构造状态报告。
    ///
    /// 应答后仍可读取 `request.submit`、`request.content` 和 `request.fragment`。
    ///
    /// # Errors
    ///
    /// 编码或 TCP 写出失败返回对应的 [`Error`]。
    pub async fn respond(
        &mut self,
        request: &SubmitRequest,
        msg_id: [u8; 8],
        result: u8,
    ) -> Result<()> {
        self.write(
            request.sequence_id,
            Pdu::SubmitResp(SubmitResp { msg_id, result }),
        )
        .await
    }

    /// 直接写出一条 DELIVER 并返回分配的序列号；对端响应由后续
    /// [`Self::next_event`] 返回 [`ServerEvent::DeliverResp`]。
    ///
    /// 调用方负责构造和校验 `deliver` 的字段与正文。
    ///
    /// # Errors
    ///
    /// 字段长度/ASCII 校验、编码或 TCP 写出失败返回对应的 [`Error`]。
    pub async fn send_deliver(&mut self, deliver: Deliver) -> Result<u32> {
        self.send(Pdu::Deliver(deliver)).await
    }

    /// 写出状态报告 DELIVER 并返回分配的序列号。
    ///
    /// `report` 通过 [`DeliverReport::try_encode`] 编码为固定 60 字节正文；`sp_number`
    /// 成为 `Dest_Id`（原 SUBMIT 的 `Src_Id`），`service_id` 成为 `Service_Id`，
    /// `report.dest_terminal_id` 成为 `Src_terminal_Id`；`registered_delivery = 1`、
    /// `msg_fmt = 0`。标准状态可用 `DELIVRD`、`UNDELIV` 等，自定义值最多 7 个 ASCII
    /// 字节且不能包含 NUL；时间字段须为有效的 `YYMMDDhhmm`（年份 2000～2099）。
    ///
    /// 对端应答由后续 [`Self::next_event`] 返回 [`ServerEvent::DeliverResp`]。
    ///
    /// # Errors
    ///
    /// `stat`/时间/`dest_terminal_id` 等字段非法时返回 [`Error::Config`]；`sp_number`
    /// 或 `service_id` 超长、非 ASCII、含 NUL，或 TCP 写出失败时返回对应的 [`Error`]。
    pub async fn send_report(
        &mut self,
        report: DeliverReport,
        sp_number: &str,
        service_id: &str,
    ) -> Result<u32> {
        let msg_content = report.try_encode()?;
        self.send_deliver(Deliver {
            msg_id: report.msg_id,
            dest_id: sp_number.into(),
            service_id: service_id.into(),
            tp_pid: 0,
            tp_udhi: 0,
            msg_fmt: 0,
            src_terminal_id: report.dest_terminal_id,
            registered_delivery: 1,
            msg_content,
        })
        .await
    }

    /// 逐片写出上行短信 DELIVER，并返回每个分片分配的序列号列表。
    ///
    /// 支持 ASCII、UCS2（UTF-16BE）和 GBK；正文超过单条限制时自动添加 6 字节 UDH
    /// 拆分，每个分片使用 `ids.next()` 生成独立消息标识，`registered_delivery = 0`。
    ///
    /// # Errors
    ///
    /// 编码无法表示正文、正文需要超过 255 片、`src_terminal_id`/`dest_id`/`service_id`
    /// 超长或含非法字符，或 TCP 写出失败时返回对应的 [`Error`]。
    pub async fn send_mo(&mut self, message: MoMessage, ids: &MsgIdGenerator) -> Result<Vec<u32>> {
        if matches!(message.encoding, SmsEncoding::Ascii) && !message.content.is_ascii() {
            return Err(Error::Config("ASCII 编码仅接受 ASCII 字符".into()));
        }
        let plan = prepare_content(&message.content, message.encoding)?;
        let mut sequences = Vec::with_capacity(plan.segment_count());
        for index in 0..plan.segment_count() {
            let part = plan.segment(index, None)?;
            let deliver = Deliver {
                msg_id: ids.next(),
                dest_id: message.dest_id.clone(),
                service_id: message.service_id.clone(),
                tp_pid: 0,
                tp_udhi: part.tp_udhi,
                msg_fmt: part.msg_fmt,
                src_terminal_id: message.src_terminal_id.clone(),
                registered_delivery: 0,
                msg_content: part.content,
            };
            sequences.push(self.send_deliver(deliver).await?);
        }
        Ok(sequences)
    }

    /// 主动发送 `TERMINATE` 并最多等待 5 秒接收同序列号的 `TERMINATE_RESP`。
    ///
    /// 等待期间会应答收到的 `TERMINATE` 和 `ACTIVE_TEST`，忽略其他报文；若先收到对端
    /// `TERMINATE`，写出 `TERMINATE_RESP` 成功后立即返回 `Ok(())`，不再等待匹配响应。
    /// 消费 `self` 并在返回后关闭 TCP 连接。
    ///
    /// # Errors
    ///
    /// 写出失败返回对应的 [`Error`]；5 秒内未收到匹配响应返回 [`Error::Timeout`]；
    /// 对端在响应前关闭连接返回 [`Error::Closed`]。
    pub async fn close(mut self) -> Result<()> {
        let seq = self.send(Pdu::Terminate).await?;
        timeout(Duration::from_secs(5), async {
            while let Some(frame) = self.io.next().await {
                let frame = frame?;
                match frame.pdu {
                    Pdu::TerminateResp if frame.sequence_id == seq => return Ok(()),
                    Pdu::Terminate => {
                        return self.write(frame.sequence_id, Pdu::TerminateResp).await;
                    }
                    Pdu::ActiveTest => self.write(frame.sequence_id, Pdu::ActiveTestResp).await?,
                    _ => {}
                }
            }
            Err(Error::Closed)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }
}
