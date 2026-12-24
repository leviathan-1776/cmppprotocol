//! 用于测试及 Mock 的 CMPP 2.0 服务端。每条 TCP 连接由一个业务任务顺序处理。
mod submit;

pub use submit::{Fragment, SubmitRequest};

use crate::{
    CMPP_VERSION_20, CmppFrameCodec, Connect, ConnectResp, Deliver, DeliverReport, Error, MsgIdGenerator, Pdu, Result,
    SubmitResp, compute_authenticator_ismg, compute_authenticator_source,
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
pub struct PendingLogin {
    connection: ServerConnection,
    sequence: u32,
    request: Connect,
}

impl PendingLogin {
    pub fn source_addr(&self) -> &str {
        &self.request.source_addr
    }

    /// 仅比对 AuthenticatorSource，不发送响应。
    pub fn verify_password(&self, password: &str) -> bool {
        let req = &self.request;
        compute_authenticator_source(&req.source_addr, password, req.timestamp) == req.authenticator_source
    }

    /// 允许登录。密码仅用于生成 AuthenticatorISMG，传 None 时返回全零摘要。
    pub async fn approve(self, password: Option<&str>) -> Result<ServerConnection> {
        let digest = password.map_or([0; 16], |password| {
            compute_authenticator_ismg(0, &self.request.authenticator_source, password)
        });
        self.finish(0, digest).await
    }

    pub async fn reject(self, status: u8) -> Result<()> {
        if status == 0 {
            return Err(Error::Config("拒绝登录必须使用非零状态码".into()));
        }
        self.finish(status, [0; 16]).await?;
        Ok(())
    }

    async fn finish(mut self, status: u8, authenticator_ismg: [u8; 16]) -> Result<ServerConnection> {
        let response = ConnectResp {
            status,
            authenticator_ismg,
            version: CMPP_VERSION_20,
        };
        self.connection.write(self.sequence, Pdu::ConnectResp(response)).await?;
        Ok(self.connection)
    }
}

#[derive(Debug)]
pub enum ServerEvent {
    Submit(SubmitRequest),
    DeliverResp {
        sequence_id: u32,
        msg_id: [u8; 8],
        result: u8,
    },
}

#[derive(Debug)]
pub struct MoMessage {
    pub src_terminal_id: String,
    pub dest_id: String,
    pub service_id: String,
    pub content: String,
    pub encoding: SmsEncoding,
}

/// 单条连接的读写和序列号。没有后台任务，丢弃连接即释放 TCP 流。
pub struct ServerConnection {
    io: FramedRead<TcpStream, CmppFrameCodec>,
    sequence: u32,
    // 业务定时器可能取消 next_event，重新等待读取时沿用原截止时间。
    heartbeat_deadline: Instant,
}

impl ServerConnection {
    /// 读取 CONNECT，保留同一次读取中已收到的后续报文。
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
            let status = if login.request.version > CMPP_VERSION_20 { 4 } else { 5 };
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

    /// 等待业务事件，自动处理心跳和对端关闭。返回 None 时结束会话。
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
                    return Ok(Some(ServerEvent::Submit(SubmitRequest::new(sequence_id, submit))));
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

    /// 使用原序列号应答，调用方可继续使用请求字段构造状态报告。
    pub async fn respond(&mut self, request: &SubmitRequest, msg_id: [u8; 8], result: u8) -> Result<()> {
        self.write(request.sequence_id, Pdu::SubmitResp(SubmitResp { msg_id, result }))
            .await
    }

    /// 直接写出一条 DELIVER，返回序列号。对端响应由 next_event 返回。
    pub async fn send_deliver(&mut self, deliver: Deliver) -> Result<u32> {
        self.send(Pdu::Deliver(deliver)).await
    }

    /// 接入号和业务代码取自原 SUBMIT 的 Src_Id 和 Service_Id。
    /// Stat 由调用方指定，按最多 7 字节的 ASCII 字段编码。
    pub async fn send_report(&mut self, report: DeliverReport, sp_number: &str, service_id: &str) -> Result<u32> {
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

    /// 逐片写出上行短信并返回序列号列表。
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

    /// 主动关闭，最多等待 5 秒接收 TERMINATE_RESP。
    pub async fn close(mut self) -> Result<()> {
        let seq = self.send(Pdu::Terminate).await?;
        timeout(Duration::from_secs(5), async {
            while let Some(frame) = self.io.next().await {
                let frame = frame?;
                match frame.pdu {
                    Pdu::TerminateResp if frame.sequence_id == seq => return Ok(()),
                    Pdu::Terminate => return self.write(frame.sequence_id, Pdu::TerminateResp).await,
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
