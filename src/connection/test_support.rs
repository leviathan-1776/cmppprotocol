//! 连接单元测试共用的登录握手；具体消息时序由用例控制。
use crate::{CMPP_VERSION_20, CmppFrameCodec, ConnectResp, Pdu, compute_authenticator_ismg};
use tokio::io::AsyncWriteExt;
use tokio::net::{
    TcpListener,
    tcp::{OwnedReadHalf, OwnedWriteHalf},
};
use tokio_stream::StreamExt;
use tokio_util::codec::FramedRead;

pub(super) async fn accept_login(
    listener: &TcpListener,
) -> (FramedRead<OwnedReadHalf, CmppFrameCodec>, OwnedWriteHalf) {
    let (stream, _) = listener.accept().await.unwrap();
    let (read, mut write) = stream.into_split();
    let mut frames = FramedRead::new(read, CmppFrameCodec);
    let login = frames.next().await.unwrap().unwrap();
    let Pdu::Connect(connect) = login.pdu else {
        panic!("期望 CONNECT");
    };
    let response = Pdu::ConnectResp(ConnectResp {
        status: 0,
        authenticator_ismg: compute_authenticator_ismg(0, &connect.authenticator_source, "secret"),
        version: CMPP_VERSION_20,
    });
    write
        .write_all(&response.encode(login.sequence_id))
        .await
        .unwrap();
    (frames, write)
}

impl super::Inner {
    pub(super) fn seal_event_admission(&self) {
        self.events.seal();
    }
}
