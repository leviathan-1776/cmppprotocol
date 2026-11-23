use super::*;
use crate::pdu::{ConnectResp, SubmitResp};
use bytes::BufMut;

#[test]
fn decodes_full_frame() {
    let mut codec = CmppFrameCodec;
    let pdu = Pdu::SubmitResp(SubmitResp {
        msg_id: [9; 8],
        result: 0,
    });
    let mut buf = BytesMut::new();
    codec.encode(Frame::new(42, pdu.clone()), &mut buf).unwrap();
    let decoded = codec.decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded, Frame::new(42, pdu));
    assert!(buf.is_empty());
}

#[test]
fn waits_for_partial_frame() {
    let mut codec = CmppFrameCodec;
    let pdu = Pdu::ConnectResp(ConnectResp {
        status: 0,
        authenticator_ismg: [0; 16],
        version: 0x20,
    });
    let mut full = BytesMut::new();
    codec.encode(Frame::new(1, pdu.clone()), &mut full).unwrap();

    // 输入除最后一个 byte 外的所有内容：decoder 必须返回 None。
    let mut partial = full.clone();
    let last = partial.split_off(full.len() - 1);
    assert!(codec.decode(&mut partial).unwrap().is_none());
    // 现在追加剩余内容。
    partial.unsplit(last);
    assert_eq!(
        codec.decode(&mut partial).unwrap().unwrap(),
        Frame::new(1, pdu)
    );
}

#[test]
fn decodes_two_concatenated_frames() {
    let mut codec = CmppFrameCodec;
    let mut buf = BytesMut::new();
    codec
        .encode(Frame::new(1, Pdu::ActiveTest), &mut buf)
        .unwrap();
    codec
        .encode(Frame::new(2, Pdu::ActiveTestResp), &mut buf)
        .unwrap();
    assert_eq!(
        codec.decode(&mut buf).unwrap().unwrap(),
        Frame::new(1, Pdu::ActiveTest)
    );
    assert_eq!(
        codec.decode(&mut buf).unwrap().unwrap(),
        Frame::new(2, Pdu::ActiveTestResp)
    );
    assert!(codec.decode(&mut buf).unwrap().is_none());
}

#[test]
fn rejects_oversized_length() {
    let mut codec = CmppFrameCodec;
    let mut buf = BytesMut::new();
    buf.put_u32(u32::MAX); // 明显不合理的 total length
    buf.put_u32(0);
    buf.put_u32(0);
    assert!(codec.decode(&mut buf).is_err());
}
