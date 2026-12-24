use bytes::BytesMut;
use cmppprotocol::{
    CMPP_VERSION_20, CmppFrameCodec, Connect, Pdu, compute_authenticator_ismg,
    compute_authenticator_source,
};
use tokio_util::codec::Decoder;

// CMPP 2.0 7.4.1.1 / 7.4.1.2：
// https://www.kannel.org/~tolj/specs/CMPP2/CMPP-2.0.pdf
// 固定输入为 SP=901234、secret=secret、timestamp=0102030405。
// 期望摘要用 Python hashlib 从明确的协议字节串离线计算，测试不再调用被测实现生成期望值。
// Source 输入 hex：39303132333400000000000000000073656372657430313032303330343035。
const SOURCE: [u8; 16] = [
    0x1c, 0x39, 0xdf, 0x8b, 0x9c, 0x01, 0x79, 0x8a, 0x8f, 0x35, 0xc3, 0xc7, 0x85, 0xcf, 0x91, 0xce,
];
const ISMG_OK: [u8; 16] = [
    0x9e, 0x21, 0xb4, 0xca, 0x73, 0xef, 0x61, 0x0a, 0xd7, 0xe2, 0xa0, 0xc6, 0x99, 0x0e, 0x10, 0x98,
];
const ISMG_REJECTED: [u8; 16] = [
    0x84, 0xcc, 0x83, 0x18, 0x02, 0xdd, 0x62, 0x77, 0xf1, 0x10, 0x1e, 0xb3, 0xa9, 0x39, 0xe5, 0x92,
];
const CONNECT_FRAME: [u8; 39] = [
    0x00, 0x00, 0x00, 0x27, 0x00, 0x00, 0x00, 0x01, 0x01, 0x02, 0x03, 0x04, 0x39, 0x30, 0x31, 0x32,
    0x33, 0x34, 0x1c, 0x39, 0xdf, 0x8b, 0x9c, 0x01, 0x79, 0x8a, 0x8f, 0x35, 0xc3, 0xc7, 0x85, 0xcf,
    0x91, 0xce, 0x20, 0x06, 0x14, 0xdc, 0x45,
];

#[test]
fn authentication_matches_independent_vectors() {
    // 同时约束十位 timestamp 的前导 0 和 CMPP 2.0 单字节 Status。
    assert_eq!(
        compute_authenticator_source("901234", "secret", 102_030_405),
        SOURCE
    );
    assert_eq!(compute_authenticator_ismg(0, &SOURCE, "secret"), ISMG_OK);
    assert_eq!(
        compute_authenticator_ismg(3, &SOURCE, "secret"),
        ISMG_REJECTED
    );
}

#[test]
fn connect_wire_layout_matches_fixed_packet() {
    let connect = Connect {
        source_addr: "901234".into(),
        authenticator_source: SOURCE,
        version: CMPP_VERSION_20,
        timestamp: 102_030_405,
    };
    assert_eq!(
        &Pdu::Connect(connect.clone())
            .try_encode(0x0102_0304)
            .unwrap()[..],
        &CONNECT_FRAME
    );
    let mut bytes = BytesMut::from(&CONNECT_FRAME[..]);
    let frame = CmppFrameCodec.decode(&mut bytes).unwrap().unwrap();
    assert_eq!(frame.sequence_id, 0x0102_0304);
    assert_eq!(frame.pdu, Pdu::Connect(connect));
    assert!(bytes.is_empty());
}

// 以下线包按 CMPP 2.0 的字段宽度和顺序离线构造，固定序列号为 42。
fn wire(hex: &str) -> Vec<u8> {
    hex.as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

#[test]
fn submit_wire_layout_matches_fixed_packet() {
    let submit = cmppprotocol::SubmitOptions::new("SVC", "901234", "10690001", "13800138000")
        .try_build_submits("hello")
        .unwrap()
        .remove(0);
    let expected = wire(
        "000000a4000000040000002a0000000000000000010101005356430000000000000002000000000000000000000000000000000000000000000000393031323334303130303030303000000000000000000000000000000000000000000000000000000000000000000000313036393030303100000000000000000000000000013133383030313338303030000000000000000000000568656c6c6f0000000000000000",
    );
    let pdu = Pdu::Submit(Box::new(submit));
    assert_eq!(&pdu.try_encode(42).unwrap()[..], expected.as_slice());
    let decoded = CmppFrameCodec
        .decode(&mut BytesMut::from(expected.as_slice()))
        .unwrap()
        .unwrap();
    assert_eq!(decoded.sequence_id, 42);
    assert_eq!(decoded.pdu, pdu);
}

#[test]
fn deliver_wire_layout_matches_fixed_packet() {
    let pdu = Pdu::Deliver(cmppprotocol::Deliver {
        msg_id: [0, 1, 2, 3, 4, 5, 6, 7],
        dest_id: "10690001".into(),
        service_id: "SVC".into(),
        tp_pid: 0,
        tp_udhi: 0,
        msg_fmt: 0,
        src_terminal_id: "13800138000".into(),
        registered_delivery: 0,
        msg_content: b"hello".to_vec(),
    });
    let expected = wire(
        "0000005a000000050000002a000102030405060731303639303030310000000000000000000000000053564300000000000000000000313338303031333830303000000000000000000000000568656c6c6f0000000000000000",
    );
    assert_eq!(&pdu.try_encode(42).unwrap()[..], expected.as_slice());
    let decoded = CmppFrameCodec
        .decode(&mut BytesMut::from(expected.as_slice()))
        .unwrap()
        .unwrap();
    assert_eq!(decoded.sequence_id, 42);
    assert_eq!(decoded.pdu, pdu);
}
