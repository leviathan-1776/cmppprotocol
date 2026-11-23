use bytes::BytesMut;
use cmppprotocol::encoding::{SmsEncoding, encode_content, try_encode_content};
use cmppprotocol::{
    CMPP_VERSION_20, CmppConfig, CmppFrameCodec, CmppProtocolParams, Connect, Deliver, Error,
    Frame, Pdu, Submit, SubmitOptions,
};
use tokio_util::codec::Encoder;

#[test]
fn explicit_encodings_preserve_content_or_report_unrepresentable_characters() {
    assert_eq!(
        try_encode_content("A\0\x7f", SmsEncoding::Ascii).unwrap(),
        b"A\0\x7f"
    );
    for text in ["中", "é", "\u{1f600}"] {
        assert!(matches!(
            try_encode_content(text, SmsEncoding::Ascii),
            Err(Error::Config(_))
        ));
    }
    assert_eq!(
        try_encode_content("你好", SmsEncoding::Gbk).unwrap(),
        [0xc4, 0xe3, 0xba, 0xc3]
    );
    assert!(matches!(
        try_encode_content("你好\u{1f600}", SmsEncoding::Gbk),
        Err(Error::Config(_))
    ));
    assert_eq!(
        try_encode_content("中\u{1f600}", SmsEncoding::Ucs2).unwrap(),
        [0x4e, 0x2d, 0xd8, 0x3d, 0xde, 0x00]
    );
    for encoding in [SmsEncoding::Ascii, SmsEncoding::Gbk, SmsEncoding::Ucs2] {
        assert!(try_encode_content("", encoding).unwrap().is_empty());
    }
}

#[test]
#[should_panic(expected = "内容无法无损编码为指定字符集")]
fn legacy_encoder_rejects_lossy_input() {
    encode_content("中", SmsEncoding::Ascii);
}

#[test]
fn config_debug_redacts_password_in_both_formats() {
    let config = CmppConfig {
        host: "127.0.0.1".into(),
        port: 7890,
        account: "901234".into(),
        password: "debug-must-never-expose-this-secret".into(),
        version: CMPP_VERSION_20,
        protocol_params: CmppProtocolParams::default(),
    };
    for debug in [format!("{config:?}"), format!("{config:#?}")] {
        assert!(!debug.contains(&config.password));
        assert!(debug.contains("<redacted>"));
        assert!(debug.contains(&config.host));
        assert!(debug.contains(&config.account));
    }
}

fn submit() -> Submit {
    SubmitOptions::new("SVC", "901234", "10690001", "13800138000")
        .try_build_submits("hello")
        .unwrap()
        .remove(0)
}

#[test]
fn submit_fixed_fields_accept_exact_width_and_reject_invalid_values() {
    type Field = fn(&mut Submit) -> &mut String;
    let fields: [(usize, Field); 9] = [
        (10, |p| &mut p.service_id),
        (21, |p| &mut p.fee_terminal_id),
        (6, |p| &mut p.msg_src),
        (2, |p| &mut p.fee_type),
        (6, |p| &mut p.fee_code),
        (17, |p| &mut p.valid_time),
        (17, |p| &mut p.at_time),
        (21, |p| &mut p.src_id),
        (21, |p| &mut p.dest_terminal_ids[0]),
    ];
    for (width, field) in fields {
        let mut valid = submit();
        *field(&mut valid) = "1".repeat(width);
        assert!(Pdu::Submit(Box::new(valid)).try_encode(1).is_ok());
        for invalid in ["1".repeat(width + 1), "中".into(), "A\0B".into()] {
            let mut pdu = submit();
            *field(&mut pdu) = invalid;
            assert!(matches!(
                Pdu::Submit(Box::new(pdu)).try_encode(1),
                Err(Error::Config(_))
            ));
        }
    }
}

#[test]
fn connect_and_deliver_fixed_fields_reject_invalid_values() {
    for source in ["1234567", "中", "A\0B"] {
        let connect = Connect::new(source, "secret", CMPP_VERSION_20);
        assert!(matches!(
            Pdu::Connect(connect).try_encode(1),
            Err(Error::Config(_))
        ));
    }
    assert!(
        Pdu::Connect(Connect::new("123456", "secret", CMPP_VERSION_20))
            .try_encode(1)
            .is_ok()
    );

    type Field = fn(&mut Deliver) -> &mut String;
    let fields: [(usize, Field); 3] = [
        (21, |p| &mut p.dest_id),
        (10, |p| &mut p.service_id),
        (21, |p| &mut p.src_terminal_id),
    ];
    let base = Deliver {
        msg_id: [0; 8],
        dest_id: "10690001".into(),
        service_id: "SVC".into(),
        tp_pid: 0,
        tp_udhi: 0,
        msg_fmt: 0,
        src_terminal_id: "13800138000".into(),
        registered_delivery: 0,
        msg_content: b"hello".to_vec(),
    };
    for (width, field) in fields {
        let mut valid = base.clone();
        *field(&mut valid) = "1".repeat(width);
        assert!(Pdu::Deliver(valid).try_encode(1).is_ok());
        for invalid in ["1".repeat(width + 1), "中".into(), "A\0B".into()] {
            let mut pdu = base.clone();
            *field(&mut pdu) = invalid;
            assert!(matches!(
                Pdu::Deliver(pdu).try_encode(1),
                Err(Error::Config(_))
            ));
        }
    }
}

#[test]
fn invalid_routing_is_rejected_by_builder_and_codec_without_partial_output() {
    let options = SubmitOptions::new("SVC", "901234", "1".repeat(22), "13800138000");
    assert!(matches!(
        options.try_build_submits("hello"),
        Err(Error::Config(_))
    ));
    let mut invalid = submit();
    invalid.dest_terminal_ids[0].push_str("12345678901");
    let mut buffer = BytesMut::from(&b"prefix"[..]);
    let result = CmppFrameCodec.encode(Frame::new(1, Pdu::Submit(Box::new(invalid))), &mut buffer);
    assert!(matches!(result, Err(Error::Config(_))));
    assert_eq!(&buffer[..], b"prefix");
}
