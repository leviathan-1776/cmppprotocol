use super::*;

fn round_trip(pdu: Pdu, seq: u32) -> Pdu {
    let bytes = pdu.encode(seq);
    let total = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    assert_eq!(total, bytes.len());
    let header = CmppHeader {
        total_length: total as u32,
        command_id: u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]),
        sequence_id: u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]),
    };
    assert_eq!(header.sequence_id, seq);
    Pdu::decode(header, &bytes[CMPP_HEADER_LENGTH..]).unwrap()
}

#[test]
fn connect_round_trip() {
    let c = Connect::new("901234", "secret", 0x20);
    let decoded = round_trip(Pdu::Connect(c.clone()), 1);
    assert_eq!(decoded, Pdu::Connect(c));
}

#[test]
fn connect_resp_round_trip() {
    let r = ConnectResp {
        status: 0,
        authenticator_ismg: [7u8; 16],
        version: 0x20,
    };
    assert_eq!(
        round_trip(Pdu::ConnectResp(r.clone()), 2),
        Pdu::ConnectResp(r)
    );
}

#[test]
fn submit_round_trip_multi_dest() {
    let s = Submit {
        msg_id: [0u8; 8],
        pk_total: 1,
        pk_number: 1,
        registered_delivery: 1,
        msg_level: 0,
        service_id: "SVC".into(),
        fee_user_type: 2,
        fee_terminal_id: String::new(),
        tp_pid: 0,
        tp_udhi: 0,
        msg_fmt: 8,
        msg_src: "901234".into(),
        fee_type: "01".into(),
        fee_code: "000000".into(),
        valid_time: String::new(),
        at_time: String::new(),
        src_id: "10690001".into(),
        dest_terminal_ids: vec!["13800138000".into(), "13800138001".into()],
        msg_content: vec![0x4f, 0x60],
    };
    assert_eq!(
        round_trip(Pdu::Submit(Box::new(s.clone())), 3),
        Pdu::Submit(Box::new(s))
    );
}

#[test]
fn submit_resp_round_trip() {
    let r = SubmitResp {
        msg_id: [1, 2, 3, 4, 5, 6, 7, 8],
        result: 0,
    };
    assert_eq!(
        round_trip(Pdu::SubmitResp(r.clone()), 4),
        Pdu::SubmitResp(r)
    );
}

#[test]
fn deliver_report_parse() {
    let mut content = Vec::new();
    content.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]); // msg_id
    content.extend_from_slice(b"DELIVRD"); // 7
    content.extend_from_slice(b"2406061200"); // submit 10
    content.extend_from_slice(b"2406061201"); // done 10
    let mut dest = b"13800138000".to_vec();
    dest.resize(21, 0);
    content.extend_from_slice(&dest); // 21
    content.extend_from_slice(&42u32.to_be_bytes()); // seq 4

    let d = Deliver {
        msg_id: [0u8; 8],
        dest_id: "10690001".into(),
        service_id: "SVC".into(),
        tp_pid: 0,
        tp_udhi: 0,
        msg_fmt: 0,
        src_terminal_id: "13800138000".into(),
        registered_delivery: 1,
        msg_content: content,
    };
    let report = d.report().expect("应能解析 report");
    assert_eq!(report.msg_id, [1, 2, 3, 4, 5, 6, 7, 8]);
    assert_eq!(report.stat, "DELIVRD");
    assert_eq!(report.dest_terminal_id, "13800138000");
    assert_eq!(report.smsc_sequence, 42);

    let rt = round_trip(Pdu::Deliver(d.clone()), 5);
    assert_eq!(rt, Pdu::Deliver(d));
}

#[test]
fn empty_body_pdus_round_trip() {
    assert_eq!(round_trip(Pdu::ActiveTest, 6), Pdu::ActiveTest);
    assert_eq!(round_trip(Pdu::ActiveTestResp, 7), Pdu::ActiveTestResp);
    assert_eq!(round_trip(Pdu::Terminate, 8), Pdu::Terminate);
    assert_eq!(round_trip(Pdu::TerminateResp, 9), Pdu::TerminateResp);
}

#[test]
fn decode_rejects_short_body() {
    let err = SubmitResp::decode(&[0u8; 3]);
    assert!(err.is_err());
}

#[test]
fn message_id_hex_preserves_all_bytes_and_leading_zeroes() {
    for byte in 0..=u8::MAX {
        let id = [0, byte, 15, 16, 127, 128, 254, 255];
        let expected = format!("00{byte:02x}0f107f80feff");
        assert_eq!(crate::Event::msg_id_hex(&id), expected);
        let report = DeliverReport {
            msg_id: id,
            stat: String::new(),
            submit_time: String::new(),
            done_time: String::new(),
            dest_terminal_id: String::new(),
            smsc_sequence: 0,
        };
        assert_eq!(report.msg_id_hex(), expected);
    }
}
