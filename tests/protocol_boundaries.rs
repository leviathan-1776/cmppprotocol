use bytes::BytesMut;
use cmppprotocol::{
    CmppFrameCodec, Connect, ConnectResp, Deliver, DeliverResp, Pdu, SubmitOptions, SubmitResp,
};
use tokio_util::codec::Decoder;

fn samples() -> Vec<Pdu> {
    vec![
        Pdu::Connect(Connect {
            source_addr: "901234".into(),
            authenticator_source: [0; 16],
            version: 0x20,
            timestamp: 102_030_405,
        }),
        Pdu::ConnectResp(ConnectResp {
            status: 0,
            authenticator_ismg: [0; 16],
            version: 0x20,
        }),
        Pdu::Submit(Box::new(
            SubmitOptions::new("SVC", "901234", "10690001", "13800138000")
                .try_build_submits("hello")
                .unwrap()
                .remove(0),
        )),
        Pdu::SubmitResp(SubmitResp {
            msg_id: [1; 8],
            result: 0,
        }),
        Pdu::Deliver(Deliver {
            msg_id: [1; 8],
            dest_id: "10690001".into(),
            service_id: "SVC".into(),
            tp_pid: 0,
            tp_udhi: 0,
            msg_fmt: 0,
            src_terminal_id: "13800138000".into(),
            registered_delivery: 0,
            msg_content: b"hello".to_vec(),
        }),
        Pdu::DeliverResp(DeliverResp {
            msg_id: [1; 8],
            result: 0,
        }),
        Pdu::ActiveTest,
        Pdu::ActiveTestResp,
        Pdu::Terminate,
        Pdu::TerminateResp,
    ]
}

fn header(packet: &[u8]) -> cmppprotocol::CmppHeader {
    cmppprotocol::CmppHeader {
        total_length: u32::from_be_bytes(packet[0..4].try_into().unwrap()),
        command_id: u32::from_be_bytes(packet[4..8].try_into().unwrap()),
        sequence_id: u32::from_be_bytes(packet[8..12].try_into().unwrap()),
    }
}

#[test]
fn every_frame_split_waits_without_consuming_partial_bytes() {
    for pdu in samples() {
        let packet = pdu.try_encode(42).unwrap();
        for split in 0..packet.len() {
            let mut partial = BytesMut::from(&packet[..split]);
            assert!(CmppFrameCodec.decode(&mut partial).unwrap().is_none());
            assert_eq!(&partial[..], &packet[..split]);
            partial.extend_from_slice(&packet[split..]);
            assert_eq!(
                CmppFrameCodec.decode(&mut partial).unwrap().unwrap().pdu,
                pdu
            );
            assert!(partial.is_empty());
        }
    }
}

#[test]
fn all_pdu_bodies_reject_truncation_and_trailing_bytes() {
    for pdu in samples() {
        let packet = pdu.try_encode(1).unwrap();
        let h = header(&packet);
        let body = &packet[12..];
        for end in 0..body.len() {
            assert!(
                Pdu::decode(h, &body[..end]).is_err(),
                "command={} end={end}",
                h.command_id
            );
        }
        let mut trailing = body.to_vec();
        trailing.push(0);
        assert!(Pdu::decode(h, &trailing).is_err());
    }
}

#[test]
fn incomplete_eof_invalid_headers_and_unknown_commands_are_errors() {
    for length in [0_u32, 11, u32::MAX] {
        let mut packet = BytesMut::from(&[0_u8; 12][..]);
        packet[..4].copy_from_slice(&length.to_be_bytes());
        assert!(CmppFrameCodec.decode(&mut packet).is_err());
    }
    let mut unknown = BytesMut::from(&[0, 0, 0, 12, 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 1][..]);
    assert!(CmppFrameCodec.decode(&mut unknown).is_err());
    let packet = Pdu::ActiveTestResp.try_encode(1).unwrap();
    for end in 1..packet.len() {
        assert!(
            CmppFrameCodec
                .decode_eof(&mut BytesMut::from(&packet[..end]))
                .is_err()
        );
    }
}

#[test]
fn embedded_counts_cannot_read_beyond_the_body() {
    for pdu in samples() {
        let offset = match &pdu {
            Pdu::Submit(_) => 116, // CMPP 2.0 DestUsr_tl
            Pdu::Deliver(_) => 64, // CMPP 2.0 Msg_Length
            _ => continue,
        };
        let packet = pdu.try_encode(1).unwrap();
        let mut body = packet[12..].to_vec();
        body[offset] = 255;
        assert!(Pdu::decode(header(&packet), &body).is_err());
    }
}

#[test]
fn eight_bit_encode_lengths_accept_maximum_and_reject_overflow() {
    let mut submit = SubmitOptions::new("SVC", "901234", "10690001", "13800138000")
        .try_build_submits("hello")
        .unwrap()
        .remove(0);
    submit.dest_terminal_ids = vec!["13800138000".into(); 255];
    submit.msg_content = vec![0; 255];
    assert!(Pdu::Submit(Box::new(submit.clone())).try_encode(1).is_ok());
    submit.dest_terminal_ids.push("13800138001".into());
    assert!(Pdu::Submit(Box::new(submit.clone())).try_encode(1).is_err());
    submit.dest_terminal_ids.pop();
    submit.msg_content.push(0);
    assert!(Pdu::Submit(Box::new(submit)).try_encode(1).is_err());
    let Pdu::Deliver(mut deliver) = samples().remove(4) else {
        unreachable!()
    };
    deliver.msg_content = vec![0; 255];
    assert!(Pdu::Deliver(deliver.clone()).try_encode(1).is_ok());
    deliver.msg_content.push(0);
    assert!(Pdu::Deliver(deliver).try_encode(1).is_err());
}
