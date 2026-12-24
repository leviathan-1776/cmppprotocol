use cmppprotocol::encoding::{decode_msg_content, try_split_content};
use cmppprotocol::{Error, SubmitOptions};

#[test]
fn single_part_boundary_and_mixed_unicode_reassemble_exactly() {
    for (text, expected) in [
        (String::new(), Some(1)),
        ("a".repeat(140), Some(1)),
        ("a".repeat(141), Some(2)),
        ("中".repeat(70), Some(1)),
        ("中".repeat(71), Some(2)),
        (
            format!("{}😀中A{}", "中".repeat(66), "😀A中".repeat(60)),
            None,
        ),
    ] {
        let parts = try_split_content(&text).unwrap();
        // 混合字符主要验证字符边界与精确重组，不依赖估算出的分片数量。
        if let Some(expected) = expected {
            assert_eq!(parts.len(), expected);
        }
        let mut restored = String::new();
        let reference = parts
            .first()
            .and_then(|p| (p.tp_udhi == 1).then(|| p.content[3]));
        for (i, part) in parts.iter().enumerate() {
            assert!(part.content.len() <= 140);
            assert_eq!(part.pk_total as usize, parts.len());
            assert_eq!(part.pk_number as usize, i + 1);
            if parts.len() > 1 {
                assert_eq!(&part.content[..3], &[5, 0, 3]);
                assert_eq!(Some(part.content[3]), reference);
                assert_eq!(part.content[4], part.pk_total);
                assert_eq!(part.content[5], part.pk_number);
            }
            let decoded = decode_msg_content(part.msg_fmt, part.tp_udhi, &part.content);
            assert!(!decoded.contains('\u{fffd}'));
            restored.push_str(&decoded);
        }
        assert_eq!(restored, text);
    }
}

#[test]
fn multipart_count_accepts_255_and_rejects_256() {
    for (unit, per_part) in [("a", 134), ("中", 67)] {
        let maximum = unit.repeat(per_part * 255);
        assert_eq!(try_split_content(&maximum).unwrap().len(), 255);
        assert!(matches!(
            try_split_content(&(maximum + unit)),
            Err(Error::Config(_))
        ));
    }
}

#[test]
fn short_submit_preserves_validation_errors() {
    let valid = SubmitOptions::new("SVC", "901234", "10690001", "13800138000");
    assert!(valid.try_build_short_submit("hello").unwrap().is_some());
    assert!(
        valid
            .try_build_short_submit(&"a".repeat(141))
            .unwrap()
            .is_none()
    );
    let invalid = SubmitOptions::new("service-too-long", "901234", "10690001", "13800138000");
    assert!(matches!(
        invalid.try_build_short_submit("hello"),
        Err(Error::Config(_))
    ));
    assert!(invalid.build_short_submit("hello").is_none());
}

#[test]
fn decode_handles_empty_truncated_and_unknown_formats_without_panicking() {
    assert_eq!(decode_msg_content(8, 0, &[0x4e, 0x2d]), "中");
    assert_eq!(decode_msg_content(15, 0, &[0xc4, 0xe3, 0xba, 0xc3]), "你好");
    assert_eq!(decode_msg_content(255, 0, b"raw"), "raw");
    for format in [0, 8, 15, 255] {
        for udhi in [0, 1] {
            for length in 0..16 {
                let _ = decode_msg_content(format, udhi, &vec![0xff; length]);
            }
        }
    }
}
