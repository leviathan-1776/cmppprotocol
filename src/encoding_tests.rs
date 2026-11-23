use super::*;

#[test]
fn ascii_single_segment() {
    let segs = split_content("hello world");
    assert_eq!(segs.len(), 1);
    assert_eq!(segs[0].msg_fmt, MSG_FMT_ASCII);
    assert_eq!(segs[0].tp_udhi, 0);
    assert_eq!(segs[0].content, b"hello world");
}

#[test]
fn chinese_single_segment_ucs2() {
    let segs = split_content("你好");
    assert_eq!(segs.len(), 1);
    assert_eq!(segs[0].msg_fmt, MSG_FMT_UCS2);
    assert_eq!(segs[0].content, vec![0x4f, 0x60, 0x59, 0x7d]);
}

#[test]
fn long_chinese_splits_with_udh() {
    // 71 个中文字符 => 142 UCS2 bytes => 必须拆分（单条上限为 70 个字符）。
    let content: String = "中".repeat(71);
    let segs = split_content(&content);
    assert!(segs.len() >= 2);
    let total = segs[0].pk_total;
    for (i, seg) in segs.iter().enumerate() {
        assert_eq!(seg.tp_udhi, 1);
        assert_eq!(seg.pk_total, total);
        assert_eq!(seg.pk_number as usize, i + 1);
        // 存在 UDH header，且 payload 在限制范围内。
        assert_eq!(&seg.content[0..3], &[0x05, 0x00, 0x03]);
        assert!(seg.content.len() <= SINGLE_MAX_BYTES);
    }
}

#[test]
fn surrogate_pair_not_split() {
    // Emoji 是 non-BMP 字符（surrogate pair，在 UCS2 中为 4 bytes）。重复足够多次以触发拆分，
    // 并确保每个 segment 的 payload 保持 4-byte 对齐。
    let content: String = "\u{1F600}".repeat(40);
    let segs = split_content(&content);
    assert!(segs.len() >= 2);
    for seg in &segs {
        // payload（content 减去 6-byte UDH）必须是 4 bytes 的倍数
        let payload = seg.content.len() - 6;
        assert_eq!(payload % 4, 0);
    }
}
