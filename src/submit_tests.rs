use super::*;

#[test]
fn short_ascii_is_single_segment() {
    let opts = SubmitOptions::new("SVC", "901234", "10690001", "13800138000");
    let submits = opts.build_submits("hello");
    assert_eq!(submits.len(), 1);
    assert_eq!(submits[0].pk_total, 1);
    assert_eq!(submits[0].tp_udhi, 0);
    assert_eq!(submits[0].registered_delivery, 1);
    assert_eq!(
        submits[0].dest_terminal_ids,
        vec!["13800138000".to_string()]
    );
}

#[test]
fn long_chinese_splits() {
    let opts = SubmitOptions::new("SVC", "901234", "10690001", "13800138000");
    let content: String = "中".repeat(100);
    let submits = opts.build_submits(&content);
    assert!(submits.len() >= 2);
    for (i, s) in submits.iter().enumerate() {
        assert_eq!(s.tp_udhi, 1);
        assert_eq!(s.pk_number as usize, i + 1);
        assert_eq!(s.pk_total as usize, submits.len());
    }
}
