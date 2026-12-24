use crate::{Submit, decode_msg_content};

#[derive(Debug, Clone, Copy)]
pub struct Fragment {
    pub reference: u16,
    pub total: u8,
    pub number: u8,
}

/// 每个 SUBMIT 单独交给业务层，长短信按片返回。
#[derive(Debug)]
pub struct SubmitRequest {
    pub sequence_id: u32,
    pub submit: Box<Submit>,
    pub fragment: Option<Fragment>,
    pub content: String,
}

impl SubmitRequest {
    pub(super) fn new(sequence_id: u32, submit: Box<Submit>) -> Self {
        let bytes = submit.msg_content.as_slice();
        let (fragment, body) = if submit.tp_udhi == 1 {
            parse_udh(bytes).unwrap_or((None, bytes))
        } else {
            (None, bytes)
        };
        let content = decode_msg_content(submit.msg_fmt, 0, body);
        Self {
            sequence_id,
            submit,
            fragment,
            content,
        }
    }
}

// UDHL 覆盖所有信息元素，拼接信息不一定是第一个元素。
fn parse_udh(bytes: &[u8]) -> Option<(Option<Fragment>, &[u8])> {
    let (&length, data) = bytes.split_first()?;
    let (mut header, body) = data.split_at_checked(length.into())?;
    let mut fragment = None;
    while !header.is_empty() {
        let (&kind, rest) = header.split_first()?;
        let (&size, rest) = rest.split_first()?;
        let (value, tail) = rest.split_at_checked(size.into())?;
        header = tail;
        let (reference, total, number) = match (kind, value) {
            (0, [id, total, number]) => (u16::from(*id), *total, *number),
            (8, [hi, lo, total, number]) => (u16::from_be_bytes([*hi, *lo]), *total, *number),
            (0 | 8, _) => return None,
            _ => continue,
        };
        if number == 0 || number > total {
            return None;
        }
        fragment = Some(Fragment {
            reference,
            total,
            number,
        });
    }
    Some((fragment, body))
}
