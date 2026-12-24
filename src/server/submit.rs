use crate::{Submit, decode_msg_content};

/// 从上行 SUBMIT 的 UDH 中解析出的长短信分片信息。
///
/// 支持 8 位和 16 位引用号的拼接信息元素（IEI `0x00` / `0x08`）。当 UDH 无法解析、
/// 不含受支持的拼接元素或片号越界时，[`SubmitRequest::fragment`] 为 `None`，原始
/// `msg_content` 保留在 `submit` 中。
#[derive(Debug, Clone, Copy)]
pub struct Fragment {
    /// 长短信引用号（8 位 IE 扩展到 `u16`，16 位 IE 保持原值）。
    pub reference: u16,
    /// 总分片数。
    pub total: u8,
    /// 当前片号，从 1 开始。
    pub number: u8,
}

/// 每个 SUBMIT 单独交给业务层，长短信按片返回。
#[derive(Debug)]
pub struct SubmitRequest {
    /// 客户端请求的序列号，应答时沿用以关联 SUBMIT_RESP。
    pub sequence_id: u32,
    /// 原始 SUBMIT PDU（保留原始 `msg_content`、`tp_udhi` 和 `msg_fmt` 等字段）。
    pub submit: Box<Submit>,
    /// 从 UDH 解析出的分片信息；非长短信、未设置 UDH 或 UDH 不受支持时为 `None`。
    pub fragment: Option<Fragment>,
    /// 按 `submit.msg_fmt` 解码并已剥离受支持 UDH 前缀后的正文；解码采用有损策略。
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
