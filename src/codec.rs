//! 将 TCP byte stream framing 为 typed [`Pdu`] 的 `tokio_util` codec。

use crate::error::Error;
use crate::pdu::{Frame, Pdu};
use crate::types::{CMPP_HEADER_LENGTH, CMPP_MAX_MESSAGE_LENGTH, CmppHeader};
use bytes::BytesMut;
use tokio_util::codec::{Decoder, Encoder};

/// CMPP frame codec：处理半包/不完整读取和 length-prefixed framing，
/// 并将每个完整 frame decode 为 [`Frame`]（sequence id + [`Pdu`]）。
#[derive(Debug, Default, Clone, Copy)]
pub struct CmppFrameCodec;

impl Decoder for CmppFrameCodec {
    type Item = Frame;
    type Error = Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.len() < CMPP_HEADER_LENGTH {
            src.reserve(CMPP_HEADER_LENGTH.saturating_sub(src.len()));
            return Ok(None);
        }

        let total_length = u32::from_be_bytes([src[0], src[1], src[2], src[3]]) as usize;

        if !(CMPP_HEADER_LENGTH..=CMPP_MAX_MESSAGE_LENGTH).contains(&total_length) {
            return Err(Error::Decode(format!(
                "message length 无效: {}，期望范围 [{}, {}]",
                total_length, CMPP_HEADER_LENGTH, CMPP_MAX_MESSAGE_LENGTH
            )));
        }

        if src.len() < total_length {
            let needed = total_length - src.len();
            src.reserve(needed.min(crate::types::CODEC_INITIAL_CAPACITY));
            return Ok(None);
        }

        let header = CmppHeader {
            total_length: total_length as u32,
            command_id: u32::from_be_bytes([src[4], src[5], src[6], src[7]]),
            sequence_id: u32::from_be_bytes([src[8], src[9], src[10], src[11]]),
        };

        let raw = src.split_to(total_length);
        let pdu = Pdu::decode(header, &raw[CMPP_HEADER_LENGTH..])?;
        Ok(Some(Frame::new(header.sequence_id, pdu)))
    }
}

/// 将 [`Frame`] encode 到 buffer，形成完整 CMPP message。
impl Encoder<Frame> for CmppFrameCodec {
    type Error = Error;

    fn encode(&mut self, item: Frame, dst: &mut BytesMut) -> Result<(), Self::Error> {
        item.try_encode_into(dst)
    }
}

#[cfg(test)]
#[path = "codec_tests.rs"]
mod tests;
