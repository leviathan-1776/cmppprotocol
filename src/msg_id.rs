use crate::{Error, Result};
use std::sync::atomic::{AtomicU16, Ordering};

/// CMPP 2.0 消息标识生成器。同一网关的会话应共享同一个实例。
pub struct MsgIdGenerator {
    gateway_id: u32,
    sequence: AtomicU16,
}

impl MsgIdGenerator {
    pub fn new(gateway_id: u32) -> Result<Self> {
        if gateway_id >= 1 << 22 {
            return Err(Error::Config("网关编号超出 22 位".into()));
        }
        Ok(Self {
            gateway_id,
            sequence: AtomicU16::new(0),
        })
    }

    /// 按北京时间、22 位网关编号、16 位循环序号生成网络字节序 Msg_Id。
    pub fn next(&self) -> [u8; 8] {
        let now = jiff::Timestamp::now().to_zoned_datetime(jiff::tz::TimeZone::fixed(jiff::tz::offset(8)));
        let time = (now.month() as u64) << 22
            | (now.day() as u64) << 17
            | (now.hour() as u64) << 12
            | (now.minute() as u64) << 6
            | now.second() as u64;
        let seq = self.sequence.fetch_add(1, Ordering::Relaxed);
        (time << 38 | u64::from(self.gateway_id) << 16 | u64::from(seq)).to_be_bytes()
    }
}
