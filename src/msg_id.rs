use crate::{Error, Result};
use std::sync::atomic::{AtomicU16, Ordering};

/// CMPP 2.0 消息标识生成器。同一网关的会话应共享同一个实例。
///
/// `Msg_Id` 由月、日、时、分、秒、22 位网关编号和 16 位循环序号按位组成；同一秒内
/// 序号回绕、重启进程或跨实例共享同一网关编号时可能产生重复标识。需要跨进程唯一性
/// 时应由业务层协调网关编号并自行校验或生成 `Msg_Id`。
pub struct MsgIdGenerator {
    gateway_id: u32,
    sequence: AtomicU16,
}

impl MsgIdGenerator {
    /// 使用 22 位网关编号（`0..=4194303`）创建生成器，初始序号为 0。
    ///
    /// # Errors
    ///
    /// `gateway_id >= 1 << 22` 时返回 [`Error::Config`]。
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
    ///
    /// 时间部分使用固定 UTC+8 时区；序号通过原子递增生成，回绕到 0 后继续使用。
    pub fn next(&self) -> [u8; 8] {
        let now = jiff::Timestamp::now()
            .to_zoned_datetime(jiff::tz::TimeZone::fixed(jiff::tz::offset(8)));
        let time = (now.month() as u64) << 22
            | (now.day() as u64) << 17
            | (now.hour() as u64) << 12
            | (now.minute() as u64) << 6
            | now.second() as u64;
        let seq = self.sequence.fetch_add(1, Ordering::Relaxed);
        (time << 38 | u64::from(self.gateway_id) << 16 | u64::from(seq)).to_be_bytes()
    }
}
