//! # cmppprotocol
//!
//! CMPP 2.0 客户端与服务端协议库。服务端从 [`server::ServerConnection::accept`] 开始。
//!
//! 功能特性：
//! - Typed [`Pdu`] model，支持二进制 encode/decode（[`pdu`]），并提供 `tokio_util`
//!   [`CmppFrameCodec`]，用于简洁地对 TCP streams 进行 framing。
//! - Async [`CmppConnection`]，包含 non-blocking [`CmppConnection::submit`]
//!   （仅在 sliding-window backpressure 时等待）和用于接收所有 response 的 [`Event`] stream；
//!   它会执行登录 handshake（含 authenticator 校验）、timeout 后重传、发送 ACTIVE_TEST heartbeat，
//!   并使用 TERMINATE 优雅拆除 link。
//! - Charset encoding 和 long-SMS UDH splitting（[`encoding`]）。
//! - 通过 [`SubmitOptions`] 便捷构造 message。
//!
//! ## 快速开始
//!
//! 完整示例与 `examples/send_sms.rs` 共用源文件，并作为文档示例编译。
//! 它先启动事件消费，等待各分片提交终态，再关闭连接并等待事件排空。
//! SUBMIT_RESP 表示网关提交响应；短信送达状态仍由 DELIVER 报告表示。
#![doc = concat!("```no_run\n", include_str!("../examples/send_sms.rs"), "\n```")]

mod codec;
mod config;
mod connection;
mod error;
mod msg_id;
mod types;

pub mod encoding;
pub mod pdu;
pub mod server;
pub mod submit;

pub use codec::CmppFrameCodec;
pub use config::{CmppConfig, CmppProtocolParams};
pub use connection::{CloseError, CmppConnection, ConnectionMetrics, Event};
pub use encoding::decode_msg_content;
pub use error::{Error, Result};
pub use msg_id::MsgIdGenerator;
pub use pdu::{
    Connect, ConnectResp, Deliver, DeliverReport, DeliverResp, Frame, Pdu, Submit, SubmitResp,
    compute_authenticator_ismg, compute_authenticator_source,
};
pub use submit::SubmitOptions;
pub use types::{
    CMPP_ACTIVE_TEST, CMPP_ACTIVE_TEST_RESP, CMPP_CONNECT, CMPP_CONNECT_RESP, CMPP_DELIVER, CMPP_DELIVER_RESP,
    CMPP_HEADER_LENGTH, CMPP_SUBMIT, CMPP_SUBMIT_RESP, CMPP_TERMINATE, CMPP_TERMINATE_RESP, CMPP_VERSION_20,
    CmppHeader,
};
