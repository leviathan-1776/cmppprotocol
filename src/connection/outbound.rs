//! 出站消息的互斥用途及其写后动作。
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use bytes::Bytes;
use tokio::sync::oneshot;

use super::{Event, EventTicket, HeartbeatAttemptKey, SubmitAttemptKey};

pub(super) struct Outbound {
    pub(super) packet: Bytes,
    pub(super) kind: OutboundKind,
}

pub(super) enum OutboundKind {
    Control,
    Submit(SubmitAttemptKey),
    Heartbeat(HeartbeatAttemptKey),
    DeliverResponse {
        started_at: Instant,
        ticket: EventTicket,
        event: Event,
    },
    LocalTerminate {
        written_flag: Arc<AtomicBool>,
        written_tx: oneshot::Sender<()>,
    },
    PeerTerminateResponse {
        written_tx: oneshot::Sender<()>,
    },
    SubmitDrain {
        written_tx: oneshot::Sender<()>,
    },
}

impl Outbound {
    pub(super) fn plain(packet: Bytes) -> Self {
        Self {
            packet,
            kind: OutboundKind::Control,
        }
    }

    pub(super) fn submit(packet: Bytes, key: SubmitAttemptKey) -> Self {
        Self {
            packet,
            kind: OutboundKind::Submit(key),
        }
    }

    pub(super) fn heartbeat(packet: Bytes, key: HeartbeatAttemptKey) -> Self {
        Self {
            packet,
            kind: OutboundKind::Heartbeat(key),
        }
    }

    pub(super) fn event_after_write(
        packet: Bytes,
        started_at: Instant,
        ticket: EventTicket,
        event: Event,
    ) -> Self {
        Self {
            packet,
            kind: OutboundKind::DeliverResponse {
                started_at,
                ticket,
                event,
            },
        }
    }

    pub(super) fn local_terminate(
        packet: Bytes,
        written_flag: Arc<AtomicBool>,
    ) -> (Self, oneshot::Receiver<()>) {
        let (written_tx, written_rx) = oneshot::channel();
        (
            Self {
                packet,
                kind: OutboundKind::LocalTerminate {
                    written_flag,
                    written_tx,
                },
            },
            written_rx,
        )
    }

    pub(super) fn peer_terminate_response(packet: Bytes) -> (Self, oneshot::Receiver<()>) {
        let (written_tx, written_rx) = oneshot::channel();
        (
            Self {
                packet,
                kind: OutboundKind::PeerTerminateResponse { written_tx },
            },
            written_rx,
        )
    }

    pub(super) fn submit_drain_marker() -> (Self, oneshot::Receiver<()>) {
        let (written_tx, written_rx) = oneshot::channel();
        (
            Self {
                packet: Bytes::new(),
                kind: OutboundKind::SubmitDrain { written_tx },
            },
            written_rx,
        )
    }

    pub(super) fn submit_attempt(&self) -> Option<SubmitAttemptKey> {
        match self.kind {
            OutboundKind::Submit(key) => Some(key),
            _ => None,
        }
    }

    pub(super) fn heartbeat_attempt(&self) -> Option<HeartbeatAttemptKey> {
        match self.kind {
            OutboundKind::Heartbeat(key) => Some(key),
            _ => None,
        }
    }

    pub(super) fn response_budget_started_at(&self) -> Option<Instant> {
        match self.kind {
            OutboundKind::DeliverResponse { started_at, .. } => Some(started_at),
            _ => None,
        }
    }
}
