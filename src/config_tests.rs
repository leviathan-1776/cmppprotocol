use super::*;

#[test]
fn tuning_limits_reject_invalid_values_before_connect() {
    let defaults = CmppProtocolParams::default();
    assert!(defaults.validate().is_ok());
    for params in [
        CmppProtocolParams {
            event_spool_capacity: 0,
            ..defaults.clone()
        },
        CmppProtocolParams {
            event_spool_capacity: MAX_WINDOW_SIZE + 1,
            ..defaults.clone()
        },
        CmppProtocolParams {
            write_batch_max_frames: 0,
            ..defaults.clone()
        },
        CmppProtocolParams {
            write_batch_max_frames: MAX_WINDOW_SIZE + 1,
            ..defaults.clone()
        },
        CmppProtocolParams {
            write_batch_max_bytes: 0,
            ..defaults.clone()
        },
        CmppProtocolParams {
            event_backpressure_timeout_ms: 0,
            ..defaults.clone()
        },
        CmppProtocolParams {
            tcp_keepalive_secs: Some(0),
            ..defaults.clone()
        },
        CmppProtocolParams {
            tcp_keepalive_secs: Some(u64::MAX),
            ..defaults.clone()
        },
        CmppProtocolParams {
            tcp_keepalive_interval_secs: 0,
            ..defaults.clone()
        },
    ] {
        assert!(params.validate().is_err(), "配置应被拒绝: {:?}", params);
    }
    assert!(
        CmppProtocolParams {
            tcp_keepalive_secs: None,
            tcp_keepalive_interval_secs: 0,
            event_spool_capacity: 1,
            write_batch_max_frames: 1,
            write_batch_max_bytes: 1,
            ..defaults
        }
        .validate()
        .is_ok()
    );
}
