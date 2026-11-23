use super::*;

#[test]
fn retryability_classification() {
    assert!(Error::Io(std::io::Error::other("boom")).is_retryable());
    assert!(Error::Timeout.is_retryable());
    assert!(Error::Connect("refused".into()).is_retryable());
    assert!(Error::Closed.is_retryable());
    assert!(Error::ChannelClosed.is_retryable());
    assert!(Error::Terminated.is_retryable());
    assert!(Error::ResourceExhausted("udh".into()).is_retryable());
    assert!(!Error::Auth(3).is_retryable());
    assert!(!Error::AuthenticatorMismatch.is_retryable());
    assert!(!Error::Decode("bad".into()).is_retryable());
    assert!(!Error::Config("bad".into()).is_retryable());
    assert!(
        Error::PartialSubmit {
            sequence_ids: vec![1],
            source: Box::new(Error::Closed),
        }
        .is_retryable()
    );
    assert!(
        !Error::PartialSubmit {
            sequence_ids: vec![1],
            source: Box::new(Error::Auth(1)),
        }
        .is_retryable()
    );
}
