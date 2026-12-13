//! External construction of open classifier and event payloads.
use neotales_dbapi::ErrorKind;
use neotales_dbapi_resilience::{FailureDisposition, ResilienceEvent, RetryContext};

#[test]
fn classifiers_and_event_payloads_are_constructible_externally() {
    let retryable = FailureDisposition::retryable(false);
    let permanent = FailureDisposition::permanent(true);
    assert!(retryable.is_retryable());
    assert!(!permanent.is_retryable());
    assert!(permanent.trips_breaker());
    let event = ResilienceEvent::attempt_failed(
        RetryContext::Read,
        ErrorKind::Unsupported,
        None,
        None,
        false,
    );
    let retrying = match event {
        ResilienceEvent::AttemptFailed { will_retry, .. } => will_retry,
        _ => false,
    };
    assert!(!retrying);
    assert!(matches!(
        ResilienceEvent::breaker_rejected(None),
        ResilienceEvent::BreakerRejected { .. }
    ));
    assert!(matches!(
        ResilienceEvent::bulkhead_rejected(None),
        ResilienceEvent::BulkheadRejected { .. }
    ));
    assert!(matches!(
        ResilienceEvent::rate_limited(None),
        ResilienceEvent::RateLimited { .. }
    ));
}
