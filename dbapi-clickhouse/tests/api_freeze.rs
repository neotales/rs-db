//! External construction contract for `ClickHouse` telemetry policy.
use neotales_dbapi_clickhouse::ClickHouseTelemetry;

#[test]
fn telemetry_has_defaults_fluent_overrides_and_open_patterns() {
    let defaulted = ClickHouseTelemetry::default();
    let ClickHouseTelemetry {
        telemetry_enabled, ..
    } = defaulted;
    assert!(!telemetry_enabled);

    let policy = ClickHouseTelemetry::new()
        .with_telemetry_enabled(true)
        .with_sql_capture_enabled(true)
        .with_sql_hook(None)
        .with_observer(None);
    let ClickHouseTelemetry {
        telemetry_enabled,
        sql_capture_enabled,
        ..
    } = policy;
    assert!(telemetry_enabled && sql_capture_enabled);
}
