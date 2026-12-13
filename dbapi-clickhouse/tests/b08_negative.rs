//! Offline checks of the native provider's no-count statement gate.
use neotales_dbapi_clickhouse::validate_no_count_statement;

#[test]
fn clickhouse_native_write_validator_refuses_multiple_units() {
    assert!(validate_no_count_statement("CREATE TABLE a (n Int64) ENGINE=Memory", &[]).is_ok());
    for sql in [
        "CREATE TABLE a (n Int64) ENGINE=Memory; DROP TABLE a",
        "DROP TABLE a; DROP TABLE b",
    ] {
        assert!(validate_no_count_statement(sql, &[]).is_err());
    }
}
