//! Regression coverage for provider dispatch and invalidation paths.
use neotales_dbapi::{ErrorKind, Pool, QueryOptions, QuerySetting, RowLimit, TxOptions};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};

#[tokio::test]
async fn direct_fetch_all_matches_reader_in_session_and_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(dir.path().join("test.db")))
        .await
        .unwrap();
    let mut session = pool.acquire_async().await.unwrap();
    let sql = "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<1000) SELECT x FROM n";
    let rows = session
        .fetch_all_async(sql, QueryOptions::new())
        .await
        .unwrap();
    let mut reader = session.fetch_async(sql, QueryOptions::new()).await.unwrap();
    for row in &rows {
        let other = reader.next_row_async().await.unwrap().unwrap();
        assert_eq!(row.get::<i64>("x").unwrap(), other.get::<i64>("x").unwrap());
    }
    assert!(reader.next_row_async().await.unwrap().is_none());
    reader.finish_async().await.unwrap();
    drop(reader);
    let empty = session
        .fetch_all_async("SELECT 1 WHERE 0", QueryOptions::new())
        .await
        .unwrap();
    assert!(empty.is_empty());
    let options = QueryOptions::new().limit(RowLimit::new(2, 4096).unwrap());
    let direct = session
        .fetch_all_async(sql, options.clone())
        .await
        .unwrap_err()
        .kind();
    let reader = session
        .fetch_async(sql, options)
        .await
        .err()
        .unwrap()
        .kind();
    assert_eq!(direct, reader);
    let late = "SELECT CASE WHEN x = 2 THEN abs(-9223372036854775808) ELSE x END AS x FROM (SELECT 1 AS x UNION ALL SELECT 2)";
    let direct = session
        .fetch_all_async(late, QueryOptions::new())
        .await
        .unwrap_err()
        .kind();
    let reader = session
        .fetch_async(late, QueryOptions::new())
        .await
        .err()
        .unwrap()
        .kind();
    assert_eq!(direct, reader);
    let options = QueryOptions::new().limit(RowLimit::new(2000, 8).unwrap());
    let direct = session
        .fetch_all_async(sql, options.clone())
        .await
        .unwrap_err()
        .kind();
    let reader = session
        .fetch_async(sql, options)
        .await
        .err()
        .unwrap()
        .kind();
    assert_eq!(direct, reader);
    let mut tx = session.begin_async(TxOptions::default()).await.unwrap();
    assert_eq!(
        tx.fetch_all_async(sql, QueryOptions::new())
            .await
            .unwrap()
            .len(),
        1000
    );
    let direct = tx
        .fetch_all_async(late, QueryOptions::new())
        .await
        .unwrap_err()
        .kind();
    let reader = tx
        .fetch_async(late, QueryOptions::new())
        .await
        .err()
        .unwrap()
        .kind();
    assert_eq!(direct, reader);
    tx.rollback_async().await.unwrap();
}

#[tokio::test]
async fn pool_direct_fetch_all_preserves_option_and_result_contract() {
    let dir = tempfile::tempdir().unwrap();
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(dir.path().join("pool.db")))
        .await
        .unwrap();
    assert!(
        pool.fetch_all_async("SELECT 1 WHERE 0", QueryOptions::new())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        pool.fetch_all_async("SELECT 1 AS x", QueryOptions::new())
            .await
            .unwrap()[0]
            .get::<i64>("x")
            .unwrap(),
        1
    );
    let limit = RowLimit::new(1, 64).unwrap();
    assert_eq!(
        pool.fetch_all_async(
            "SELECT 1 UNION ALL SELECT 2",
            QueryOptions::new().limit(limit),
        )
        .await
        .unwrap_err()
        .kind(),
        ErrorKind::Overflow
    );
    let byte_limited = QueryOptions::new().limit(RowLimit::new(10, 1).unwrap());
    let direct_bytes = pool
        .fetch_all_async("SELECT 'more than one byte'", byte_limited.clone())
        .await
        .err()
        .unwrap()
        .kind();
    let reader_bytes = pool
        .fetch_async("SELECT 'more than one byte'", byte_limited)
        .await
        .err()
        .unwrap()
        .kind();
    assert_eq!(direct_bytes, reader_bytes);
    let late = "SELECT CASE WHEN x = 2 THEN abs(-9223372036854775808) ELSE x END AS x FROM (SELECT 1 AS x UNION ALL SELECT 2)";
    let direct_error = pool
        .fetch_all_async(late, QueryOptions::new())
        .await
        .unwrap_err()
        .kind();
    let reader_error = pool
        .fetch_async(late, QueryOptions::new())
        .await
        .err()
        .unwrap()
        .kind();
    assert_eq!(direct_error, reader_error);
    assert_eq!(
        pool.fetch_all_async("SELECT 1", QueryOptions::new().telemetry(QuerySetting::On),)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Unsupported
    );
}

#[tokio::test]
async fn trusted_scripts_are_rechecked_at_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(dir.path().join("test.db")))
        .await
        .unwrap();
    let mut session = pool.acquire_async().await.unwrap();
    for sql in [
        "\u{FEFF}PRAGMA foreign_keys = OFF",
        "SELECT 1; \u{FEFF}PRAGMA synchronous = OFF",
        "EXPLAIN \u{FEFF}PRAGMA foreign_keys = OFF",
        "EXPLAIN \u{FEFF}QUERY \u{FEFF}PLAN \u{FEFF}PRAGMA writable_schema = ON",
        "\u{FEFF}COMMIT",
        "\u{FEFF}ATTACH 'x' AS y",
        "\u{FEFF}DETACH y",
        "\u{FEFF}load_extension('x')",
        "SELECT \"load_extension\"\u{FEFF}('x')",
        "EXPLAIN PRAGMA foreign_keys = OFF",
        "EXPLAIN /*c*/ QUERY PLAN PRAGMA writable_schema = ON",
        "SELECT 1; EXPLAIN PRAGMA synchronous = OFF",
        "EXPLAIN ATTACH 'x' AS y",
        "EXPLAIN QUERY PLAN DETACH y",
        "SELECT \"load_extension\"('x')",
        "SELECT [load_extension]('x')",
        "SELECT `load_extension`('x')",
        "CREATE TABLE should_not_exist(x); PRAGMA foreign_keys=OFF",
        "CREATE TABLE should_not_exist(x); -- '\r\nCOMMIT",
        "SELECT load_extension('missing')",
        "ATTACH 'other' AS other",
        "DETACH other",
    ] {
        assert_eq!(
            session.preflight_trusted_script(sql).unwrap_err().kind(),
            ErrorKind::InvalidArgument,
            "{sql}"
        );
        assert_eq!(
            session
                .execute_trusted_script_async(sql, QueryOptions::new())
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument,
            "{sql}"
        );
    }
    let rows = session
        .fetch_all_async(
            "SELECT name FROM sqlite_master WHERE name='should_not_exist'",
            QueryOptions::new(),
        )
        .await
        .unwrap();
    assert!(rows.is_empty());
    // The BOM continues the function name, so this is not load_extension.
    assert!(
        session
            .preflight_trusted_script("SELECT load_extension\u{FEFF}('x')")
            .is_ok()
    );
    for sql in [
        "SELECT 1 AS commit\u{FEFF}suffix",
        "SELECT 1 AS pragma\u{FEFF}col",
        "SELECT 1 AS attach\u{FEFF}id",
        "SELECT '\u{FEFF}PRAGMA' AS ok",
        "SELECT 1 AS ok -- \u{FEFF}PRAGMA",
        "SELECT 1 AS \"\u{FEFF}PRAGMA\"",
        "EXPLAIN SELECT 1 AS pragma",
        "EXPLAIN QUERY PLAN SELECT 1 AS attach",
        "CREATE TABLE \"load_extension\" (id INTEGER)",
        "INSERT INTO main.\"load_extension\" (id) VALUES (1)",
        "SELECT \"load_extension\" FROM \"load_extension\"",
    ] {
        assert!(session.preflight_trusted_script(sql).is_ok(), "{sql}");
        session
            .execute_trusted_script_async(sql, QueryOptions::new())
            .await
            .unwrap();
    }
    let rows = session
        .fetch_all_async(
            "SELECT id FROM main.\"load_extension\"",
            QueryOptions::new(),
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<i64>("id").unwrap(), 1);
}

#[tokio::test]
async fn schema_invalidation_is_permanent() {
    let dir = tempfile::tempdir().unwrap();
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(dir.path().join("test.db")))
        .await
        .unwrap();
    let mut session = pool.acquire_async().await.unwrap();
    assert!(session.supports_schema_session_invalidation());
    session.invalidate_schema_session();
    for _ in 0..2 {
        assert_eq!(
            session
                .fetch_all_async("SELECT 1", QueryOptions::new())
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Connection
        );
    }
}
