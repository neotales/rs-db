//! Provider identity, checkout isolation and cached schema regressions.
use std::time::Duration;

use neotales_dbapi::{ErrorKind, Pool, QueryOptions, RowLimit};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};

fn options() -> QueryOptions {
    QueryOptions::new().limit(RowLimit::new(10, 4096).unwrap())
}

#[tokio::test]
async fn literal_reserved_prefix_does_not_preserve_user_temp_table() {
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
        .await
        .unwrap();
    {
        let mut first = pool.acquire_async().await.unwrap();
        first
            .execute_async(
                "CREATE TEMP TABLE sqliteCache (id INTEGER)",
                QueryOptions::new(),
            )
            .await
            .unwrap();
    }
    let mut second = pool.acquire_async().await.unwrap();
    assert!(
        second
            .fetch_all_async(
                "SELECT name FROM sqlite_temp_master WHERE name='sqliteCache'",
                options()
            )
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn private_memory_survives_clean_rejection() {
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
        .await
        .unwrap();
    {
        let mut session = pool.acquire_async().await.unwrap();
        session
            .execute_async(
                "CREATE TABLE t (id INTEGER PRIMARY KEY)",
                QueryOptions::new(),
            )
            .await
            .unwrap();
        session
            .execute_async("INSERT INTO t VALUES (1)", QueryOptions::new())
            .await
            .unwrap();
        assert_eq!(
            session
                .execute_async("INSERT INTO t VALUES (1)", QueryOptions::new())
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Constraint
        );
    }
    let mut session = pool.acquire_async().await.unwrap();
    let mut reader = session
        .fetch_async("SELECT id FROM t", options())
        .await
        .unwrap();
    assert_eq!(
        reader
            .next_row_async()
            .await
            .unwrap()
            .unwrap()
            .get::<i64>("id")
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn prepare_failure_is_not_an_unknown_write() {
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
        .await
        .unwrap();
    let mut session = pool.acquire_async().await.unwrap();
    assert_eq!(
        session
            .execute_async("INSERT INTO absent VALUES (1)", QueryOptions::new())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
}

#[tokio::test]
async fn checkout_restores_timeout_and_removes_temp_shadow() {
    let pool = SqlitePoolProvider::connect(
        SqliteConfig::new(":memory:")
            .max_connections(1)
            .busy_timeout(Duration::from_millis(123)),
    )
    .await
    .unwrap();
    {
        let mut session = pool.acquire_async().await.unwrap();
        for sql in [
            "CREATE TABLE t (id INTEGER)",
            "INSERT INTO t VALUES (7)",
            "PRAGMA busy_timeout = 1",
            "CREATE TEMP TABLE t (id INTEGER)",
        ] {
            session
                .execute_async(sql, QueryOptions::new())
                .await
                .unwrap();
        }
    }
    let mut session = pool.acquire_async().await.unwrap();
    {
        let mut reader = session
            .fetch_async("PRAGMA busy_timeout", options())
            .await
            .unwrap();
        assert_eq!(
            reader
                .next_row_async()
                .await
                .unwrap()
                .unwrap()
                .get::<i64>("timeout")
                .unwrap(),
            123
        );
    }
    let mut reader = session
        .fetch_async("SELECT id FROM t", options())
        .await
        .unwrap();
    assert_eq!(
        reader
            .next_row_async()
            .await
            .unwrap()
            .unwrap()
            .get::<i64>("id")
            .unwrap(),
        7
    );
}

#[tokio::test]
async fn cached_schema_tracks_add_and_rename() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("schema.sqlite");
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(&path).max_connections(1))
        .await
        .unwrap();
    let external = rusqlite::Connection::open(&path).unwrap();
    external
        .execute_batch("CREATE TABLE t (id INTEGER); INSERT INTO t VALUES (1)")
        .unwrap();
    let mut session = pool.acquire_async().await.unwrap();
    drop(
        session
            .fetch_async("SELECT * FROM t", options())
            .await
            .unwrap(),
    );
    external
        .execute_batch("ALTER TABLE t ADD COLUMN extra INTEGER DEFAULT 2")
        .unwrap();
    {
        let mut reader = session
            .fetch_async("SELECT * FROM t", options())
            .await
            .unwrap();
        assert_eq!(
            reader
                .next_row_async()
                .await
                .unwrap()
                .unwrap()
                .get::<i64>("extra")
                .unwrap(),
            2
        );
    }
    external
        .execute_batch("ALTER TABLE t RENAME COLUMN extra TO renamed")
        .unwrap();
    let mut reader = session
        .fetch_async("SELECT * FROM t", options())
        .await
        .unwrap();
    assert_eq!(
        reader
            .next_row_async()
            .await
            .unwrap()
            .unwrap()
            .get::<i64>("renamed")
            .unwrap(),
        2
    );
}

#[tokio::test]
async fn private_memory_loss_closes_generation_instead_of_replacing_database() {
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
        .await
        .unwrap();
    let mut session = pool.acquire_async().await.unwrap();
    session
        .execute_async("CREATE TABLE t (id INTEGER)", QueryOptions::new())
        .await
        .unwrap();
    assert_eq!(
        session
            .execute_async("INSERT INTO t VALUES (1) RETURNING id", QueryOptions::new())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::WriteOutcomeUnknown
    );
    drop(session);
    let result = tokio::time::timeout(Duration::from_secs(2), pool.acquire_async())
        .await
        .unwrap();
    let Err(error) = result else {
        panic!("a lost private database must not be replaced");
    };
    assert_eq!(error.kind(), ErrorKind::Connection);
}

#[tokio::test]
async fn private_memory_transaction_can_rollback_a_clean_constraint_rejection() {
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
        .await
        .unwrap();
    let mut session = pool.acquire_async().await.unwrap();
    session
        .execute_async(
            "CREATE TABLE t (id INTEGER PRIMARY KEY)",
            QueryOptions::new(),
        )
        .await
        .unwrap();
    session
        .execute_async("INSERT INTO t VALUES (1)", QueryOptions::new())
        .await
        .unwrap();
    let mut transaction = session
        .begin_async(neotales_dbapi::TxOptions::default())
        .await
        .unwrap();
    assert_eq!(
        transaction
            .execute_async("INSERT INTO t VALUES (1)", QueryOptions::new())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Constraint
    );
    transaction.rollback_async().await.unwrap();
    drop(session);
    let mut session = pool.acquire_async().await.unwrap();
    assert_eq!(
        session
            .fetch_all_async("SELECT id FROM t", options())
            .await
            .unwrap()[0]
            .get::<i64>("id")
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn first_script_prepare_or_constraint_rejection_preserves_private_database() {
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
        .await
        .unwrap();
    let mut session = pool.acquire_async().await.unwrap();
    session
        .execute_trusted_script_async(
            "CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1)",
            QueryOptions::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        session
            .execute_trusted_script_async("INSERT INTO absent VALUES(1)", QueryOptions::new())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        session
            .execute_trusted_script_async("INSERT INTO t VALUES(1)", QueryOptions::new())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Constraint
    );
    drop(session);
    let mut session = pool.acquire_async().await.unwrap();
    assert_eq!(
        session
            .fetch_all_async("SELECT id FROM t", options())
            .await
            .unwrap()[0]
            .get::<i64>("id")
            .unwrap(),
        1
    );
}
