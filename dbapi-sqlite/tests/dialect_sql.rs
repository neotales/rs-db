//! Native trigger bodies and whole-plan preflight against in-process SQLite.
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{PolicyPool, Pool, PoolPolicy, PoolQueryExt, QueryOptions, RowLimit};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};

const TRIGGER: &str = "CREATE TRIGGER audit AFTER INSERT ON orders BEGIN \
    INSERT INTO log VALUES (new.id); UPDATE orders SET hits = hits + 1 WHERE id = new.id; END;";

#[tokio::test]
async fn trusted_trigger_fires_and_ordinary_sql_stays_strict() {
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
        .await
        .unwrap();
    let pool = PolicyPool::new(pool, PoolPolicy::default());
    let plan = SchemaBuilder::new()
        .create("orders", |t| {
            t.integer("id");
            t.integer("hits").default(0);
        })
        .create("log", |t| {
            t.integer("id");
        })
        .dialect_sql(DialectSql::new().sqlite(TRIGGER))
        .build();
    pool.schema().apply(&plan).await.unwrap();
    let mut session = pool.acquire_async().await.unwrap();
    assert!(
        session
            .execute_async("SELECT 1; SELECT 2", QueryOptions::new())
            .await
            .is_err()
    );
    // Rejected statements do not dispatch or discard the lease.
    session
        .execute_async("INSERT INTO orders(id) VALUES (1)", QueryOptions::new())
        .await
        .unwrap();
    let row = session
        .fetch_one_async(
            "SELECT hits, (SELECT count(*) FROM log) FROM orders",
            QueryOptions::new().limit(RowLimit::ONE),
        )
        .await
        .unwrap();
    assert_eq!(row.read_at::<i64>(0).unwrap(), 1);
    assert_eq!(row.read_at::<i64>(1).unwrap(), 1);
}

#[tokio::test]
async fn later_preflight_failure_has_no_effects_and_server_failure_rolls_back() {
    for invalid in ["COMMIT", "INSERT INTO absent VALUES (1)"] {
        let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
            .await
            .unwrap();
        let plan = SchemaBuilder::new()
            .create("partial", |t| {
                t.integer("id");
            })
            .dialect_sql(DialectSql::new().sqlite(invalid))
            .build();
        assert!(pool.schema().apply(&plan).await.is_err());
        assert!(!pool.schema().has_table("partial").await.unwrap());
    }
}
