//! Driver-aware trusted scripts execute atomically with ledger decisions.
use neotales_dbapi::{Pool, QueryOptions, RowLimit};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};
use neotales_migration::schema::*;
use neotales_migration::{Migration, Migrations};
use neotales_migration_sqlite::SqliteBackend;

#[tokio::test]
async fn driver_trigger_and_ledger_rollback() {
    for fail in [false, true] {
        let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
            .await
            .unwrap();
        let migration = SchemaMigration::for_dialect(1, "audit", |driver, b| {
            assert!(driver.is_sqlite());
            Ok(b.create("orders", |t| { t.integer("id"); t.integer("hits").default(0); })
                .create("log", |t| { t.integer("id"); })
                .dialect_sql(DialectSql::new().sqlite("CREATE TRIGGER audit AFTER INSERT ON orders BEGIN \
                    INSERT INTO log VALUES (new.id); UPDATE orders SET hits = hits + 1 WHERE id = new.id; END;")))
        }).with_down_for_dialect(|_, b| Ok(b.dialect_sql(
            DialectSql::new().sqlite(DialectBranch::statements([
                "DROP TRIGGER audit", "DROP TABLE log", "DROP TABLE orders",
            ]))
        ))).compile(SchemaDialect::Sqlite).unwrap();
        let mut items = vec![migration];
        if fail {
            items.push(
                Migration::new(2, "bad", "INSERT INTO missing VALUES (1)", None::<String>).unwrap(),
            );
        }
        let migrations = Migrations::new(items).unwrap();
        let backend = SqliteBackend::new("_driver_history", 500).unwrap();
        let result = backend
            .up(
                &pool,
                "audit",
                &migrations,
                "driver-v1",
                &["orders", "log", "audit"],
            )
            .await;
        let mut session = pool.acquire_async().await.unwrap();
        if fail {
            assert!(result.is_err());
            let row = session.fetch_one_async("SELECT count(*) FROM sqlite_master WHERE name IN ('orders', 'log', 'audit', '_driver_history')",
                QueryOptions::new().limit(RowLimit::ONE)).await.unwrap();
            assert_eq!(row.read_at::<i64>(0).unwrap(), 0);
        } else {
            result.unwrap();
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
            drop(session);
            backend
                .down(
                    &pool,
                    "audit",
                    &migrations,
                    "driver-v1",
                    1,
                    &["orders", "log", "audit"],
                )
                .await
                .unwrap();
        }
    }
}
