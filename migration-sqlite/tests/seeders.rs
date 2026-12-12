//! Seed effects belong to the caller's transaction.
use neotales_dbapi::{DbError, DbFuture, ErrorKind, Executor, Pool, QueryOptions, TxOptions};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};
use neotales_migration::{Seeder, Seeders};

struct InsertSeed(bool);

impl Seeder for InsertSeed {
    fn run<'a>(&'a self, executor: &'a mut dyn Executor) -> DbFuture<'a, ()> {
        Box::pin(async move {
            executor
                .execute_async("INSERT INTO seeds (id) VALUES (1)", QueryOptions::new())
                .await?;
            if self.0 {
                return Err(DbError::new(ErrorKind::Constraint));
            }
            Ok(())
        })
    }
}

#[tokio::test]
async fn sqlite_caller_transaction_rolls_back_all_seed_effects() {
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
        .await
        .unwrap();
    let mut session = pool.acquire_async().await.unwrap();
    session
        .execute_async("CREATE TABLE seeds (id INTEGER)", QueryOptions::new())
        .await
        .unwrap();
    let mut tx = session.begin_async(TxOptions::default()).await.unwrap();
    let error = Seeders::new()
        .push(InsertSeed(false))
        .push(InsertSeed(true))
        .push(InsertSeed(false))
        .run(&mut tx)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Constraint);
    let row = tx
        .fetch_one_async("SELECT COUNT(*) FROM seeds", QueryOptions::new())
        .await
        .unwrap();
    assert_eq!(row.get::<i64>("COUNT(*)").unwrap(), 2);
    tx.rollback_async().await.unwrap();
    let row = session
        .fetch_one_async("SELECT COUNT(*) FROM seeds", QueryOptions::new())
        .await
        .unwrap();
    assert_eq!(row.get::<i64>("COUNT(*)").unwrap(), 0);
}
