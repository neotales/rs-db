//! Seed effects belong to the caller's transaction.
use neotales_dbapi::{DbError, DbFuture, ErrorKind, Executor, Pool, QueryOptions, TxOptions};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};
use neotales_migration::{Seeder, Seeders};

async fn named_insert(executor: &mut dyn Executor) -> Result<(), DbError> {
    executor
        .sql("INSERT INTO seeds (id) VALUES (?1)")
        .bind(7_i64)
        .execute()
        .await?;
    Ok(())
}
async fn named_failure(_: &mut dyn Executor) -> Result<(), DbError> {
    Err(DbError::new(ErrorKind::Busy))
}

#[tokio::test]
async fn macro_seeds_roll_back_with_the_outer_transaction() {
    use neotales_dbapi::prelude::*;
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
        .await
        .unwrap();
    pool.sql("CREATE TABLE seeds (id INTEGER)")
        .execute()
        .await
        .unwrap();
    let failure = pool
        .try_transaction(TxOptions::default(), async |mut tx| {
            let result = Seeders::new()
                .push(neotales_migration::seeder!(named_insert))
                .push(neotales_migration::seeder!(named_failure))
                .push(neotales_migration::seeder!(named_insert))
                .run(&mut tx)
                .await;
            // The third seeder must not run, even before the outer rollback.
            assert_eq!(tx.from("seeds").count().await.unwrap(), 1);
            result
        })
        .await
        .unwrap_err();
    assert!(
        matches!(failure, TransactionError::Work { source, rollback: None } if source.kind() == ErrorKind::Busy)
    );
    assert_eq!(pool.from("seeds").count().await.unwrap(), 0);
}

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
