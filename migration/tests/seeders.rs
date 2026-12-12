//! Public seeder ordering and error propagation.

use std::sync::{Arc, Mutex};

use neotales_dbapi::{DbError, DbFuture, Dialect, ErrorKind, Executor, QueryOptions, Row};
use neotales_migration::{Seeder, Seeders};

struct NoopExecutor;

impl Executor for NoopExecutor {
    fn dialect(&self) -> Option<Dialect> {
        None
    }
    fn execute_async<'a>(&'a mut self, _: &'a str, _: QueryOptions) -> DbFuture<'a, u64> {
        Box::pin(async { unreachable!() })
    }
    fn fetch_all_async<'a>(&'a mut self, _: &'a str, _: QueryOptions) -> DbFuture<'a, Vec<Row>> {
        Box::pin(async { unreachable!() })
    }
    fn fetch_first_async<'a>(
        &'a mut self,
        _: &'a str,
        _: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        Box::pin(async { unreachable!() })
    }
    fn fetch_one_async<'a>(&'a mut self, _: &'a str, _: QueryOptions) -> DbFuture<'a, Row> {
        Box::pin(async { unreachable!() })
    }
}

struct Record {
    log: Arc<Mutex<Vec<u8>>>,
    number: u8,
    fail: bool,
}

impl Seeder for Record {
    fn run<'a>(&'a self, _: &'a mut dyn Executor) -> DbFuture<'a, ()> {
        Box::pin(async move {
            self.log.lock().unwrap().push(self.number);
            if self.fail {
                return Err(DbError::new(ErrorKind::InvalidArgument));
            }
            Ok(())
        })
    }
}

#[tokio::test]
async fn ordered_repeated_runs_and_first_error() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let record = |number, fail| Record {
        log: Arc::clone(&log),
        number,
        fail,
    };
    let mut executor = NoopExecutor;
    Seeders::new().run(&mut executor).await.unwrap();
    let nested = Seeders::new().push(record(1, false)).push(record(2, false));
    let seeders = Seeders::new().push(nested).push(record(3, false));
    seeders.run(&mut executor).await.unwrap();
    seeders.run(&mut executor).await.unwrap();
    let failing = Seeders::new().push(record(4, true)).push(record(5, false));
    assert_eq!(
        failing.run(&mut executor).await.unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(*log.lock().unwrap(), [1, 2, 3, 1, 2, 3, 4]);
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
    use neotales_dbapi::{Pool, TxOptions};
    use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};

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
