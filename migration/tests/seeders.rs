//! Public seeder ordering and error propagation.

use std::sync::{Arc, Mutex};

use neotales_dbapi::{DbError, DbFuture, Dialect, ErrorKind, Executor, QueryOptions, Row};
use neotales_migration::{Seeder, Seeders};

async fn named_noop(_: &mut dyn Executor) -> Result<(), DbError> {
    Ok(())
}
async fn named_failure(_: &mut dyn Executor) -> Result<(), DbError> {
    Err(DbError::new(ErrorKind::Busy))
}
async fn named_must_not_run(_: &mut dyn Executor) -> Result<(), DbError> {
    panic!("seeding must stop on the preceding error");
}

#[tokio::test]
async fn named_functions_are_hygienic_send_seeders() {
    fn assert_send<T: Send>(_: &T) {}
    let mut executor = NoopExecutor;
    let seeders = Seeders::new()
        .push(neotales_migration::seeder!(named_noop))
        .push(neotales_migration::seeder!(named_failure))
        .push(neotales_migration::seeder!(named_must_not_run));
    let future = seeders.run(&mut executor);
    assert_send(&future);
    assert_eq!(future.await.unwrap_err().kind(), ErrorKind::Busy);
}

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
