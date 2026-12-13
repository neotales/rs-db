//! Regression tests for schema plan preflight gates.

use neotales_dbapi::schema::{DialectSql, SchemaBuilder};
use neotales_dbapi::{Dialect, ErrorKind};

#[test]
fn mssql_raw_sql_rejects_stacked_statements_during_preflight() {
    let plan = SchemaBuilder::new()
        .raw("CREATE TABLE first_table (id int); DROP TABLE second_table")
        .build();

    let error = plan
        .to_script(Dialect::Mssql)
        .expect_err("stacked raw SQL is not a single MSSQL schema step");
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
}

#[test]
fn empty_plan_has_no_script_for_any_dialect() {
    let plan = SchemaBuilder::new().build();
    for dialect in [
        Dialect::Sqlite,
        Dialect::Postgres,
        Dialect::Mssql,
        Dialect::MySql,
    ] {
        assert!(
            plan.to_script(dialect)
                .expect("empty plans compile")
                .is_empty(),
            "empty plan emitted script for {dialect:?}"
        );
    }
}

use neotales_dbapi::{Capabilities, DbError, QueryOptions, TxOptions};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = Box::pin(future);
    let mut cx = Context::from_waker(Waker::noop());
    match future.as_mut().poll(&mut cx) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("mock future unexpectedly pending"),
    }
}

#[derive(Default, Debug)]
struct Counts {
    acquire: usize,
    execute: usize,
    fetch: usize,
    begin: usize,
    preflight: Vec<String>,
}

type Shared = Arc<Mutex<Counts>>;

// Exercise exactly the same contract against the Send and !Send traits. The local
// mock contains Rc, so accidentally requiring Send in that path cannot compile.
macro_rules! gates {
    ($module:ident, $api:ident, $local:tt) => {
        mod $module {
            use super::*;
            use crate::$api::PoolQueryExt as _;
            use crate::$api::{DbFuture, Pool, Reader, Session, Transaction};

            struct Mock {
                state: Shared,
                dialect: Dialect,
                session_dialect: Dialect,
                trusted: bool,
                reject: bool,
                marker: Marker,
            }
            type Marker = marker_type!($local);
            impl Mock {
                fn new(dialect: Dialect) -> Self {
                    Self {
                        state: Arc::default(),
                        dialect,
                        session_dialect: dialect,
                        trusted: true,
                        reject: false,
                        marker: Default::default(),
                    }
                }
                fn child(&self) -> Self {
                    Self {
                        state: self.state.clone(),
                        dialect: self.session_dialect,
                        session_dialect: self.session_dialect,
                        trusted: self.trusted,
                        reject: self.reject,
                        marker: self.marker.clone(),
                    }
                }
                fn assert_no_dispatch(&self) {
                    let s = self.state.lock().unwrap();
                    assert_eq!((s.execute, s.begin, s.fetch), (0, 0, 0), "{s:?}");
                }
            }
            impl Pool for Mock {
                fn dialect(&self) -> Option<Dialect> {
                    Some(self.dialect)
                }
                fn capabilities(&self) -> Capabilities {
                    Capabilities::default().with_trusted_scripts(self.trusted)
                }
                fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
                    Box::pin(async move {
                        self.state.lock().unwrap().acquire += 1;
                        Ok(Box::new(self.child()) as Box<dyn Session>)
                    })
                }
            }
            macro_rules! methods {
                () => {
                    fn dialect(&self) -> Option<Dialect> {
                        Some(self.dialect)
                    }
                    fn preflight_trusted_script(&self, sql: &str) -> Result<(), DbError> {
                        self.state.lock().unwrap().preflight.push(sql.to_owned());
                        if self.reject && sql.contains("second_table") {
                            return Err(DbError::new(ErrorKind::Unsupported));
                        }
                        neotales_dbapi::trusted_sql::preflight(sql, self.dialect)
                    }
                    fn execute_async<'a>(
                        &'a mut self,
                        _: &'a str,
                        _: QueryOptions,
                    ) -> DbFuture<'a, u64> {
                        Box::pin(async move {
                            self.state.lock().unwrap().execute += 1;
                            Ok(0)
                        })
                    }
                    fn execute_trusted_script_async<'a>(
                        &'a mut self,
                        _: &'a str,
                        _: QueryOptions,
                    ) -> DbFuture<'a, ()> {
                        Box::pin(async move {
                            self.state.lock().unwrap().execute += 1;
                            Ok(())
                        })
                    }
                    fn fetch_async<'a>(
                        &'a mut self,
                        _: &'a str,
                        _: QueryOptions,
                    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
                        Box::pin(async move {
                            self.state.lock().unwrap().fetch += 1;
                            Err(DbError::new(ErrorKind::Unsupported))
                        })
                    }
                };
            }
            impl Session for Mock {
                methods!();
                fn begin_async<'a>(
                    &'a mut self,
                    _: TxOptions,
                ) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
                    Box::pin(async move {
                        self.state.lock().unwrap().begin += 1;
                        Ok(Box::new(self.child()) as Box<dyn Transaction<'a>>)
                    })
                }
            }
            impl<'s> Transaction<'s> for Mock {
                methods!();
                fn commit_async(self: Box<Self>) -> DbFuture<'s, ()> {
                    Box::pin(async { Ok(()) })
                }
                fn rollback_async(self: Box<Self>) -> DbFuture<'s, ()> {
                    Box::pin(async { Ok(()) })
                }
            }

            #[test]
            fn pool_preflight_and_dialect_mismatch() {
                block_on(async {
                    let mut pool = Mock::new(Dialect::Postgres);
                    pool.trusted = false;
                    let plan = SchemaBuilder::new()
                        .dialect_sql(
                            DialectSql::new().postgres("create table first_table (id int)"),
                        )
                        .build();
                    assert_eq!(
                        execute_pool!($local, plan, pool).await.unwrap_err().kind(),
                        ErrorKind::Unsupported
                    );
                    assert_eq!(
                        pool.schema().apply(&plan).await.unwrap_err().kind(),
                        ErrorKind::Unsupported
                    );
                    assert_eq!(pool.state.lock().unwrap().acquire, 0);
                    pool.assert_no_dispatch();

                    pool.trusted = true;
                    pool.session_dialect = Dialect::Sqlite;
                    let plan = SchemaBuilder::new()
                        .create_table("first_table", |t| {
                            t.integer("id");
                        })
                        .build();
                    assert_eq!(
                        execute_pool!($local, plan, pool).await.unwrap_err().kind(),
                        ErrorKind::InvalidArgument
                    );
                    assert_eq!(
                        pool.schema().apply(&plan).await.unwrap_err().kind(),
                        ErrorKind::InvalidArgument
                    );
                    assert_eq!(pool.state.lock().unwrap().acquire, 2);
                    pool.assert_no_dispatch();
                });
            }

            #[test]
            fn d1_compiled_script_capability_refusal_precedes_checkout() {
                block_on(async {
                    let mut pool = Mock::new(Dialect::D1);
                    pool.trusted = false;
                    let plan = SchemaBuilder::new()
                        .dialect_sql(DialectSql::new().d1(
                            neotales_dbapi::schema::DialectBranch::script(
                                "create trigger t after insert on x begin select 1; end",
                            ),
                        ))
                        .build();
                    assert!(
                        plan.to_script(Dialect::D1)
                            .unwrap()
                            .contains("create trigger")
                    );
                    assert_eq!(
                        execute_pool!($local, plan, pool).await.unwrap_err().kind(),
                        ErrorKind::Unsupported
                    );
                    assert_eq!(
                        pool.schema().apply(&plan).await.unwrap_err().kind(),
                        ErrorKind::Unsupported
                    );
                    let state = pool.state.lock().unwrap();
                    assert_eq!(
                        (state.acquire, state.execute, state.fetch, state.begin),
                        (0, 0, 0, 0)
                    );
                    assert!(state.preflight.is_empty());
                });
            }

            #[test]
            fn mssql_portable_ddl_checks_capability_before_checkout() {
                block_on(async {
                    let mut pool = Mock::new(Dialect::Mssql);
                    pool.trusted = false;
                    let plan = SchemaBuilder::new()
                        .create_table("first_table", |t| {
                            t.integer("id");
                        })
                        .build();
                    assert_eq!(
                        execute_pool!($local, plan, pool).await.unwrap_err().kind(),
                        ErrorKind::Unsupported
                    );
                    assert_eq!(
                        pool.schema().apply(&plan).await.unwrap_err().kind(),
                        ErrorKind::Unsupported
                    );
                    assert_eq!(pool.state.lock().unwrap().acquire, 0);
                    pool.assert_no_dispatch();
                });
            }

            #[test]
            fn no_op_plans_do_not_acquire_or_refresh_sqlite() {
                block_on(async {
                    let pool = Mock::new(Dialect::Sqlite);
                    let plans = [
                        SchemaBuilder::new().build(),
                        SchemaBuilder::new()
                            .dialect_sql(DialectSql::new().noop_for(Dialect::Sqlite))
                            .build(),
                    ];
                    for plan in &plans {
                        assert!(plan.to_sql(Dialect::Sqlite).unwrap().is_empty());
                        execute_pool!($local, plan, pool).await.unwrap();
                        pool.schema().apply(plan).await.unwrap();
                        let mut tx = pool.child();
                        execute_tx!($local, plan, tx).await.unwrap();
                    }
                    assert_eq!(pool.state.lock().unwrap().acquire, 0);
                    pool.assert_no_dispatch();
                });
            }

            #[test]
            fn mssql_preflights_every_ordinary_step_before_dispatch() {
                block_on(async {
                    let mut mock = Mock::new(Dialect::Mssql);
                    mock.reject = true;
                    let plan = SchemaBuilder::new()
                        .create_table("first_table", |t| {
                            t.integer("id");
                        })
                        .create_table("second_table", |t| {
                            t.integer("id");
                        })
                        .build();
                    assert_eq!(
                        execute_session!($local, plan, mock)
                            .await
                            .unwrap_err()
                            .kind(),
                        ErrorKind::Unsupported
                    );
                    mock.assert_no_dispatch();
                    {
                        let mut s = mock.state.lock().unwrap();
                        assert_eq!(s.preflight.len(), 2);
                        assert!(s.preflight[0].contains("first_table"));
                        assert!(s.preflight[1].contains("second_table"));
                        s.preflight.clear();
                    }
                    assert_eq!(
                        execute_tx!($local, plan, mock).await.unwrap_err().kind(),
                        ErrorKind::Unsupported
                    );
                    mock.assert_no_dispatch();
                    let s = mock.state.lock().unwrap();
                    assert_eq!(s.preflight.len(), 2);
                    assert!(s.preflight[0].contains("first_table"));
                    assert!(s.preflight[1].contains("second_table"));
                });
            }

            #[test]
            fn mssql_stacked_raw_sql_never_dispatches() {
                block_on(async {
                    let mut mock = Mock::new(Dialect::Mssql);
                    let plan = SchemaBuilder::new()
                        .raw("CREATE TABLE first_table (id int); DROP TABLE second_table")
                        .build();
                    assert_eq!(
                        execute_session!($local, plan, mock)
                            .await
                            .unwrap_err()
                            .kind(),
                        ErrorKind::InvalidArgument
                    );
                    assert_eq!(
                        execute_tx!($local, plan, mock).await.unwrap_err().kind(),
                        ErrorKind::InvalidArgument
                    );
                    mock.assert_no_dispatch();
                });
            }
        }
    };
}
macro_rules! marker_type { (false) => { () }; (true) => { std::rc::Rc<()> }; }
macro_rules! execute_pool {
    (false, $p:expr, $x:expr) => {
        $p.execute_on_pool(&$x)
    };
    (true, $p:expr, $x:expr) => {
        $p.execute_on_local_pool(&$x)
    };
}
macro_rules! execute_session {
    (false, $p:expr, $x:expr) => {
        $p.execute_on_session(&mut $x)
    };
    (true, $p:expr, $x:expr) => {
        $p.execute_on_local_session(&mut $x)
    };
}
macro_rules! execute_tx {
    (false, $p:expr, $x:expr) => {
        $p.execute_on_tx(&mut $x)
    };
    (true, $p:expr, $x:expr) => {
        $p.execute_on_local_tx(&mut $x)
    };
}

// Re-export the Send traits in a namespace matching the local trait module.
mod send_api {
    pub(crate) use neotales_dbapi::{DbFuture, Pool, PoolQueryExt, Reader, Session, Transaction};
}
mod local_api {
    pub(crate) use neotales_dbapi::local::{
        DbFuture, Pool, PoolQueryExt, Reader, Session, Transaction,
    };
}
gates!(send_gates, send_api, false);
gates!(local_gates, local_api, true);
