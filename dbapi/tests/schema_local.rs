//! Unit and contract tests for `!Send` [`neotales_dbapi::schema::LocalSchema`].

use std::cell::RefCell;
use std::future::Future;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use neotales_dbapi::local::{
    self, DbFuture, PoolQueryExt as _, SessionQueryExt as _, TransactionQueryExt as _,
};
use neotales_dbapi::query::{Select, SelectItem, TableRef, prelude::col};
use neotales_dbapi::schema::SchemaBuilder;
use neotales_dbapi::{
    Capabilities, DbError, DbType, Dialect, ErrorKind, PoolDefaults, QueryOptions, Row, TxOptions,
    Value,
};

fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = Box::pin(future);
    let waker = Waker::noop();
    let mut context = Context::from_waker(waker);
    for _ in 0..10_000 {
        if let Poll::Ready(value) = future.as_mut().poll(&mut context) {
            return value;
        }
    }
    panic!("local future did not resolve")
}

#[derive(Default)]
struct State {
    invalidated: bool,
    executed: Vec<String>,
    events: Vec<String>,
    scripted_rows: Vec<Vec<Row>>,
    fail_on: Option<String>,
}

#[derive(Clone)]
struct MockLocalPool {
    dialect: Option<Dialect>,
    acquire_fail: Option<ErrorKind>,
    state: Rc<RefCell<State>>,
}

impl MockLocalPool {
    fn new(dialect: Dialect) -> Self {
        Self {
            dialect: Some(dialect),
            acquire_fail: None,
            state: Rc::new(RefCell::new(State::default())),
        }
    }

    fn fail_acquire(dialect: Dialect, kind: ErrorKind) -> Self {
        Self {
            dialect: Some(dialect),
            acquire_fail: Some(kind),
            state: Rc::new(RefCell::new(State::default())),
        }
    }

    fn push_rows(&self, rows: Vec<Row>) {
        self.state.borrow_mut().scripted_rows.push(rows);
    }

    fn take_rows(&self) -> Vec<Row> {
        let mut guard = self.state.borrow_mut();
        if guard.scripted_rows.is_empty() {
            Vec::new()
        } else {
            guard.scripted_rows.remove(0)
        }
    }

    fn executed(&self) -> Vec<String> {
        self.state.borrow().executed.clone()
    }

    fn events(&self) -> Vec<String> {
        self.state.borrow().events.clone()
    }
}

struct MockLocalSession {
    dialect: Option<Dialect>,
    state: Rc<RefCell<State>>,
}

struct MockLocalTx {
    dialect: Option<Dialect>,
    state: Rc<RefCell<State>>,
}

fn record_exec(state: &Rc<RefCell<State>>, sql: &str) {
    let mut guard = state.borrow_mut();
    guard.executed.push(sql.to_owned());
    guard.events.push(format!("exec:{sql}"));
}

fn take_scripted(state: &Rc<RefCell<State>>, sql: &str) -> Vec<Row> {
    let mut guard = state.borrow_mut();
    guard.events.push(format!("fetch:{sql}"));
    if guard.scripted_rows.is_empty() {
        Vec::new()
    } else {
        guard.scripted_rows.remove(0)
    }
}

impl local::Pool for MockLocalPool {
    fn dialect(&self) -> Option<Dialect> {
        self.dialect
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }

    fn defaults(&self) -> PoolDefaults {
        PoolDefaults::default()
    }

    fn acquire_async(&self) -> DbFuture<'_, Box<dyn local::Session>> {
        Box::pin(async move {
            if let Some(kind) = self.acquire_fail {
                return Err(DbError::new(kind));
            }
            let session: Box<dyn local::Session> = Box::new(MockLocalSession {
                dialect: self.dialect,
                state: Rc::clone(&self.state),
            });
            Ok(session)
        })
    }

    fn fetch_all_async<'a>(
        &'a self,
        sql: &'a str,
        _options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        Box::pin(async move {
            self.state.borrow_mut().events.push(format!("fetch:{sql}"));
            Ok(self.take_rows())
        })
    }
}

impl local::Session for MockLocalSession {
    fn supports_schema_session_invalidation(&self) -> bool {
        true
    }

    fn invalidate_schema_session(&mut self) {
        self.state.borrow_mut().invalidated = true;
    }

    fn preflight_trusted_script(&self, sql: &str) -> Result<(), DbError> {
        if self.state.borrow().invalidated {
            return Err(DbError::new(ErrorKind::Connection));
        }
        neotales_dbapi::trusted_sql::preflight(sql, self.dialect.unwrap())
    }

    fn dialect(&self) -> Option<Dialect> {
        self.dialect
    }

    fn execute_async<'a>(&'a mut self, sql: &'a str, _options: QueryOptions) -> DbFuture<'a, u64> {
        Box::pin(async move {
            if self.state.borrow().invalidated {
                return Err(DbError::new(ErrorKind::Connection));
            }
            record_exec(&self.state, sql);
            Ok(0)
        })
    }

    fn fetch_async<'a>(
        &'a mut self,
        _sql: &'a str,
        _options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn local::Reader + 'a>> {
        Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
    }

    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        _options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        Box::pin(async move {
            if self.state.borrow().invalidated {
                return Err(DbError::new(ErrorKind::Connection));
            }
            Ok(take_scripted(&self.state, sql))
        })
    }

    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        _options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        Box::pin(async move {
            if self.state.borrow().invalidated {
                return Err(DbError::new(ErrorKind::Connection));
            }
            Ok(take_scripted(&self.state, sql).into_iter().next())
        })
    }

    fn execute_trusted_script_async<'a>(
        &'a mut self,
        sql: &'a str,
        _options: QueryOptions,
    ) -> DbFuture<'a, ()> {
        Box::pin(async move {
            if self.state.borrow().invalidated {
                return Err(DbError::new(ErrorKind::Connection));
            }
            record_exec(&self.state, sql);
            if self.state.borrow().fail_on.as_deref() == Some(sql) {
                return Err(DbError::new(ErrorKind::Constraint));
            }
            Ok(())
        })
    }

    fn begin_async<'a>(
        &'a mut self,
        _options: TxOptions,
    ) -> DbFuture<'a, Box<dyn local::Transaction<'a> + 'a>> {
        Box::pin(async move {
            if self.state.borrow().invalidated {
                return Err(DbError::new(ErrorKind::Connection));
            }
            self.state.borrow_mut().events.push("begin".to_owned());
            let tx: Box<dyn local::Transaction<'a> + 'a> = Box::new(MockLocalTx {
                dialect: self.dialect,
                state: Rc::clone(&self.state),
            });
            Ok(tx)
        })
    }
}

impl<'session> local::Transaction<'session> for MockLocalTx {
    fn preflight_trusted_script(&self, sql: &str) -> Result<(), DbError> {
        neotales_dbapi::trusted_sql::preflight(sql, self.dialect.unwrap())
    }
    fn dialect(&self) -> Option<Dialect> {
        self.dialect
    }

    fn execute_async<'a>(&'a mut self, sql: &'a str, _options: QueryOptions) -> DbFuture<'a, u64> {
        Box::pin(async move {
            record_exec(&self.state, sql);
            if self.state.borrow().fail_on.as_deref() == Some(sql) {
                return Err(DbError::new(ErrorKind::Constraint));
            }
            Ok(0)
        })
    }

    fn fetch_async<'a>(
        &'a mut self,
        _sql: &'a str,
        _options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn local::Reader + 'a>> {
        Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
    }

    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        _options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        Box::pin(async move { Ok(take_scripted(&self.state, sql)) })
    }

    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        _options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        Box::pin(async move { Ok(take_scripted(&self.state, sql).into_iter().next()) })
    }

    fn execute_trusted_script_async<'a>(
        &'a mut self,
        sql: &'a str,
        _options: QueryOptions,
    ) -> DbFuture<'a, ()> {
        Box::pin(async move {
            record_exec(&self.state, sql);
            if self.state.borrow().fail_on.as_deref() == Some(sql) {
                return Err(DbError::new(ErrorKind::Constraint));
            }
            Ok(())
        })
    }

    fn commit_async(self: Box<Self>) -> DbFuture<'session, ()> {
        Box::pin(async move {
            self.state.borrow_mut().events.push("commit".to_owned());
            Ok(())
        })
    }

    fn rollback_async(self: Box<Self>) -> DbFuture<'session, ()> {
        Box::pin(async move {
            self.state.borrow_mut().events.push("rollback".to_owned());
            Ok(())
        })
    }
}

#[test]
fn mssql_check_replacement_is_atomic_and_reuses_caller_transaction() {
    use neotales_dbapi::schema::AlterTable;
    block_on(async {
        let pool = MockLocalPool::new(Dialect::Mssql);
        pool.state.borrow_mut().fail_on =
            Some("alter table [t] add constraint [rule] check (([x] > 1))".to_owned());
        let mut session = local::Pool::acquire_async(&pool).await.unwrap();
        let replacement = || AlterTable::replace_check("t", "rule", col("x").gt(1));
        assert_eq!(
            session.schema().op(replacement()).await.unwrap_err().kind(),
            ErrorKind::Constraint
        );
        assert_eq!(
            pool.events(),
            [
                "begin",
                "exec:alter table [t] drop constraint [rule]",
                "exec:alter table [t] add constraint [rule] check (([x] > 1))",
                "rollback",
            ]
        );
        pool.state.borrow_mut().events.clear();
        let mut tx = session.begin_async(TxOptions::default()).await.unwrap();
        assert_eq!(
            tx.schema().op(replacement()).await.unwrap_err().kind(),
            ErrorKind::Constraint
        );
        assert_eq!(pool.events().iter().filter(|e| *e == "begin").count(), 1);
        assert!(
            !pool
                .events()
                .iter()
                .any(|e| e == "commit" || e == "rollback")
        );
        tx.rollback_async().await.unwrap();
        assert_eq!(pool.events().last().unwrap(), "rollback");
        pool.state.borrow_mut().events.clear();
        pool.state.borrow_mut().fail_on = None;
        session.schema().op(replacement()).await.unwrap();
        assert_eq!(pool.events().first().unwrap(), "begin");
        assert_eq!(pool.events().last().unwrap(), "commit");
    });
}

fn row(pairs: &[(&str, Value)]) -> Row {
    Row::new(
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect(),
    )
    .expect("valid row")
}

#[test]
fn local_pool_session_tx_and_plan_execution() {
    block_on(async {
        let pool = MockLocalPool::new(Dialect::Postgres);

        let sql_preview = pool
            .schema()
            .create("widgets", |t| {
                t.id();
                t.string("name");
            })
            .to_sql()
            .expect("to_sql");
        assert_eq!(sql_preview.len(), 1);
        assert!(sql_preview[0].contains("create table \"widgets\""));

        pool.schema()
            .create("widgets", |t| {
                t.id();
                t.string("name");
            })
            .await
            .expect("pool schema create");

        let mut session = local::Pool::acquire_async(&pool).await.expect("acquire");
        session
            .schema()
            .alter("widgets", |t| {
                t.string("label").nullable();
            })
            .await
            .expect("session schema alter");

        let mut concrete_session = MockLocalSession {
            dialect: Some(Dialect::Postgres),
            state: Rc::clone(&pool.state),
        };
        concrete_session
            .schema()
            .drop_if_exists("legacy_widgets")
            .await
            .expect("concrete session schema");

        let mut tx = session
            .begin_async(TxOptions::default())
            .await
            .expect("begin");
        tx.schema()
            .create_index("widgets", ["label"])
            .await
            .expect("tx create index");
        tx.commit_async().await.expect("commit");

        let mut concrete_tx = MockLocalTx {
            dialect: Some(Dialect::Postgres),
            state: Rc::clone(&pool.state),
        };
        let tx_ext_err = concrete_tx
            .schema()
            .without_foreign_key_constraints(async |_| Ok(()))
            .await
            .expect_err("concrete tx rejects nested fk toggle");
        assert_eq!(tx_ext_err.kind(), ErrorKind::InvalidArgument);

        let view_select = Select::new()
            .select_item(SelectItem::Expr {
                expr: col("id"),
                alias: None,
            })
            .from(TableRef::new("gadgets").expect("gadgets"));
        let plan = SchemaBuilder::new()
            .rename("widgets", "gadgets")
            .create_view("active_gadgets", view_select)
            .build();
        let dyn_pool: &dyn local::Pool = &pool;
        plan.execute_on_local_pool(dyn_pool)
            .await
            .expect("execute plan on local pool");
        plan.execute_on_local_session(&mut *session)
            .await
            .expect("execute plan on local session");

        let mut tx2 = session
            .begin_async(TxOptions::default())
            .await
            .expect("begin 2");
        plan.execute_on_local_tx(&mut *tx2)
            .await
            .expect("execute plan on local tx");
        tx2.commit_async().await.expect("commit 2");

        let executed = pool.executed();
        assert!(
            executed
                .iter()
                .any(|s| s.contains("create table \"widgets\""))
        );
        assert!(executed.iter().any(|s| s.contains("add column \"label\"")));
        assert!(
            executed
                .iter()
                .any(|s| s.contains("create index \"widgets_label_index\""))
        );
        assert!(executed.iter().any(|s| s.contains("rename to \"gadgets\"")));
        assert!(
            executed
                .iter()
                .any(|s| s.contains("create view \"active_gadgets\""))
        );
    });
}

#[test]
fn local_introspection_and_without_fk_support_non_send_state() {
    block_on(async {
        let pool = MockLocalPool::new(Dialect::Sqlite);
        pool.push_rows(vec![row(&[
            ("name", Value::Text("users".to_owned())),
            ("schema", Value::Text("main".to_owned())),
        ])]);
        let tables = pool.schema().tables().await.expect("tables");
        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0].name, "users");

        pool.push_rows(vec![row(&[("found", Value::I64(1))])]);
        assert!(pool.schema().has_table("users").await.expect("has_table"));

        pool.push_rows(vec![
            row(&[
                ("name", Value::Text("id".to_owned())),
                ("type_name", Value::Text("integer".to_owned())),
                ("nullable", Value::I64(0)),
                ("default_value", Value::Null(DbType::Text)),
                ("auto_increment", Value::I64(1)),
                ("comment", Value::Null(DbType::Text)),
            ]),
            row(&[
                ("name", Value::Text("email".to_owned())),
                ("type_name", Value::Text("text".to_owned())),
                ("nullable", Value::I64(0)),
                ("default_value", Value::Null(DbType::Text)),
                ("auto_increment", Value::I64(0)),
                ("comment", Value::Null(DbType::Text)),
            ]),
        ]);
        assert!(
            pool.schema()
                .has_columns("users", ["id", "email"])
                .await
                .expect("has_columns")
        );

        pool.push_rows(vec![row(&[
            ("name", Value::Text("users_email_unique".to_owned())),
            ("columns", Value::Text("email".to_owned())),
            ("is_unique", Value::I64(1)),
            ("is_primary", Value::I64(0)),
        ])]);
        assert!(
            pool.schema()
                .has_unique("users", ["email"])
                .await
                .expect("has_unique")
        );

        // Ensure `!Send` Rc can be captured directly inside without_foreign_key_constraints.
        let non_send_counter = Rc::new(RefCell::new(0_u32));
        let counter_ref = Rc::clone(&non_send_counter);
        // FK guard pragma reads `pragma foreign_keys = 1`, checks violations (empty rows) on commit.
        pool.push_rows(vec![row(&[("foreign_keys", Value::I64(1))])]);
        pool.push_rows(vec![]);
        pool.push_rows(vec![row(&[("foreign_keys", Value::I64(1))])]);
        pool.schema()
            .without_foreign_key_constraints(async move |tx| {
                *counter_ref.borrow_mut() += 1;
                tx.execute_async("delete from users", QueryOptions::new())
                    .await?;
                Ok(())
            })
            .await
            .expect("without_fk");
        assert_eq!(*non_send_counter.borrow(), 1);

        let events = pool.events();
        assert!(events.iter().any(|e| e == "exec:pragma foreign_keys = off"));
        assert!(events.iter().any(|e| e == "exec:pragma foreign_keys = on"));

        // Non-PostgreSQL `types()` fails with Unsupported.
        let types_err = pool.schema().types().await.expect_err("sqlite types");
        assert_eq!(types_err.kind(), ErrorKind::Unsupported);

        // Transaction-level without_foreign_key_constraints fails with InvalidArgument.
        let mut session = local::Pool::acquire_async(&pool).await.expect("session");
        let mut tx = session.begin_async(TxOptions::default()).await.expect("tx");
        let tx_err = tx
            .schema()
            .without_foreign_key_constraints(async |_| Ok(()))
            .await
            .expect_err("nested fk toggle");
        assert_eq!(tx_err.kind(), ErrorKind::InvalidArgument);
        tx.rollback_async().await.expect("rollback");
    });
}

#[test]
fn local_d1_fail_closed_and_dialect_sql_rendering() {
    block_on(async {
        let d1_pool = MockLocalPool::fail_acquire(Dialect::D1, ErrorKind::Unsupported);

        let dyn_pool: &dyn local::Pool = &d1_pool;
        let sql = dyn_pool
            .schema()
            .create("d1_notes", |t| {
                t.id();
                t.string("title");
                t.timestamps();
            })
            .to_sql()
            .expect("D1 SQL renders cleanly");
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("create table \"d1_notes\""));

        let err = d1_pool
            .schema()
            .create("d1_notes", |t| {
                t.id();
            })
            .await
            .expect_err("fail-closed D1 pool rejects acquire");
        assert_eq!(err.kind(), ErrorKind::Unsupported);

        let plan = SchemaBuilder::new()
            .create_table("d1_items", |t| {
                t.id();
                t.text("body").nullable();
            })
            .build();
        let plan_err = plan
            .execute_on_local_pool(dyn_pool)
            .await
            .expect_err("plan on fail-closed D1 pool rejects acquire");
        assert_eq!(plan_err.kind(), ErrorKind::Unsupported);
    });
}
