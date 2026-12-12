//! Driver-free model contracts, including `model` without procedural macros.
#![cfg(feature = "model")]

use neotales_dbapi::{
    DbError, DbFuture, Dialect, ErrorKind, Executor, FromRow, FromValue, QueryOptions, Row, Value,
    model::{
        BelongsTo, BelongsToMany, Field, Fill, HasMany, HasOne, Model, ModelError, ModelFactory,
        ModelHooks, Scope, load_belongs_to, load_belongs_to_many, load_has_many, load_has_one,
    },
    query::{ColumnValue, Expr, NamedRow, ToRow, TypedCol},
};
use std::{
    cell::RefCell,
    collections::VecDeque,
    future::Future,
    sync::atomic::{AtomicUsize, Ordering},
    task::{Context, Poll},
};

fn run<T>(future: impl Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut context = Context::from_waker(std::task::Waker::noop());
    match future.as_mut().poll(&mut context) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("fixture unexpectedly yielded"),
    }
}

#[test]
fn explicit_model_limits_intersect_all_inherited_dimensions() {
    use neotales_dbapi::RowLimit;
    let inherited = RowLimit::with_max_sets(3, 128, 2)
        .unwrap()
        .with_max_columns(4)
        .unwrap();
    for requested in [
        RowLimit::with_max_sets(10, 4096, 10)
            .unwrap()
            .with_max_columns(10)
            .unwrap(),
        RowLimit::with_max_sets(1, 16, 1)
            .unwrap()
            .with_max_columns(1)
            .unwrap(),
        RowLimit::with_max_sets(10, 16, 10)
            .unwrap()
            .with_max_columns(1)
            .unwrap(),
    ] {
        let mut exec = Counting {
            cap: Some(inherited),
            ..Default::default()
        };
        run((&mut exec as &mut dyn Executor)
            .model::<Record>()
            .row_limit(requested)
            .all())
        .unwrap();
        assert_eq!(exec.limits, [inherited.intersect(requested)]);
        assert_eq!(exec.query_overrides, 1);
    }
}

#[test]
fn fill_rejects_same_table_from_another_schema() {
    let mut exec = Counting::default();
    let fill = Fill::<Record>::new().set(NAME.with_schema("other"), "x");
    assert!(run(Record::create(&mut exec).fill(fill).execute()).is_err());
    assert!(exec.sql.is_empty());
}
thread_local! {
    static HOOKS: RefCell<Vec<&'static str>> = const { RefCell::new(Vec::new()) };
    static FAIL: RefCell<Option<&'static str>> = const { RefCell::new(None) };
}
fn hook(name: &'static str) -> Result<(), DbError> {
    HOOKS.with(|events| events.borrow_mut().push(name));
    if FAIL.with(|fail| *fail.borrow() == Some(name)) {
        Err(DbError::new(ErrorKind::Server))
    } else {
        Ok(())
    }
}
#[derive(Clone, Debug)]
struct Record {
    id: i64,
    name: String,
    deleted: Option<String>,
}
const ID: TypedCol<i64> = TypedCol::new("records", "id");
const NAME: TypedCol<String> = TypedCol::new("records", "name");
const SECRET: TypedCol<String> = TypedCol::new("records", "secret");
const DELETED: TypedCol<Option<String>> = TypedCol::new("records", "deleted");
impl FromRow for Record {
    fn from_row(row: &Row) -> Result<Self, DbError> {
        Ok(Self {
            id: row.read("id")?,
            name: row.read("name")?,
            deleted: row.read("deleted")?,
        })
    }
}
impl ToRow for Record {
    fn to_named_row(&self) -> NamedRow {
        NamedRow::new()
            .set("id", self.id)
            .set("name", self.name.clone())
            .set("secret", "hidden")
            .set("deleted", self.deleted.clone())
    }
}
impl ModelHooks for Record {
    fn creating(_: &Fill<Self>) -> Result<(), DbError> {
        hook("creating")
    }
    fn created(_: &Fill<Self>) -> Result<(), DbError> {
        hook("created")
    }
    fn updating(_: &i64, _: &Fill<Self>) -> Result<(), DbError> {
        hook("updating")
    }
    fn updated(_: &i64, _: &Fill<Self>) -> Result<(), DbError> {
        hook("updated")
    }
    fn deleting(_: &i64) -> Result<(), DbError> {
        hook("deleting")
    }
    fn deleted(_: &i64) -> Result<(), DbError> {
        hook("deleted")
    }
}
impl Model for Record {
    type Key = i64;
    const TABLE: &'static str = "records";
    const DELETED_AT: Option<&'static str> = Some("deleted");
    const FIELDS: &'static [Field] = &[
        Field {
            column: "id",
            fillable: false,
            hidden: false,
            required: false,
            validate: |v| i64::from_value(v).map(|_| ()),
        },
        Field {
            column: "name",
            fillable: true,
            hidden: false,
            required: true,
            validate: |v| String::from_value(v).map(|_| ()),
        },
        Field {
            column: "secret",
            fillable: false,
            hidden: true,
            required: false,
            validate: |v| String::from_value(v).map(|_| ()),
        },
        Field {
            column: "deleted",
            fillable: false,
            hidden: false,
            required: false,
            validate: |v| Option::<String>::from_value(v).map(|_| ()),
        },
    ];
    fn key(&self) -> &i64 {
        &self.id
    }
}

#[derive(Debug)]
struct Plain(Record);
impl FromRow for Plain {
    fn from_row(row: &Row) -> Result<Self, DbError> {
        Record::from_row(row).map(Self)
    }
}
impl ToRow for Plain {
    fn to_named_row(&self) -> NamedRow {
        self.0.to_named_row()
    }
}
impl ModelHooks for Plain {}
impl Model for Plain {
    type Key = i64;
    const TABLE: &'static str = Record::TABLE;
    const FIELDS: &'static [Field] = Record::FIELDS;
    fn key(&self) -> &i64 {
        &self.0.id
    }
}
#[derive(Debug, Default)]
struct Counting {
    cap: Option<neotales_dbapi::RowLimit>,
    limits: Vec<neotales_dbapi::RowLimit>,
    sql: Vec<String>,
    params: Vec<usize>,
    rows: Vec<Row>,
    count: u64,
    unknown: bool,
    target: Option<Dialect>,
    failure: bool,
    batches: VecDeque<Vec<Row>>,
    dialect_reads: AtomicUsize,
    trace_dispatch: bool,
    query_overrides: usize,
}
impl Executor for Counting {
    fn fetch_first_query_async<'a>(
        &'a mut self,
        query: &'a dyn neotales_dbapi::query::Query,
        limit: neotales_dbapi::RowLimit,
    ) -> DbFuture<'a, Option<Row>> {
        self.query_overrides += 1;
        Box::pin(async move {
            if self.unknown {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            let (sql, options) = query
                .render(self.target.unwrap_or(Dialect::Sqlite))?
                .into_sql_and_options();
            self.fetch_first_async(&sql, options.row_limit(limit)).await
        })
    }
    fn execute_query_async<'a>(
        &'a mut self,
        query: &'a dyn neotales_dbapi::query::Query,
    ) -> DbFuture<'a, u64> {
        self.query_overrides += 1;
        Box::pin(async move {
            if self.unknown {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            let (sql, options) = query
                .render(self.target.unwrap_or(Dialect::Sqlite))?
                .into_sql_and_options();
            self.execute_async(&sql, options).await
        })
    }
    fn fetch_all_query_async<'a>(
        &'a mut self,
        query: &'a dyn neotales_dbapi::query::Query,
        limit: neotales_dbapi::RowLimit,
    ) -> DbFuture<'a, Vec<Row>> {
        self.query_overrides += 1;
        Box::pin(async move {
            if self.unknown {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            let (sql, options) = query
                .render(self.target.unwrap_or(Dialect::Sqlite))?
                .into_sql_and_options();
            self.fetch_all_async(&sql, options.row_limit(limit)).await
        })
    }
    fn fetch_one_query_async<'a>(
        &'a mut self,
        query: &'a dyn neotales_dbapi::query::Query,
        limit: neotales_dbapi::RowLimit,
    ) -> DbFuture<'a, Row> {
        self.query_overrides += 1;
        Box::pin(async move {
            if self.unknown {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            let (sql, options) = query
                .render(self.target.unwrap_or(Dialect::Sqlite))?
                .into_sql_and_options();
            self.fetch_one_async(&sql, options.row_limit(limit)).await
        })
    }
    fn fetch_defaults(&self) -> neotales_dbapi::RowLimit {
        self.cap.unwrap_or(neotales_dbapi::RowLimit::DEFAULT)
    }
    fn dialect(&self) -> Option<Dialect> {
        self.dialect_reads.fetch_add(1, Ordering::SeqCst);
        if self.unknown {
            None
        } else {
            Some(self.target.unwrap_or(Dialect::Sqlite))
        }
    }
    fn execute_async<'a>(&'a mut self, sql: &'a str, _: QueryOptions) -> DbFuture<'a, u64> {
        self.sql.push(sql.to_owned());
        if self.trace_dispatch {
            hook("dispatch").unwrap();
        }
        Box::pin(async {
            if self.failure {
                Err(DbError::new(ErrorKind::Server))
            } else {
                Ok(self.count)
            }
        })
    }
    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        self.sql.push(sql.to_owned());
        self.params.push(options.parameters.len());
        self.limits
            .push(options.resolved_limit(neotales_dbapi::PoolDefaults {
                limit: self.fetch_defaults(),
                ..Default::default()
            }));
        let rows = self
            .batches
            .pop_front()
            .unwrap_or_else(|| self.rows.clone());
        Box::pin(async { Ok(rows) })
    }
    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        self.sql.push(sql.to_owned());
        self.limits
            .push(options.resolved_limit(neotales_dbapi::PoolDefaults {
                limit: self.fetch_defaults(),
                ..Default::default()
            }));
        Box::pin(async {
            if self.failure {
                Err(DbError::new(ErrorKind::Server))
            } else {
                Ok(self.rows.first().cloned())
            }
        })
    }
    fn fetch_one_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, Row> {
        self.limits
            .push(options.resolved_limit(neotales_dbapi::PoolDefaults {
                limit: self.fetch_defaults(),
                ..Default::default()
            }));
        if self.trace_dispatch {
            assert_eq!(
                options.limit,
                neotales_dbapi::LimitSetting::Set(neotales_dbapi::RowLimit::ONE)
            );
            hook("dispatch").unwrap();
        }
        self.sql.push(sql.to_owned());
        Box::pin(async {
            self.rows
                .first()
                .cloned()
                .ok_or_else(|| DbError::new(ErrorKind::Missing))
        })
    }
}

#[test]
fn scoped_probes_never_materialize_models_and_inherit_all_budget_dimensions() {
    use neotales_dbapi::{RowLimit, model::SoftDeleteScope};
    let cap = RowLimit::new(4, 64).unwrap().with_max_columns(2).unwrap();
    // This row cannot decode as Record, proving probes only inspect the projection.
    let mut exec = Counting {
        cap: Some(cap),
        rows: vec![Row::new(vec![("n".into(), Value::I64(3))]).unwrap()],
        ..Counting::default()
    };
    for visibility in [
        SoftDeleteScope::ActiveOnly,
        SoftDeleteScope::WithTrashed,
        SoftDeleteScope::OnlyTrashed,
    ] {
        let query = Record::query(&mut exec).filter(ID.eq(7_i64)).scope(Named);
        let query = match visibility {
            SoftDeleteScope::ActiveOnly => query,
            SoftDeleteScope::WithTrashed => query.with_trashed(),
            SoftDeleteScope::OnlyTrashed => query.only_trashed(),
        };
        assert!(run(query.exists()).unwrap());
        let sql = exec.sql.last().unwrap();
        assert!(sql.starts_with("SELECT 1 "));
        assert!(sql.contains("\"id\" ="));
        match visibility {
            SoftDeleteScope::ActiveOnly => assert!(sql.contains("\"deleted\" IS NULL")),
            SoftDeleteScope::OnlyTrashed => assert!(sql.contains("\"deleted\" IS NOT NULL")),
            SoftDeleteScope::WithTrashed => assert!(!sql.contains("\"deleted\"")),
        }
        let query = Record::query(&mut exec).filter(ID.eq(7_i64));
        let query = match visibility {
            SoftDeleteScope::ActiveOnly => query,
            SoftDeleteScope::WithTrashed => query.with_trashed(),
            SoftDeleteScope::OnlyTrashed => query.only_trashed(),
        };
        assert_eq!(run(query.count()).unwrap(), 3);
        assert!(exec.sql.last().unwrap().starts_with("SELECT COUNT(*)"));
    }
    assert!(
        exec.limits
            .iter()
            .all(|limit| *limit == cap.intersect(RowLimit::ONE))
    );
    let calls = exec.sql.len();
    assert!(run(Plain::query(&mut exec).only_trashed().exists()).is_err());
    assert!(run(Plain::query(&mut exec).only_trashed().count()).is_err());
    assert!(run(Record::query(&mut exec).order_by(ID.asc()).count()).is_err());
    assert_eq!(exec.sql.len(), calls);
    assert!(matches!(
        run(Record::query(&mut exec).first_or_fail()),
        Err(ModelError::Db(_))
    ));
    exec.rows.clear();
    assert!(matches!(
        run(Record::query(&mut exec).first_or_fail()),
        Err(ModelError::NotFound { .. })
    ));
    exec.failure = true;
    assert!(
        matches!(run(Record::query(&mut exec).first_or_fail()), Err(ModelError::Db(err)) if err.kind() == ErrorKind::Server)
    );
}

#[test]
fn strict_probe_budget_is_not_widened_and_defaults_flow_into_loaders() {
    use neotales_dbapi::RowLimit;
    fn assert_send<T: Send>(_: T) {}

    reset();
    let cap = RowLimit::new(1, 48).unwrap().with_max_columns(1).unwrap();
    let mut exec = Counting {
        cap: Some(cap),
        rows: vec![row(1)],
        ..Counting::default()
    };
    run(Record::query(&mut exec).all()).unwrap();
    run(Record::query(&mut exec).first()).unwrap();
    assert!(run(Record::query(&mut exec).exists()).unwrap());
    assert!(exec.limits.iter().all(|limit| *limit == cap));
    let calls = exec.sql.len();
    assert!(run(Record::query(&mut exec).count()).is_err());
    assert!(run(DefaultsOnly::create(&mut exec).returning()).is_err());
    assert!(
        events().is_empty(),
        "invalid probe budgets must fail before hooks"
    );
    assert_eq!(exec.sql.len(), calls);
    let parents = [Record {
        id: 1,
        name: "Ada".into(),
        deleted: None,
    }];
    run(load_has_many(
        &mut exec,
        &parents,
        HasMany::<Record, Record>::new("id"),
    ))
    .unwrap();
    assert_eq!(*exec.limits.last().unwrap(), cap);
    let exec: &mut dyn Executor = &mut exec;
    assert_send(exec.model::<Record>().filter(ID.eq(1_i64)).all());
}

struct NoCheckoutPool;
impl neotales_dbapi::Pool for NoCheckoutPool {
    fn capabilities(&self) -> neotales_dbapi::Capabilities {
        neotales_dbapi::Capabilities::default()
    }
    fn dialect(&self) -> Option<Dialect> {
        Some(Dialect::Sqlite)
    }
    fn acquire_async(&self) -> DbFuture<'_, Box<dyn neotales_dbapi::Session>> {
        panic!("model pool calls must preserve pool dispatch, not acquire a session");
    }
    fn execute_async<'a>(&'a self, _: &'a str, _: QueryOptions) -> DbFuture<'a, u64> {
        Box::pin(async { Ok(1) })
    }
    fn fetch_async<'a>(
        &'a self,
        sql: &'a str,
        _: QueryOptions,
    ) -> DbFuture<'a, Box<dyn neotales_dbapi::Reader + 'a>> {
        let row = if sql.starts_with("SELECT COUNT(*)") {
            Row::new(vec![("n".into(), Value::I64(1))]).unwrap()
        } else {
            row(1)
        };
        Box::pin(async move {
            Ok(Box::new(neotales_dbapi::BufferedReader::new(vec![row]))
                as Box<dyn neotales_dbapi::Reader>)
        })
    }
}

#[test]
fn pool_model_entries_preserve_pool_dispatch_without_any_session_checkout() {
    use neotales_dbapi::Pool;
    reset();
    // A policy wrapper may acquire internally; model entry must call the pool itself.
    let pool: &dyn Pool = &NoCheckoutPool;
    assert_eq!(run(pool.model::<Record>().all()).unwrap().len(), 1);
    assert!(run(pool.model::<Record>().exists()).unwrap());
    assert_eq!(run(pool.model::<Record>().count()).unwrap(), 1);
    assert_eq!(run(pool.model::<Record>().first_or_fail()).unwrap().id, 1);
    assert_eq!(run(pool.model::<Record>().find_or_fail(1)).unwrap().id, 1);
    assert_eq!(
        run(pool.model::<Record>().create().set(NAME, "Ada").execute()).unwrap(),
        1
    );
    assert_eq!(
        run(pool.model::<Record>().create().set(NAME, "Ada").returning())
            .unwrap()
            .id,
        1
    );
    assert_eq!(
        run(pool
            .model::<Record>()
            .update(1)
            .set(NAME, "Grace")
            .execute())
        .unwrap(),
        1
    );
    assert_eq!(run(pool.model::<Record>().delete(1)).unwrap(), 1);
    assert_eq!(run(pool.model::<Record>().restore(1)).unwrap(), 1);
    assert_eq!(run(pool.model::<Record>().force_delete(1)).unwrap(), 1);
}

#[test]
fn count_extraction_rejects_negative_noninteger_and_missing_values() {
    for value in [
        Value::I64(-1),
        Value::Text("3".into()),
        Value::Null(neotales_dbapi::DbType::I64),
    ] {
        let mut exec = Counting {
            rows: vec![Row::new(vec![("n".into(), value)]).unwrap()],
            ..Counting::default()
        };
        assert!(run(Record::query(&mut exec).count()).is_err());
    }
    let mut exec = Counting::default();
    assert!(run(Record::query(&mut exec).count()).is_err());
}
fn row(id: i64) -> Row {
    Row::new(vec![
        ("id".into(), Value::I64(id)),
        ("name".into(), Value::Text("Ada".into())),
        ("deleted".into(), Value::Null(neotales_dbapi::DbType::Text)),
    ])
    .unwrap()
}

#[derive(Debug)]
struct DefaultsOnly(i64);
impl FromRow for DefaultsOnly {
    fn from_row(row: &Row) -> Result<Self, DbError> {
        row.read("id").map(Self)
    }
}
impl ToRow for DefaultsOnly {
    fn to_named_row(&self) -> NamedRow {
        NamedRow::new().set("id", self.0)
    }
}
impl ModelHooks for DefaultsOnly {
    fn creating(_: &Fill<Self>) -> Result<(), DbError> {
        hook("creating")
    }
    fn created(_: &Fill<Self>) -> Result<(), DbError> {
        hook("created")
    }
}
impl Model for DefaultsOnly {
    type Key = i64;
    const TABLE: &'static str = "defaults_only";
    const FIELDS: &'static [Field] = &[Field {
        column: "id",
        fillable: false,
        hidden: false,
        required: false,
        validate: |value| i64::from_value(value).map(|_| ()),
    }];
    fn key(&self) -> &i64 {
        &self.0
    }
}

#[test]
fn default_only_model_insert_dialects_hooks_and_returning() {
    for dialect in [
        Dialect::Sqlite,
        Dialect::LibSql,
        Dialect::D1,
        Dialect::Postgres,
        Dialect::Mssql,
        Dialect::MySql,
        Dialect::MariaDb,
        Dialect::ClickHouse,
    ] {
        HOOKS.with(|events| events.borrow_mut().clear());
        let mut executor = Counting {
            target: Some(dialect),
            count: 1,
            rows: vec![Row::new(vec![("id".into(), Value::I64(7))]).unwrap()],
            ..Counting::default()
        };
        let result = run(DefaultsOnly::create(&mut executor).execute());
        if dialect == Dialect::ClickHouse {
            assert!(matches!(result, Err(ModelError::Db(e)) if e.kind() == ErrorKind::Unsupported));
            assert!(executor.sql.is_empty());
            HOOKS.with(|events| assert!(events.borrow().is_empty()));
        } else {
            assert_eq!(result.unwrap(), 1);
            let suffix = if matches!(dialect, Dialect::MySql | Dialect::MariaDb) {
                " () VALUES ()"
            } else {
                " DEFAULT VALUES"
            };
            assert!(executor.sql[0].ends_with(suffix), "{:?}", executor.sql);
            HOOKS.with(|events| assert_eq!(*events.borrow(), ["creating", "created"]));
        }
        let calls = executor.sql.len();
        let result = run(DefaultsOnly::create(&mut executor).returning());
        if dialect.supports_returning() {
            assert_eq!(result.unwrap().0, 7);
            assert!(executor.sql.last().unwrap().ends_with(" RETURNING *"));
        } else {
            assert!(matches!(result, Err(ModelError::Db(e)) if e.kind() == ErrorKind::Unsupported));
            assert_eq!(executor.sql.len(), calls);
        }
    }
}
fn reset() {
    HOOKS.with(|events| events.borrow_mut().clear());
    FAIL.with(|fail| *fail.borrow_mut() = None);
}
fn events() -> Vec<&'static str> {
    HOOKS.with(|events| events.borrow().clone())
}
fn is_invalid(result: Result<u64, ModelError>) {
    assert!(
        matches!(result.unwrap_err(), ModelError::Db(error) if error.kind() == ErrorKind::InvalidArgument)
    );
}
struct Malicious;
impl ColumnValue<String> for Malicious {
    fn into_column_value_expr(self) -> Expr {
        Expr::raw("CURRENT_TIMESTAMP", vec![])
    }
}
#[test]
fn assignments_are_checked_and_first_error_is_sticky() {
    reset();
    let mut exec = Counting::default();
    assert!(matches!(
        run(Record::create(&mut exec).execute()),
        Err(ModelError::MissingField { column: "name" })
    ));
    for fill in [
        Fill::new().set(ID, 1_i64),
        Fill::new().set(SECRET, "secret"),
        Fill::new().set(DELETED, None::<String>),
    ] {
        assert!(matches!(
            run(Record::create(&mut exec).fill(fill).execute()),
            Err(ModelError::Guarded { .. })
        ));
    }
    let fill = Fill::new()
        .set(NAME, "Ada")
        .set(NAME, "duplicate")
        .set(ID, 1_i64);
    is_invalid(run(Record::create(&mut exec).fill(fill).execute()));
    is_invalid(run(Record::create(&mut exec)
        .set(TypedCol::<String>::new("other", "name"), "x")
        .execute()));
    is_invalid(run(Record::create(&mut exec)
        .set(TypedCol::<String>::new("records", "unknown"), "x")
        .execute()));
    is_invalid(run(Record::create(&mut exec)
        .set(NAME, Malicious)
        .execute()));
    assert!(
        matches!(run(Record::create(&mut exec).set(TypedCol::<i64>::new("records", "name"), 1_i64).execute()),
        Err(ModelError::Db(error)) if error.kind() == ErrorKind::WrongType)
    );
    is_invalid(run(Record::query(&mut exec).update(1).execute()));
    assert!(matches!(
        run(Record::query(&mut exec).update(1).set(ID, 2_i64).execute()),
        Err(ModelError::Guarded { .. })
    ));
    assert!(exec.sql.is_empty());
    assert!(events().is_empty());
    let fill = Fill::<Record>::new().set(NAME, "Ada");
    assert_eq!(fill.get("name"), Some(&Value::Text("Ada".into())));
}
#[test]
fn hooks_validation_dispatch_and_after_failure() {
    reset();
    let mut exec = Counting {
        count: 1,
        ..Counting::default()
    };
    run(Record::create(&mut exec)
        .set(ID, 7_i64)
        .set(NAME, "Ada")
        .set(SECRET, "x")
        .execute())
    .unwrap();
    assert_eq!(events(), ["creating", "created"]);
    reset();
    FAIL.with(|fail| *fail.borrow_mut() = Some("creating"));
    assert!(run(Record::create(&mut exec).set(NAME, "Ada").execute()).is_err());
    assert_eq!(exec.sql.len(), 1);
    reset();
    FAIL.with(|fail| *fail.borrow_mut() = Some("created"));
    assert!(matches!(
        run(Record::create(&mut exec).set(NAME, "Ada").execute()),
        Err(ModelError::AfterHook(_))
    ));
    assert_eq!(exec.sql.len(), 2);
    reset();
    run(Record::create(&mut exec)
        .set(NAME, "Ada")
        .quietly()
        .execute())
    .unwrap();
    assert!(events().is_empty());
    exec.count = 0;
    run(Record::query(&mut exec).update(1).set(NAME, "x").execute()).unwrap();
    assert_eq!(events(), ["updating"]);
    reset();
    exec.count = 1;
    exec.failure = true;
    assert!(run(Record::query(&mut exec).delete(1)).is_err());
    assert_eq!(events(), ["deleting"]);
}
struct Named;
impl Scope<Record> for Named {
    fn predicate(&self) -> Expr {
        NAME.eq("Ada").or(ID.eq(2_i64))
    }
}
#[test]
fn reads_scopes_keyed_writes_and_soft_delete_constraints() {
    reset();
    let mut exec = Counting {
        count: 1,
        ..Counting::default()
    };
    assert!(
        run(Record::query(&mut exec).scope(Named).find(1))
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        run(Record::query(&mut exec).find_or_fail(1)),
        Err(ModelError::NotFound { .. })
    ));
    exec.rows = vec![row(1)];
    assert_eq!(run(Record::query(&mut exec).all()).unwrap().len(), 1);
    assert_eq!(
        run(Record::query(&mut exec).first()).unwrap().unwrap().id,
        1
    );
    run(Record::query(&mut exec)
        .scope(Named)
        .update(1)
        .set(NAME, "new")
        .execute())
    .unwrap();
    let sql = exec.sql.last().unwrap();
    assert!(sql.contains(" OR ") && sql.contains(" AND ") && sql.contains("IS NULL"));
    is_invalid(run(Record::query(&mut exec).order_by(ID).delete(1)));
    is_invalid(run(Record::query(&mut exec).only_trashed().delete(1)));
    reset();
    run(Record::query(&mut exec).with_trashed().delete(1)).unwrap();
    assert!(exec.sql.last().unwrap().contains("CURRENT_TIMESTAMP"));
    assert!(exec.sql.last().unwrap().contains("IS NULL"));
    assert_eq!(events(), ["deleting", "deleted"]);
    reset();
    run(Record::query(&mut exec).restore(1)).unwrap();
    assert!(exec.sql.last().unwrap().contains("IS NOT NULL"));
    assert_eq!(events(), ["updating", "updated"]);
    run(Record::query(&mut exec)
        .with_trashed()
        .quietly()
        .force_delete(1))
    .unwrap();
    assert!(exec.sql.last().unwrap().starts_with("DELETE"));
    assert!(!exec.sql.last().unwrap().contains("IS NULL"));
    exec.unknown = true;
    assert!(
        matches!(run(Record::query(&mut exec).all()), Err(ModelError::Db(error)) if error.kind() == ErrorKind::Unsupported)
    );
}
struct Factory(i64);
impl ModelFactory<Record> for Factory {
    fn make(&mut self) -> Result<Fill<Record>, ModelError> {
        self.0 += 1;
        Ok(Fill::new().set(NAME, format!("record{}", self.0)))
    }
}
#[test]
fn factory_and_visible_attributes_and_redacted_errors() {
    let mut factory = Factory(0);
    let mut exec = Counting {
        count: 1,
        ..Counting::default()
    };
    run(Record::create(&mut exec)
        .fill(factory.make().unwrap())
        .execute())
    .unwrap();
    assert_eq!(factory.0, 1);
    let record = Record::from_row(&row(1)).unwrap();
    assert!(
        !record
            .visible_attributes()
            .iter()
            .any(|(column, _)| *column == "secret")
    );
    let error = ModelError::Guarded {
        column: "sensitive-column",
    };
    assert!(!format!("{error:?} {error}").contains("sensitive"));
    let error = ModelError::Db(DbError::new(ErrorKind::Server));
    assert!(std::error::Error::source(&error).is_some());
}

#[test]
fn non_soft_models_reject_deleted_scopes_and_only_absence_is_not_found() {
    let mut exec = Counting::default();
    assert!(matches!(run(Plain::query(&mut exec).only_trashed().all()),
        Err(ModelError::Db(error)) if error.kind() == ErrorKind::Unsupported));
    assert!(matches!(run(Plain::query(&mut exec).restore(1)),
        Err(ModelError::Db(error)) if error.kind() == ErrorKind::Unsupported));
    assert!(exec.sql.is_empty());
    assert!(
        run(Plain::query(&mut exec).with_trashed().all())
            .unwrap()
            .is_empty()
    );
    run(Plain::query(&mut exec).delete(1)).unwrap();
    assert!(exec.sql.last().unwrap().starts_with("DELETE"));
    exec.rows = vec![Row::new(vec![("id".into(), Value::I64(1))]).unwrap()];
    assert!(matches!(run(Plain::query(&mut exec).find_or_fail(1)),
        Err(ModelError::Db(error)) if error.kind() == ErrorKind::Missing));
}

#[test]
fn returning_confirms_write_before_decode_and_never_retries() {
    reset();
    let mut exec = Counting {
        rows: vec![row(1)],
        ..Counting::default()
    };
    let record = run(Record::create(&mut exec).set(NAME, "Ada").returning()).unwrap();
    assert_eq!(record.id, 1);
    assert_eq!(events(), ["creating", "created"]);
    assert_eq!(exec.sql.len(), 1);
    reset();
    exec.rows = vec![Row::new(vec![("id".into(), Value::I64(2))]).unwrap()];
    assert!(
        matches!(run(Record::create(&mut exec).set(NAME, "Ada").returning()),
        Err(ModelError::Db(error)) if error.kind() == ErrorKind::Missing)
    );
    assert_eq!(events(), ["creating", "created"]);
    assert_eq!(exec.sql.len(), 2);
    reset();
    exec.target = Some(Dialect::MySql);
    assert!(
        matches!(run(Record::create(&mut exec).set(NAME, "Ada").returning()),
        Err(ModelError::Db(error)) if error.kind() == ErrorKind::Unsupported)
    );
    assert!(events().is_empty());
    assert_eq!(exec.sql.len(), 2);
    exec.unknown = true;
    assert!(run(Record::create(&mut exec).set(NAME, "Ada").returning()).is_err());
    assert!(events().is_empty());
    assert_eq!(exec.sql.len(), 2);
}
#[test]
fn loaders_deduplicate_chunk_and_never_query_per_parent() {
    let mut exec = Counting::default();
    let mut parents = (0..1001)
        .map(|id| Record {
            id,
            name: String::new(),
            deleted: None,
        })
        .collect::<Vec<_>>();
    parents.push(parents[0].clone());
    assert!(
        run(load_has_many(
            &mut exec,
            &parents,
            HasMany::<Record, Record>::new("id")
        ))
        .unwrap()
        .is_empty()
    );
    assert_eq!(exec.sql.len(), 3);
    assert_eq!(exec.params, [500, 500, 1]);
    assert!(exec.sql.iter().all(|sql| sql.contains("IS NULL")));
    exec.sql.clear();
    let relation = BelongsTo::<Record, Record> {
        foreign_key: |child| Some(child.id),
    };
    assert!(
        run(load_belongs_to(&mut exec, &parents, relation))
            .unwrap()
            .is_empty()
    );
    assert_eq!(exec.sql.len(), 3);
    exec.sql.clear();
    run(load_has_one(
        &mut exec,
        &[] as &[Record],
        HasOne::<Record, Record>::new("id"),
    ))
    .unwrap();
    assert!(exec.sql.is_empty());
    exec.rows = vec![row(1), row(1)];
    assert!(
        matches!(run(load_has_one(&mut exec, &parents[..1], HasOne::<Record, Record>::new("id"))),
        Err(ModelError::Db(error)) if error.kind() == ErrorKind::TooManyRows)
    );
    exec.rows.clear();
    exec.sql.clear();
    run(load_belongs_to_many(
        &mut exec,
        &parents,
        BelongsToMany::<Record, Record>::new("edges", "parent", "related"),
    ))
    .unwrap();
    assert_eq!(exec.sql.len(), 3);
}

#[test]
fn pivot_loads_unique_edges_and_related_ids_in_separate_chunks() {
    let parents = (0..501)
        .map(|id| Record {
            id,
            name: String::new(),
            deleted: None,
        })
        .collect::<Vec<_>>();
    let edges = |range: std::ops::Range<i64>| {
        range
            .map(|id| {
                Row::new(vec![
                    ("parent".into(), Value::I64(id)),
                    ("related".into(), Value::I64(id)),
                ])
                .unwrap()
            })
            .collect::<Vec<_>>()
    };
    let mut first = edges(0..500);
    first.push(first[0].clone());
    let mut exec = Counting {
        batches: [
            first,
            edges(500..501),
            (0..500).map(row).collect(),
            vec![row(500)],
        ]
        .into(),
        ..Counting::default()
    };
    let loaded = run(load_belongs_to_many(
        &mut exec,
        &parents,
        BelongsToMany::<Record, Record>::new("edges", "parent", "related"),
    ))
    .unwrap();
    assert_eq!(loaded.len(), 501);
    assert_eq!(loaded[&0].len(), 1);
    assert_eq!(exec.params, [500, 1, 500, 1]);
    assert_eq!(exec.sql.len(), 4);
    assert!(exec.sql[2..].iter().all(|sql| sql.contains("IS NULL")));
    exec.sql.clear();
    let loaded = run(load_belongs_to(
        &mut exec,
        &parents,
        BelongsTo::<Record, Record> {
            foreign_key: |_| None,
        },
    ))
    .unwrap();
    assert!(loaded.is_empty());
    assert!(exec.sql.is_empty());
}

#[test]
fn has_one_duplicate_in_first_chunk_prevents_second_dispatch() {
    let parents = (0..501)
        .map(|id| Record {
            id,
            name: String::new(),
            deleted: None,
        })
        .collect::<Vec<_>>();
    let mut exec = Counting {
        batches: [vec![row(0), row(0)], vec![row(500)]].into(),
        ..Counting::default()
    };
    assert!(
        matches!(run(load_has_one(&mut exec, &parents, HasOne::<Record, Record>::new("id"))),
        Err(ModelError::Db(e)) if e.kind() == ErrorKind::TooManyRows)
    );
    assert_eq!(exec.sql.len(), 1);
    assert_eq!(exec.batches.len(), 1);
}

#[test]
fn cumulative_relation_budgets_and_overlapping_pivot_chunks() {
    use neotales_dbapi::model::{RelationBudget, load_belongs_to_many_with_budget};
    let parents = (0..501)
        .map(|id| Record {
            id,
            name: String::new(),
            deleted: None,
        })
        .collect::<Vec<_>>();
    let edge = |parent| {
        Row::new(vec![
            ("parent".into(), Value::I64(parent)),
            ("related".into(), Value::I64(42)),
        ])
        .unwrap()
    };
    let budget = RelationBudget {
        max_edges: 2,
        max_related: 1,
        max_output_items: 2,
    };
    // A shared large record is copied only for unique output edges.
    let large = Row::new(vec![
        ("id".into(), Value::I64(42)),
        ("name".into(), Value::Text("x".repeat(65_536))),
        ("deleted".into(), Value::Null(neotales_dbapi::DbType::Text)),
    ])
    .unwrap();
    for output_limit in [1, 2] {
        let mut exec = Counting {
            batches: [
                vec![edge(0), edge(0)],
                vec![edge(0), edge(500)],
                vec![large.clone()],
            ]
            .into(),
            ..Counting::default()
        };
        let result = run(load_belongs_to_many_with_budget(
            &mut exec,
            &parents,
            BelongsToMany::<Record, Record>::new("edges", "parent", "related"),
            RelationBudget {
                max_output_items: output_limit,
                ..budget
            },
        ));
        if output_limit == 1 {
            assert!(matches!(result, Err(ModelError::Db(e)) if e.kind() == ErrorKind::TooManyRows));
        } else {
            let loaded = result.unwrap();
            assert_eq!(loaded.len(), 2);
            assert_eq!(loaded[&0].len(), 1);
            assert_eq!(loaded[&500][0].name.len(), 65_536);
        }
        assert_eq!(exec.params, [500, 1, 1]);
    }
    for budget in [
        RelationBudget {
            max_edges: 1,
            ..RelationBudget::default()
        },
        RelationBudget {
            max_related: 0,
            ..RelationBudget::default()
        },
    ] {
        let mut exec = Counting {
            batches: [vec![edge(0), edge(1)]].into(),
            ..Counting::default()
        };
        assert!(
            matches!(run(load_belongs_to_many_with_budget(&mut exec, &parents,
            BelongsToMany::<Record, Record>::new("edges", "parent", "related"), budget)),
            Err(ModelError::Db(e)) if e.kind() == ErrorKind::TooManyRows)
        );
        assert_eq!(exec.sql.len(), 1);
        assert_eq!(exec.query_overrides, 1);
    }
}

#[test]
fn simple_relation_budgets_are_cumulative_across_chunks() {
    use neotales_dbapi::model::{
        RelationBudget, load_belongs_to_with_budget, load_has_many_with_budget,
        load_has_one_with_budget,
    };
    let parents = (0..501)
        .map(|id| Record {
            id,
            name: String::new(),
            deleted: None,
        })
        .collect::<Vec<_>>();
    for budget in [
        RelationBudget {
            max_edges: 1,
            ..RelationBudget::default()
        },
        RelationBudget {
            max_related: 1,
            ..RelationBudget::default()
        },
        RelationBudget {
            max_output_items: 1,
            ..RelationBudget::default()
        },
    ] {
        for loader in 0..3 {
            let mut exec = Counting {
                batches: [vec![row(0)], vec![row(500)]].into(),
                ..Counting::default()
            };
            let result = match loader {
                0 => run(load_belongs_to_with_budget(
                    &mut exec,
                    &parents,
                    BelongsTo::<Record, Record> {
                        foreign_key: |r| Some(r.id),
                    },
                    budget,
                ))
                .map(|_| ()),
                1 => run(load_has_one_with_budget(
                    &mut exec,
                    &parents,
                    HasOne::<Record, Record>::new("id"),
                    budget,
                ))
                .map(|_| ()),
                _ => run(load_has_many_with_budget(
                    &mut exec,
                    &parents,
                    HasMany::<Record, Record>::new("id"),
                    budget,
                ))
                .map(|_| ()),
            };
            assert!(matches!(result, Err(ModelError::Db(e)) if e.kind() == ErrorKind::TooManyRows));
        }
    }
}

#[test]
fn model_writes_render_once_before_hooks_and_dispatch_once() {
    struct InvalidRender;
    impl Scope<Record> for InvalidRender {
        fn predicate(&self) -> Expr {
            Expr::raw("?", vec![])
        }
    }
    for operation in 0..6 {
        reset();
        let mut exec = Counting {
            count: 1,
            trace_dispatch: true,
            rows: vec![row(1)],
            ..Counting::default()
        };
        match operation {
            0 => {
                run(Record::create(&mut exec).set(NAME, "x").execute()).unwrap();
            }
            1 => {
                run(Record::create(&mut exec).set(NAME, "x").returning()).unwrap();
            }
            2 => {
                run(Record::query(&mut exec).update(1).set(NAME, "x").execute()).unwrap();
            }
            3 => {
                run(Record::query(&mut exec).delete(1)).unwrap();
            }
            4 => {
                run(Record::query(&mut exec).restore(1)).unwrap();
            }
            _ => {
                run(Record::query(&mut exec).force_delete(1)).unwrap();
            }
        }
        let expected = match operation {
            0 | 1 => ["creating", "dispatch", "created"],
            2 | 4 => ["updating", "dispatch", "updated"],
            _ => ["deleting", "dispatch", "deleted"],
        };
        assert_eq!(events(), expected);
        assert_eq!(exec.dialect_reads.load(Ordering::SeqCst), 1);
        assert_eq!(exec.sql.len(), 1);
        assert_eq!(exec.query_overrides, 1);
    }
    reset();
    let mut exec = Counting::default();
    assert!(
        run(Record::query(&mut exec)
            .scope(InvalidRender)
            .update(1)
            .set(NAME, "x")
            .execute())
        .is_err()
    );
    assert_eq!(exec.dialect_reads.load(Ordering::SeqCst), 1);
    assert!(events().is_empty());
    assert!(exec.sql.is_empty());
    reset();
    FAIL.with(|f| *f.borrow_mut() = Some("creating"));
    assert!(run(Record::create(&mut exec).set(NAME, "x").execute()).is_err());
    assert_eq!(events(), ["creating"]);
    assert_eq!(exec.dialect_reads.load(Ordering::SeqCst), 2);
    assert!(exec.sql.is_empty());
    reset();
}

#[test]
fn model_first_find_and_exists_preserve_query_overrides() {
    for operation in 0..3 {
        let mut exec = Counting {
            rows: vec![row(1)],
            ..Default::default()
        };
        let borrowed: &mut dyn Executor = &mut exec;
        match operation {
            0 => {
                run(borrowed.model::<Record>().first()).unwrap();
            }
            1 => {
                run(borrowed.model::<Record>().find(1)).unwrap();
            }
            _ => {
                assert!(run(borrowed.model::<Record>().exists()).unwrap());
            }
        }
        assert_eq!(exec.query_overrides, 1);
        assert_eq!(exec.sql.len(), 1);
    }
}
