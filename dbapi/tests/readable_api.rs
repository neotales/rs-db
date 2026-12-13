//! Compile-pass imports and dispatch contracts for the application API.
use neotales_dbapi::prelude::*;
use neotales_dbapi::{
    BufferedReader, Capabilities, DbFuture, Executor, Parameter, Reader, Value,
    query::{Delete, Expr, Insert, Update},
};
use std::{
    future::Future,
    sync::Mutex,
    task::{Context, Poll, Waker},
    time::Duration,
};

fn run<T>(future: impl Future<Output = Result<T, DbError>>) -> Result<T, DbError> {
    let mut future = Box::pin(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("in-memory future pending"),
    }
}

#[derive(Default)]
struct Spy {
    dialect: Option<Dialect>,
    calls: Mutex<Vec<(String, QueryOptions)>>,
}

impl Spy {
    fn new(dialect: Dialect) -> Self {
        Self {
            dialect: Some(dialect),
            ..Self::default()
        }
    }
    fn record(&self, sql: &str, options: QueryOptions) {
        self.calls.lock().unwrap().push((sql.to_owned(), options));
    }
    fn sql(&self) -> String {
        self.calls.lock().unwrap().last().unwrap().0.clone()
    }
}

impl Pool for Spy {
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    fn dialect(&self) -> Option<Dialect> {
        self.dialect
    }
    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
        panic!("single pool operation must not acquire")
    }
    fn execute_async<'a>(&'a self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        Box::pin(async move {
            self.record(sql, options);
            Ok(1)
        })
    }
    fn fetch_all_async<'a>(
        &'a self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Vec<Row>> {
        Box::pin(async move {
            self.record(sql, options);
            Ok(vec![Row::new(vec![("id".into(), Value::I64(7))])?])
        })
    }
    fn fetch_first_async<'a>(
        &'a self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Option<Row>> {
        Box::pin(async move {
            self.record(sql, options);
            Ok(Some(Row::new(vec![("id".into(), Value::I64(7))])?))
        })
    }
    fn fetch_one_async<'a>(&'a self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, Row> {
        Box::pin(async move {
            self.record(sql, options);
            Row::new(vec![("id".into(), Value::I64(7))])
        })
    }
}

impl Session for Spy {
    fn execute_trusted_script_async<'a>(
        &'a mut self,
        _: &'a str,
        _: QueryOptions,
    ) -> DbFuture<'a, ()> {
        panic!("not used")
    }
    fn dialect(&self) -> Option<Dialect> {
        self.dialect
    }
    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        Pool::execute_async(self, sql, options)
    }
    fn fetch_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        self.record(sql, options);
        Box::pin(async { Ok(Box::new(BufferedReader::new(vec![])) as Box<dyn Reader>) })
    }
    fn begin_async<'a>(&'a mut self, _: TxOptions) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        panic!("not used")
    }
}

const DIALECTS: [Dialect; 8] = [
    Dialect::Postgres,
    Dialect::Sqlite,
    Dialect::LibSql,
    Dialect::D1,
    Dialect::MySql,
    Dialect::MariaDb,
    Dialect::Mssql,
    Dialect::ClickHouse,
];

#[test]
fn prelude_and_schema_prelude_are_unambiguous() {
    fn row_traits<T: FromRow + ToRow>() {}
    // Schema-only callers also get the concrete pool extension.
    fn schema_only(pool: &Spy) {
        use neotales_dbapi::schema::prelude::*;
        let _ = PoolQueryExt::schema(pool);
    }
    let pool = Spy::new(Dialect::Sqlite);
    schema_only(&pool);
    let _ = PoolQueryExt::schema(&pool);
    let _: Expr = all([any([col("id").eq(1)]), not(col("id").eq(2))]);
    let _ = [
        sum(col("id")),
        avg(col("id")),
        min(col("id")),
        max(col("id")),
    ];
    let _ = (lit(1), param(2), qcol("u", "id"), row! { id: 1 });
    let _: Option<SchemaBuilder> = None;
    let _: Option<SchemaPlan> = None;
    let _ = row_traits::<Record>;
}

struct Record;
impl FromRow for Record {
    fn from_row(_: &Row) -> Result<Self, DbError> {
        Ok(Self)
    }
}
impl ToRow for Record {
    fn to_named_row(&self) -> neotales_dbapi::query::NamedRow {
        row! { id: 7 }
    }
}

#[cfg(feature = "macros")]
#[test]
fn prelude_macros_compile() {
    #[derive(Table, FromRow, ToRow)]
    #[db(table = "items")]
    struct Item {
        id: i64,
    }
    let statement = sql!("SELECT {7_i64}");
    assert_eq!(
        statement
            .render(Dialect::Sqlite)
            .unwrap()
            .parameters()
            .len(),
        1
    );
    let item = Item { id: 7 };
    assert_eq!(item.id, 7);
    assert!(
        Select::from_table("items")
            .select("id")
            .filter(Item::id.eq(7))
            .render(Dialect::Sqlite)
            .is_ok()
    );
}

#[cfg(feature = "model")]
#[test]
fn prelude_model_types_compile() {
    let _: Option<ModelError> = None;
    let _ = std::any::type_name::<ModelError>();
}

#[cfg(feature = "model-macros")]
#[test]
fn prelude_model_attribute_compiles() {
    #[model(table = "users")]
    struct User {
        id: i64,
    }
    fn is_model<M: Model>() {}
    is_model::<User>();
    let _: Option<Fill<User>> = None;
}

#[test]
fn indexed_sql_compiles_once_to_native_parameters_for_all_dialects() {
    for dialect in DIALECTS {
        let pool = Spy::new(dialect);
        let built = PoolQueryExt::sql(&pool, "SELECT ?2, ?1, ?2")
            .bind(7_i64)
            .bind("Ada")
            .render()
            .unwrap();
        let expected = match dialect {
            Dialect::Postgres => "SELECT $2, $1, $2",
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => "SELECT ?2, ?1, ?2",
            Dialect::MySql | Dialect::MariaDb => "SELECT ?, ?, ?",
            Dialect::Mssql => "SELECT @P2, @P1, @P2",
            Dialect::ClickHouse => "SELECT {p2:String}, {p1:Int64}, {p2:String}",
            _ => panic!("unexpected test dialect"),
        };
        assert_eq!(built.sql(), expected);
        let parameters = if matches!(dialect, Dialect::MySql | Dialect::MariaDb) {
            vec![
                Parameter::text("Ada"),
                Parameter::i64(7),
                Parameter::text("Ada"),
            ]
        } else {
            vec![Parameter::i64(7), Parameter::text("Ada")]
        };
        assert_eq!(built.parameters(), parameters);
        let cap = RowLimit::new(3, 4096).unwrap();
        let value: (i64,) = run(PoolQueryExt::sql(&pool, "SELECT ?1")
            .bind(7_i64)
            .row_limit(cap)
            .timeout(Duration::from_secs(1))
            .one_as())
        .unwrap();
        assert_eq!(value, (7,));
        let calls = pool.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].1.parameter_mode,
            neotales_dbapi::ParameterMode::Native
        );
        assert_eq!(
            calls[0]
                .1
                .resolved_limit(neotales_dbapi::PoolDefaults::default()),
            cap
        );
    }
}

#[test]
fn invalid_sql_and_conversion_errors_never_dispatch() {
    let pool = Spy::new(Dialect::Sqlite);
    for statement in ["SELECT ?", "SELECT ?2", "SELECT ?1; SELECT ?1"] {
        assert!(run(PoolQueryExt::sql(&pool, statement).bind(7).all()).is_err());
    }
    assert!(
        run(PoolQueryExt::sql(&pool, "SELECT ?1")
            .bind(f64::NAN)
            .bind(7)
            .all())
        .is_err()
    );
    assert!(pool.calls.lock().unwrap().is_empty());
}

#[test]
fn executor_and_dyn_entry_points_use_same_terminals() {
    let mut spy = Spy::new(Dialect::Sqlite);
    let pool: &dyn Pool = &spy;
    assert_eq!(
        run(pool.sql("SELECT ?1").bind(7).scalar_as::<i64>()).unwrap(),
        7
    );
    let session: &mut dyn Session = &mut spy;
    assert!(
        run(session.sql("SELECT ?1").bind(7).all_as::<(i64,)>())
            .unwrap()
            .is_empty()
    );
    let mut exec = &spy;
    let db: &mut dyn Executor = &mut exec;
    assert_eq!(
        run(db
            .query(&Insert::into("items").row(row! { id: 7 }))
            .execute())
        .unwrap(),
        1
    );
    assert_eq!(
        run(db.sql("SELECT ?1").bind(7).scalar_as::<i64>()).unwrap(),
        7
    );
}

#[test]
fn simple_first_clamps_limit_without_changing_one_or_raw_sql() {
    for dialect in DIALECTS {
        let pool = Spy::new(dialect);
        let query = Select::from_table("items")
            .select("id")
            .order_asc("id")
            .limit(20)
            .offset(4);
        run(PoolQueryExt::query(&pool, &query).first()).unwrap();
        let expected = query.clone().limit(1).render(dialect).unwrap();
        assert_eq!(pool.sql(), expected.sql());
        if dialect == Dialect::Mssql {
            assert_eq!(
                pool.sql(),
                "SELECT [id] FROM [items] ORDER BY [id] ASC OFFSET 4 ROWS FETCH NEXT 1 ROWS ONLY"
            );
        }
        run(PoolQueryExt::query(&pool, &query).one()).unwrap();
        assert_eq!(pool.sql(), query.render(dialect).unwrap().sql());
        let zero = query.clone().limit(0);
        run(PoolQueryExt::query(&pool, &zero).first_as::<(i64,)>()).unwrap();
        assert_eq!(pool.sql(), zero.render(dialect).unwrap().sql());
        run(PoolQueryExt::from(&pool, "items")
            .select("id")
            .order_asc("id")
            .first())
        .unwrap();
        assert_eq!(
            pool.sql(),
            Select::from_table("items")
                .select("id")
                .order_asc("id")
                .limit(1)
                .render(dialect)
                .unwrap()
                .sql()
        );
        run(PoolQueryExt::sql(&pool, "SELECT ?1").bind(7).first()).unwrap();
        assert!(!pool.sql().contains("LIMIT"));
    }
}

#[test]
fn grouped_where_never_widens_read_or_write_constraints() {
    for dialect in DIALECTS {
        let predicate = [col("a").eq(1), col("b").eq(2)];
        let select = Select::from_table("items")
            .select("id")
            .where_eq("tenant", 7)
            .where_any(predicate.clone())
            .where_between("age", 18, 65);
        let update = Update::table("items")
            .set("active", true)
            .where_eq("tenant", 7)
            .where_any(predicate.clone())
            .where_not_between("age", 18, 65);
        let delete = Delete::from("items")
            .where_eq("tenant", 7)
            .where_any(predicate);
        for (index, query) in [&select as &dyn Query, &update, &delete]
            .into_iter()
            .enumerate()
        {
            if dialect == Dialect::ClickHouse && index > 0 {
                assert_eq!(
                    query.render(dialect).unwrap_err().kind(),
                    ErrorKind::Unsupported
                );
                continue;
            }
            let built = query.render(dialect).unwrap();
            assert!(built.sql().contains(" AND "));
            assert!(built.sql().contains(" OR "));
            assert!(
                built
                    .parameters()
                    .iter()
                    .any(|p| p.value() == &Value::I64(7))
            );
        }
        for query in [
            &Select::from_table("items").where_any(Vec::<Expr>::new()) as &dyn Query,
            &Update::table("items")
                .set("x", 1)
                .where_any(Vec::<Expr>::new()),
            &Delete::from("items").where_any(Vec::<Expr>::new()),
        ] {
            assert_eq!(
                query.render(dialect).unwrap_err().kind(),
                ErrorKind::InvalidArgument
            );
        }
        let aggregate = Select::from_table("items")
            .select_expr(sum(col("amount")))
            .select_expr(avg(col("amount")))
            .select_expr(min(col("amount")))
            .select_expr(max(col("amount")));
        let sql = aggregate.render(dialect).unwrap();
        for name in ["SUM(", "AVG(", "MIN(", "MAX("] {
            assert!(sql.sql().contains(name));
        }
    }
}

#[test]
fn first_retains_late_ast_errors_and_skips_locks_compounds_and_overrides() {
    let pool = Spy::new(Dialect::Postgres);
    let invalid = Select::from_table("items").select("bad\0column").limit(20);
    assert!(run(PoolQueryExt::query(&pool, &invalid).first()).is_err());
    assert!(pool.calls.lock().unwrap().is_empty());
    let locked = Select::from_table("items")
        .select("id")
        .lock(neotales_dbapi::query::LockMode::ForUpdate);
    let compound = Select::from_table("items")
        .select("id")
        .union(Select::from_table("other").select("id"))
        .limit(20);
    let overridden = Select::from_table("items").select("id").override_raw(
        Dialect::Postgres,
        "SELECT 9 LIMIT 20",
        vec![],
    );
    for query in [&locked, &compound, &overridden] {
        run(PoolQueryExt::query(&pool, query).first()).unwrap();
        assert_eq!(pool.sql(), query.render(Dialect::Postgres).unwrap().sql());
    }
    run(PoolQueryExt::insert_into(&pool, "items")
        .set("id", 7)
        .returning("id")
        .first())
    .unwrap();
    assert_eq!(
        pool.sql(),
        "INSERT INTO \"items\" (\"id\") VALUES ($1) RETURNING \"id\""
    );
    let top = Select::from_table("items").select("id");
    let mssql = Spy::new(Dialect::Mssql);
    run(PoolQueryExt::query(&mssql, &top).first()).unwrap();
    assert_eq!(mssql.sql(), "SELECT TOP (1) [id] FROM [items]");
    let offset_pool = Spy::new(Dialect::MySql);
    let offset_only = Select::from_table("items").select("id").offset(4);
    run(PoolQueryExt::query(&offset_pool, &offset_only).first()).unwrap();
    assert_eq!(
        offset_pool.sql(),
        "SELECT `id` FROM `items` LIMIT 1 OFFSET 4"
    );
    let before = pool.calls.lock().unwrap().len();
    assert!(
        run(PoolQueryExt::sql(&pool, "INSERT INTO items VALUES (?1)")
            .bind(7)
            .row_limit(RowLimit::ONE)
            .execute())
        .is_err()
    );
    assert_eq!(pool.calls.lock().unwrap().len(), before);
}

mod schema_import_only {
    use neotales_dbapi::schema::prelude::*;
    pub(super) fn concrete_schema<P: neotales_dbapi::Pool>(pool: &P) {
        let _ = pool.schema();
    }
}

#[test]
fn schema_prelude_enables_concrete_pool_method() {
    schema_import_only::concrete_schema(&Spy::new(Dialect::Sqlite));
}

#[test]
fn built_query_requires_known_matching_session_dialect() {
    let built = Select::from_table("items")
        .select("id")
        .render(Dialect::Sqlite)
        .unwrap();
    for dialect in [None, Some(Dialect::Postgres)] {
        let mut spy = Spy {
            dialect,
            ..Spy::default()
        };
        assert_eq!(
            run(built.execute_async(&mut spy)).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            run(built.fetch_all_async(&mut spy, RowLimit::ONE))
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            run(built.fetch_one_async(&mut spy, RowLimit::ONE))
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            run(built.fetch_first_async(&mut spy, RowLimit::ONE))
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
        assert!(spy.calls.lock().unwrap().is_empty());
    }
    let mut spy = Spy::new(Dialect::Sqlite);
    assert_eq!(run(built.execute_async(&mut spy)).unwrap(), 1);
}

#[test]
fn parameter_mode_and_duplicate_name_errors_are_sticky() {
    use neotales_dbapi::{ParameterMode, PoolDefaults};
    let options = [
        QueryOptions::new().named([("x", Parameter::i64(1)), ("x", Parameter::i64(2))]),
        QueryOptions::new()
            .bind_named("x", Parameter::i64(1))
            .bind_named("x", Parameter::i64(2)),
        QueryOptions::new().positional([]).indexed([]),
        QueryOptions::new()
            .indexed([])
            .named([("x", Parameter::i64(1))]),
        QueryOptions::new().named::<_, &str>([]).positional([]),
    ];
    for mut options in options {
        let pool = neotales_dbapi::PolicyPool::new(
            Spy::new(Dialect::Sqlite),
            neotales_dbapi::PoolPolicy::default(),
        );
        assert_eq!(
            run(pool.fetch_all_async("SELECT @x", options.clone()))
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(
            run(pool.execute_async("SELECT @x", options.clone()))
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
        options.parameter_mode = ParameterMode::Native;
        assert_eq!(
            options
                .resolve_for_dialect("SELECT 1", Dialect::Sqlite)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(
            options
                .prepare_provider(PoolDefaults::default())
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(
            options.validate_execute().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
    }
    let options = QueryOptions::new().bind_named("x", Parameter::i64(7));
    assert!(
        options
            .resolve_for_dialect("SELECT @x WHERE @x = @x", Dialect::Sqlite)
            .is_ok()
    );
    assert!(
        options
            .resolve_for_dialect("SELECT :x WHERE :x = :x", Dialect::Postgres)
            .is_ok()
    );
}

#[test]
fn sql_runner_terminals_configuration_and_redaction() {
    use neotales_dbapi::{QuerySetting, ReplaySafety, TimeoutSetting};
    let pool = Spy::new(Dialect::Sqlite);
    let db: &dyn Pool = &pool;
    assert_eq!(
        run(db.sql("UPDATE items SET id = ?1").bind(7).execute()).unwrap(),
        1
    );
    assert_eq!(run(db.sql("SELECT ?1").bind(7).all()).unwrap().len(), 1);
    assert_eq!(
        run(db.sql("SELECT ?1").bind(7).all_as::<(i64,)>()).unwrap(),
        [(7,)]
    );
    assert!(run(db.sql("SELECT ?1").bind(7).first()).unwrap().is_some());
    assert_eq!(
        run(db.sql("SELECT ?1").bind(7).first_as::<(i64,)>()).unwrap(),
        Some((7,))
    );
    assert_eq!(
        run(db.sql("SELECT ?1").bind(7).one())
            .unwrap()
            .read_at::<i64>(0)
            .unwrap(),
        7
    );
    assert_eq!(
        run(db.sql("SELECT ?1").bind(7).scalar()).unwrap(),
        Value::I64(7)
    );
    assert_eq!(
        run(db
            .sql("SELECT ?1")
            .bind(7)
            .no_timeout()
            .replay_safe()
            .telemetry(QuerySetting::Off)
            .sql_capture(QuerySetting::Off)
            .scalar_as::<i64>())
        .unwrap(),
        7
    );
    let calls = pool.calls.lock().unwrap();
    let options = &calls.last().unwrap().1;
    assert_eq!(options.timeout, TimeoutSetting::Disabled);
    assert_eq!(options.replay_safety, ReplaySafety::ExplicitlyReplaySafe);
    assert_eq!(options.telemetry, QuerySetting::Off);
    assert_eq!(options.sql_capture, QuerySetting::Off);
    let runner = db
        .sql("SELECT ?1 /* private-sql-marker */")
        .bind("private-value-marker");
    let debug = format!("{runner:?}");
    assert!(!debug.contains("private-sql-marker"));
    assert!(!debug.contains("private-value-marker"));
}
