//! Portable DDL golden matrix and fail-closed boundary tests.
use neotales_dbapi::query::{Select, prelude::col};
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{DbError, DbFuture, QueryOptions, Reader, Session, Transaction, TxOptions};
use neotales_dbapi::{Dialect, ErrorKind};
use std::sync::{Arc, Mutex};

const DIALECTS: [Dialect; 8] = [
    Dialect::Sqlite,
    Dialect::LibSql,
    Dialect::D1,
    Dialect::Postgres,
    Dialect::MySql,
    Dialect::MariaDb,
    Dialect::Mssql,
    Dialect::ClickHouse,
];
fn quote(d: Dialect, s: &str) -> String {
    match d {
        Dialect::MySql | Dialect::MariaDb | Dialect::ClickHouse => format!("`{s}`"),
        Dialect::Mssql => format!("[{s}]"),
        _ => format!("\"{s}\""),
    }
}
fn sqlite(d: Dialect) -> bool {
    matches!(d, Dialect::Sqlite | Dialect::LibSql | Dialect::D1)
}

#[test]
fn checks_matrix() {
    for d in DIALECTS {
        let t = quote(d, "items");
        let c = quote(d, "positive");
        let x = quote(d, "value");
        let create = CreateTable::new("items", |b| {
            b.integer("value");
            b.check("positive", col("value").gt(0));
        });
        assert!(
            create.to_sql(d).unwrap()[0].contains(&format!("constraint {c} check (({x} > 0))"))
        );
        let add = AlterTable::add_check("items", "positive", col("value").gt(0));
        let drop = AlterTable::drop_check("items", "positive");
        let replace = AlterTable::replace_check("items", "positive", col("value").gt(1));
        if sqlite(d) || d == Dialect::ClickHouse {
            for op in [add.clone(), drop.clone(), replace.clone()] {
                assert_eq!(op.to_sql(d).unwrap_err().kind(), ErrorKind::Unsupported);
                if sqlite(d) {
                    let preview = SchemaPlan::new()
                        .with(op)
                        .preview(d, &SchemaCompileOptions::default())
                        .unwrap();
                    assert!(matches!(
                        preview.operations[0].outcome,
                        SchemaOpPreview::RequiresLiveInspection
                    ));
                }
            }
        } else {
            let kind = if d == Dialect::MySql {
                "check"
            } else {
                "constraint"
            };
            assert_eq!(
                add.to_sql(d).unwrap(),
                [format!(
                    "alter table {t} add constraint {c} check (({x} > 0))"
                )]
            );
            assert_eq!(
                drop.to_sql(d).unwrap(),
                [format!("alter table {t} drop {kind} {c}")]
            );
            let expected = if d == Dialect::Mssql {
                vec![
                    format!("alter table {t} drop constraint {c}"),
                    format!("alter table {t} add constraint {c} check (({x} > 1))"),
                ]
            } else {
                vec![format!(
                    "alter table {t} drop {kind} {c}, add constraint {c} check (({x} > 1))"
                )]
            };
            assert_eq!(replace.to_sql(d).unwrap(), expected);
        }
        assert!(SchemaOp::from(add).reverse().is_some());
        assert!(SchemaOp::from(drop).reverse().is_none());
        assert!(SchemaOp::from(replace).reverse().is_none());
        for op in [
            AlterTable::new("items", |b| {
                b.check("c", col("value").gt(0));
                b.check("C", col("value").gt(1));
            }),
            AlterTable::new("items", |b| {
                b.drop_check("c");
                b.replace_check("c", col("value").gt(1));
            }),
            AlterTable::replace_check("items", "bad\0name", col("value").gt(0)),
        ] {
            assert_eq!(op.to_sql(d).unwrap_err().kind(), ErrorKind::InvalidArgument);
        }
        for create in [
            CreateTable::new("items", |b| {
                b.integer("value");
                b.drop_check("c");
            }),
            CreateTable::new("items", |b| {
                b.integer("value");
                b.replace_check("c", col("value").gt(1));
            }),
        ] {
            assert_eq!(
                create.to_sql(d).unwrap_err().kind(),
                ErrorKind::InvalidArgument
            );
        }
    }
    assert_eq!(
        AlterTable::new("t", |b| {
            b.drop_check("c");
            b.add_check("c", col("x").gt(0));
        })
        .to_sql(Dialect::Postgres)
        .unwrap()
        .len(),
        2
    );
}

#[test]
fn view_matrix() {
    for d in DIALECTS {
        let v = quote(d, "v");
        let aliases = if d == Dialect::ClickHouse {
            String::new()
        } else {
            format!(" ({})", quote(d, "alias"))
        };
        for (body, query_sql) in [
            (ViewBody::from(Select::new().select_expr(1)), "SELECT 1"),
            (ViewBody::trusted_sql("select 1"), "select 1"),
        ] {
            let plain = create_view("v", body);
            let view = if d == Dialect::ClickHouse {
                assert_eq!(
                    plain
                        .clone()
                        .columns(["alias"])
                        .to_sql(d)
                        .unwrap_err()
                        .kind(),
                    ErrorKind::Unsupported
                );
                plain
            } else {
                plain.columns(["alias"])
            };
            assert_eq!(
                view.to_sql(d).unwrap(),
                [format!("create view {v}{aliases} as {query_sql}")]
            );
            let replacement = view.clone().or_replace().to_sql(d);
            if sqlite(d) {
                assert_eq!(replacement.unwrap_err().kind(), ErrorKind::Unsupported);
            } else {
                let kw = if d == Dialect::Mssql {
                    "alter"
                } else {
                    "replace"
                };
                assert_eq!(
                    replacement.unwrap(),
                    [format!("create or {kw} view {v}{aliases} as {query_sql}")]
                );
            }
            let conditional = view.clone().if_not_exists().to_sql(d);
            if sqlite(d) || matches!(d, Dialect::MariaDb | Dialect::ClickHouse) {
                assert_eq!(
                    conditional.unwrap(),
                    [format!(
                        "create view if not exists {v}{aliases} as {query_sql}"
                    )]
                );
            } else {
                assert_eq!(conditional.unwrap_err().kind(), ErrorKind::Unsupported);
            }
            assert_eq!(
                view.or_replace()
                    .if_not_exists()
                    .to_sql(d)
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidArgument
            );
        }
    }
}

#[test]
fn view_drop_alias_validation_and_materialized_matrix() {
    for d in DIALECTS {
        let v = quote(d, "v");
        assert_eq!(
            drop_view("v").if_exists().to_sql(d).unwrap(),
            [format!("drop view if exists {v}")]
        );
        let cascade = drop_view("v").cascade().to_sql(d);
        if d == Dialect::Postgres {
            assert_eq!(cascade.unwrap(), [format!("drop view {v} cascade")]);
        } else {
            assert_eq!(cascade.unwrap_err().kind(), ErrorKind::Unsupported);
        }
        for columns in [vec![], vec!["a", "a"], vec!["bad\0name"]] {
            assert_eq!(
                create_view("v", ViewBody::trusted_sql("select 1"))
                    .columns(columns)
                    .to_sql(d)
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidArgument
            );
        }
        assert_eq!(
            create_view("v", Select::new().select_expr(1))
                .columns(["a", "b"])
                .to_sql(d)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
        assert!(
            create_view("v", ViewBody::trusted_sql("select ';?@name'"))
                .to_sql(d)
                .is_ok()
        );
        let materialized = create_view("v", ViewBody::trusted_sql("select 1"))
            .materialized()
            .if_not_exists()
            .to_sql(d);
        if d == Dialect::Postgres {
            assert_eq!(
                materialized.unwrap(),
                ["create materialized view if not exists \"v\" as select 1"]
            );
        } else {
            assert_eq!(materialized.unwrap_err().kind(), ErrorKind::Unsupported);
        }
    }
}

#[test]
fn clickhouse_rejects_unsupported_view_shapes_on_create() {
    for op in [
        SchemaOp::from(create_view("v", ViewBody::trusted_sql("select 1")).materialized()),
        SchemaOp::from(create_view("v", Select::new().select_expr(1)).columns(["one"])),
    ] {
        let error = op.to_sql(Dialect::ClickHouse).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
    }
}

#[test]
fn mssql_view_batch_script() {
    let script = SchemaPlan::new()
        .with(CreateTable::new("t", |b| {
            b.integer("id");
        }))
        .with(create_view("v", ViewBody::trusted_sql("select 1")))
        .with(drop_view("old"))
        .to_script(Dialect::Mssql)
        .unwrap();
    assert_eq!(
        script,
        "create table [t] ([id] int not null)\nGO\ncreate view [v] as select 1\nGO\ndrop view [old]"
    );
}

#[test]
fn ownership() {
    let plain = create_view("app.v", ViewBody::trusted_sql("select 1"));
    assert_eq!(
        SchemaOp::from(plain.clone())
            .reverse()
            .unwrap()
            .to_sql(Dialect::Postgres)
            .unwrap(),
        ["drop view if exists \"app\".\"v\""]
    );
    for op in [
        SchemaOp::from(plain.clone().or_replace()),
        plain.if_not_exists().into(),
        CreateTable::new("t", |b| {
            b.integer("id");
        })
        .if_not_exists()
        .into(),
        CreateIndex::new("t", "id").if_not_exists().into(),
        CreateSchema::new("app").if_not_exists().into(),
    ] {
        assert!(op.reverse().is_none());
    }
    for op in [
        SchemaOp::from(CreateTable::new("t", |b| {
            b.integer("id");
        })),
        CreateIndex::new("t", "id").into(),
        CreateSchema::new("app").into(),
    ] {
        assert!(op.reverse().is_some());
    }
}

#[test]
fn typed_drops_matrix() {
    for d in DIALECTS {
        let n = quote(d, "name");
        let trigger = drop_trigger("name").if_exists();
        if d == Dialect::Postgres {
            assert_eq!(
                trigger.to_sql(d).unwrap_err().kind(),
                ErrorKind::Unsupported
            );
            assert_eq!(
                trigger.on("app.t").to_sql(d).unwrap(),
                ["drop trigger if exists \"name\" on \"app\".\"t\""]
            );
            assert_eq!(
                drop_trigger("app.name")
                    .on("t")
                    .to_sql(d)
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidArgument
            );
        } else if d == Dialect::ClickHouse {
            assert_eq!(
                trigger.to_sql(d).unwrap_err().kind(),
                ErrorKind::Unsupported
            );
        } else {
            assert_eq!(
                trigger.to_sql(d).unwrap(),
                [format!("drop trigger if exists {n}")]
            );
            assert_eq!(
                trigger.on("t").to_sql(d).unwrap_err().kind(),
                ErrorKind::Unsupported
            );
        }
        let function = drop_function("name").if_exists();
        if d == Dialect::Postgres {
            assert_eq!(
                function.to_sql(d).unwrap_err().kind(),
                ErrorKind::Unsupported
            );
            assert_eq!(
                function.clone().no_args().to_sql(d).unwrap(),
                ["drop function if exists \"name\"()"]
            );
            assert_eq!(
                function
                    .signature([
                        PgArgType::named("pg_catalog.int4"),
                        PgArgType::named("text").array()
                    ])
                    .cascade()
                    .to_sql(d)
                    .unwrap(),
                ["drop function if exists \"name\"(\"pg_catalog\".\"int4\", \"text\"[]) cascade"]
            );
        } else if sqlite(d) {
            assert_eq!(
                function.to_sql(d).unwrap_err().kind(),
                ErrorKind::Unsupported
            );
        } else {
            assert_eq!(
                function.to_sql(d).unwrap(),
                [format!("drop function if exists {n}")]
            );
            assert_eq!(
                function.clone().no_args().to_sql(d).unwrap_err().kind(),
                ErrorKind::Unsupported
            );
            assert_eq!(
                function.cascade().to_sql(d).unwrap_err().kind(),
                ErrorKind::Unsupported
            );
        }
        assert!(SchemaOp::from(drop_trigger("name")).reverse().is_none());
        assert!(SchemaOp::from(drop_function("name")).reverse().is_none());
    }
    assert_eq!(
        drop_function("app.f")
            .to_sql(Dialect::ClickHouse)
            .unwrap_err()
            .kind(),
        ErrorKind::Unsupported
    );
    assert!(
        !format!(
            "{:?}",
            drop_function("secret").signature([PgArgType::named("secret")])
        )
        .contains("secret")
    );
}

#[test]
fn malformed_argument_types_are_invalid_on_every_provider() {
    for d in DIALECTS {
        for name in ["", "bad name", "pg_catalog..int4", "int4[]"] {
            assert_eq!(
                drop_function("f")
                    .signature([PgArgType::named(name)])
                    .to_sql(d)
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidArgument
            );
        }
    }
}

#[test]
fn view_fragment_lexing_and_opaque_projection_width() {
    use neotales_dbapi::query::Expr;
    for d in DIALECTS {
        for sql in [
            "/* query */ WITH q AS (SELECT 1 AS id) SELECT id FROM q",
            "select 'it''s ; ? @x'",
            "select 1 -- trailing comment",
        ] {
            assert!(
                create_view("v", ViewBody::trusted_sql(sql))
                    .to_sql(d)
                    .is_ok(),
                "{d:?}"
            );
        }
        for sql in [
            "",
            "select 1;",
            "select 1; select 2",
            "select ?",
            "select $1",
            "select @name",
            "select :name",
            "select 'unclosed",
            "select /* unclosed",
            "select \0",
            "create view v as select 1",
            "select1",
            "select 1 /*",
            "select 1; -- trailing separator",
            "select ?1",
            "select @p1",
            "select @1",
        ] {
            assert_eq!(
                create_view("v", ViewBody::trusted_sql(sql))
                    .to_sql(d)
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidArgument
            );
        }
        if d != Dialect::ClickHouse {
            for query in [
                Select::new().select_all().from("t"),
                Select::new().select_expr(Expr::raw("*", vec![])).from("t"),
            ] {
                assert!(
                    create_view("v", query)
                        .columns(["a", "b"])
                        .to_sql(d)
                        .is_ok()
                );
            }
        }
    }
    for sql in ["select 1\nGO\nselect 2", "select 1\nGO", "select 1\nGO 2"] {
        assert_eq!(
            create_view("v", ViewBody::trusted_sql(sql))
                .to_sql(Dialect::Mssql)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
    }
    assert!(
        create_view("v", ViewBody::trusted_sql("select $$; ? @x$$"))
            .to_sql(Dialect::Postgres)
            .is_ok()
    );
    assert!(
        create_view("v", ViewBody::trusted_sql("select [;?] from [x]"))
            .to_sql(Dialect::Mssql)
            .is_ok()
    );
    assert!(
        create_view("v", ViewBody::trusted_sql("select 'a\\'; ?'"))
            .to_sql(Dialect::ClickHouse)
            .is_ok()
    );
}

#[derive(Default)]
struct ExecutionState {
    events: Vec<String>,
    fail_add: bool,
}
struct MssqlMock(Arc<Mutex<ExecutionState>>);

macro_rules! mock_ddl_methods {
    () => {
        fn dialect(&self) -> Option<Dialect> {
            Some(Dialect::Mssql)
        }
        fn preflight_trusted_script(&self, sql: &str) -> Result<(), DbError> {
            neotales_dbapi::trusted_sql::preflight(sql, Dialect::Mssql)
        }
        fn execute_async<'a>(&'a mut self, sql: &'a str, _: QueryOptions) -> DbFuture<'a, u64> {
            Box::pin(async move {
                let mut state = self.0.lock().unwrap();
                state.events.push(sql.to_owned());
                if state.fail_add && sql.contains(" add constraint ") {
                    return Err(DbError::new(ErrorKind::Constraint));
                }
                Ok(0)
            })
        }
        fn fetch_async<'a>(
            &'a mut self,
            _: &'a str,
            _: QueryOptions,
        ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
            Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
        }
        fn execute_trusted_script_async<'a>(
            &'a mut self,
            sql: &'a str,
            _: QueryOptions,
        ) -> DbFuture<'a, ()> {
            Box::pin(async move {
                let mut state = self.0.lock().unwrap();
                state.events.push(sql.to_owned());
                if state.fail_add && sql.contains(" add constraint ") {
                    return Err(DbError::new(ErrorKind::Constraint));
                }
                Ok(())
            })
        }
    };
}
impl Session for MssqlMock {
    mock_ddl_methods!();
    fn begin_async<'a>(&'a mut self, _: TxOptions) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        Box::pin(async move {
            self.0.lock().unwrap().events.push("begin".to_owned());
            Ok(Box::new(Self(Arc::clone(&self.0))) as Box<dyn Transaction<'a>>)
        })
    }
}
impl<'s> Transaction<'s> for MssqlMock {
    mock_ddl_methods!();
    fn commit_async(self: Box<Self>) -> DbFuture<'s, ()> {
        Box::pin(async move {
            self.0.lock().unwrap().events.push("commit".to_owned());
            Ok(())
        })
    }
    fn rollback_async(self: Box<Self>) -> DbFuture<'s, ()> {
        Box::pin(async move {
            self.0.lock().unwrap().events.push("rollback".to_owned());
            Ok(())
        })
    }
}

#[test]
fn send_mssql_atomic_replacement_and_batch_submissions() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let work = async {
        let state = Arc::new(Mutex::new(ExecutionState::default()));
        let mut session = MssqlMock(Arc::clone(&state));
        let replace = || AlterTable::replace_check("t", "c", col("x").gt(0));
        state.lock().unwrap().fail_add = true;
        assert_eq!(
            SessionQueryExt::schema(&mut session)
                .op(replace())
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Constraint
        );
        assert_eq!(
            state.lock().unwrap().events,
            [
                "begin",
                "alter table [t] drop constraint [c]",
                "alter table [t] add constraint [c] check (([x] > 0))",
                "rollback",
            ]
        );
        state.lock().unwrap().events.clear();
        let mut tx = session.begin_async(TxOptions::default()).await.unwrap();
        assert!(tx.schema().op(replace()).await.is_err());
        assert_eq!(state.lock().unwrap().events.len(), 3);
        tx.rollback_async().await.unwrap();
        assert_eq!(state.lock().unwrap().events.last().unwrap(), "rollback");
        state.lock().unwrap().events.clear();
        state.lock().unwrap().fail_add = false;
        SessionQueryExt::schema(&mut session)
            .op(replace())
            .await
            .unwrap();
        assert_eq!(state.lock().unwrap().events.last().unwrap(), "commit");
        state.lock().unwrap().events.clear();
        SchemaPlan::new()
            .with(drop_view("old"))
            .with(create_view("v", ViewBody::trusted_sql("select 1")))
            .with(drop_view("other"))
            .execute_on_session(&mut session)
            .await
            .unwrap();
        assert_eq!(
            state.lock().unwrap().events,
            [
                "drop view [old]",
                "create view [v] as select 1",
                "drop view [other]"
            ]
        );
    };
    let mut future = Box::pin(work);
    assert!(matches!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(())
    ));
}
