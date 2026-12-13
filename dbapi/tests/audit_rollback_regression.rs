//! Regression tests for schema audit findings.
use neotales_dbapi::Dialect;
use neotales_dbapi::query::Select;
use neotales_dbapi::schema::prelude::*;

#[test]
fn guarded_index_and_anonymous_primary_have_no_inverse() {
    let op = SchemaOp::from(AlterTable::new("items", |t| {
        t.index("id").name("idx").if_not_exists();
    }));
    assert!(op.reverse().is_none());
    let op = SchemaOp::from(AlterTable::new("items", |t| {
        t.primary("id");
    }));
    assert!(op.reverse().is_none());
}

#[test]
fn typed_view_rejects_full_query_override() {
    let query = Select::new()
        .select("id")
        .override_raw(Dialect::Postgres, "select 1", vec![]);
    assert!(
        CreateView::new("v", query)
            .to_sql(Dialect::Postgres)
            .is_err()
    );
}

#[test]
fn named_primary_identity_and_table_rename_are_exact() {
    let op = SchemaOp::from(AlterTable::new("items", |t| {
        t.primary("id").name("my_pk");
    }));
    for dialect in [Dialect::Postgres, Dialect::Mssql] {
        let up = op.to_sql(dialect).unwrap().join(" ");
        let down = op.reverse().unwrap().to_sql(dialect).unwrap().join(" ");
        assert!(up.contains("my_pk"), "{up}");
        assert!(down.contains("my_pk"), "{down}");
    }
    let sql = RenameTable::new("items", "other")
        .to_sql(Dialect::Postgres)
        .unwrap();
    assert_eq!(sql.len(), 1);
}

#[test]
fn duplicate_drop_identity_and_go_directives_are_rejected() {
    assert!(
        drop_trigger("tr")
            .on("a")
            .on("b")
            .to_sql(Dialect::Postgres)
            .is_err()
    );
    assert!(
        drop_function("f")
            .no_args()
            .no_args()
            .to_sql(Dialect::Postgres)
            .is_err()
    );
    assert!(
        drop_function("f")
            .signature([PgArgType::named("a.b.c")])
            .to_sql(Dialect::Postgres)
            .is_err()
    );
    assert!(
        drop_function("f")
            .signature([PgArgType::named("a.b").array(), PgArgType::named("a.b")])
            .to_sql(Dialect::Postgres)
            .is_ok()
    );
    assert!(neotales_dbapi::sql_server_batches::split_batches("select 1\nGO-2\n").is_err());
    assert!(neotales_dbapi::sql_server_batches::split_batches("select 1\nGO-- hi\n").is_ok());
}

#[test]
fn mssql_raw_is_not_a_trusted_batch() {
    for sql in ["select 1; select 2", "select 1\nGO\nselect 2"] {
        assert!(
            SchemaOp::RawSql(sql.into()).to_sql(Dialect::Mssql).is_err(),
            "{sql}"
        );
    }
}

#[test]
fn clickhouse_options_cannot_append_clauses_or_comments() {
    for raw in [
        "MergeTree() SETTINGS a=1",
        "MergeTree() // comment",
        "MergeTree() AS SELECT 1",
    ] {
        let table = CreateTable::new("t", |t| {
            t.integer("id");
            t.clickhouse_engine(raw);
        });
        assert!(table.to_sql(Dialect::ClickHouse).is_err(), "{raw}");
    }
    for raw in ["id ORDER BY id", "id SETTINGS a=1", "id // comment"] {
        let table = CreateTable::new("t", |t| {
            t.integer("id");
            t.clickhouse_partition_by(raw);
        });
        assert!(table.to_sql(Dialect::ClickHouse).is_err(), "{raw}");
    }
}

#[test]
fn schema_debug_does_not_expose_literals() {
    let secret = "sentinel_private_value";
    let raw = SchemaOp::RawSql(secret.into());
    let create = CreateTable::new("t", |t| {
        t.string("s").default(secret);
        t.check("c", neotales_dbapi::query::prelude::col("s").eq(secret));
    });
    for output in [
        format!("{raw:?}"),
        format!("{raw:#?}"),
        format!("{create:?}"),
        format!("{create:#?}"),
    ] {
        assert!(!output.contains(secret), "{output}");
    }
}

#[test]
fn all_schema_debug_builders_redact_normal_and_pretty() {
    fn check<T: std::fmt::Debug>(value: &T, secret: &str) {
        for text in [format!("{value:?}"), format!("{value:#?}")] {
            assert!(!text.contains(secret), "{text}");
        }
    }
    let secret = "sentinel_private_debug";
    let mut blueprint = Blueprint::for_table(secret);
    check(blueprint.string("value").default(secret), secret);
    check(
        blueprint
            .index("value")
            .name(secret)
            .where_expr(neotales_dbapi::query::prelude::col("value").eq(secret)),
        secret,
    );
    check(&blueprint, secret);
    check(
        &AlterTable::new(secret, |t| {
            t.add_check("check", neotales_dbapi::query::prelude::col("x").eq(secret));
        }),
        secret,
    );
    check(&ViewBody::trusted_sql(secret), secret);
    check(
        &CreateView::new(secret, ViewBody::trusted_sql(secret)),
        secret,
    );
    check(&DropView::new(secret), secret);
    check(&SchemaOp::RawSql(secret.into()), secret);
    check(
        &SchemaPlan::new().with(SchemaOp::RawSql(secret.into())),
        secret,
    );
    check(&SchemaBuilder::new().raw(secret), secret);
}

#[test]
fn standalone_and_plan_render_identical_sql() {
    macro_rules! compare {
        ($value:expr) => {{
            let value = $value;
            for dialect in [
                Dialect::Postgres,
                Dialect::Mssql,
                Dialect::Sqlite,
                Dialect::MySql,
                Dialect::MariaDb,
                Dialect::ClickHouse,
                Dialect::LibSql,
                Dialect::D1,
            ] {
                let standalone = value.to_sql(dialect);
                let plan = SchemaOp::from(value.clone()).to_sql(dialect);
                match (standalone, plan) {
                    (Ok(a), Ok(b)) => assert_eq!(a, b),
                    (Err(a), Err(b)) => assert_eq!(a.kind(), b.kind()),
                    _ => panic!("standalone and plan differ for {dialect:?}"),
                }
            }
        }};
    }
    compare!(CreateTable::new("t", |t| {
        t.integer("id");
        t.check("positive", neotales_dbapi::query::prelude::col("id").gt(0));
    }));
    compare!(AlterTable::add_check(
        "t",
        "positive",
        neotales_dbapi::query::prelude::col("id").gt(0)
    ));
    compare!(DropTable::new("t"));
    compare!(RenameTable::new("t", "u"));
    compare!(TruncateTable::new("t"));
    compare!(CreateIndex::new("t", "id"));
    compare!(DropIndex::new("t", "idx"));
    compare!(RenameIndex::new("t", "i", "j"));
    compare!(CreateView::new("v", ViewBody::trusted_sql("select 1")));
    compare!(DropView::new("v"));
    compare!(CreateSchema::new("s"));
    compare!(DropSchema::new("s"));
    compare!(EnsureExtension::new("ext"));
    compare!(drop_trigger("tr").on("t"));
    compare!(drop_function("f").no_args());
}

#[test]
fn standalone_deep_checks_stop_at_render_limit() {
    let mut expr = neotales_dbapi::query::prelude::col("id");
    for _ in 0..256 {
        expr = expr.eq(1);
    }
    let table = CreateTable::new("t", |t| {
        t.integer("id");
        t.check("bounded", expr);
    });
    assert!(table.to_sql(Dialect::Postgres).is_err());
}
