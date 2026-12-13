//! Static migrations never silently inspect live SQLite schemas or infer ownership.
use neotales_migration::schema::*;
use neotales_migration::{Error, Migration};

#[test]
fn check_replacements_require_live_inspection_on_sqlite_family() {
    let plan = SchemaPlan::new().with(AlterTable::replace_check("t", "c", col("x").gt(0)));
    for dialect in [
        SchemaDialect::Sqlite,
        SchemaDialect::LibSql,
        SchemaDialect::D1,
    ] {
        assert!(matches!(
            Migration::from_schema_plan(1, "replace", dialect, &plan),
            Err(Error::UnsupportedSchema)
        ));
        assert!(plan.to_script(dialect).is_err());
    }
}

#[test]
fn guarded_creates_have_no_automatic_down() {
    for plan in [
        SchemaPlan::new().with(create_view("v", ViewBody::trusted_sql("select 1")).or_replace()),
        SchemaPlan::new().with(
            CreateTable::new("t", |b| {
                b.integer("id");
            })
            .if_not_exists(),
        ),
        SchemaPlan::new().with(CreateIndex::new("t", "id").if_not_exists()),
        SchemaPlan::new().with(CreateSchema::new("app").if_not_exists()),
    ] {
        let migration =
            Migration::from_schema_plan(1, "guarded", SchemaDialect::Postgres, &plan).unwrap();
        assert!(migration.down().is_none());
    }
    let migration = Migration::from_schema_plan(
        1,
        "view",
        SchemaDialect::Postgres,
        &SchemaPlan::new().with(create_view("app.v", ViewBody::trusted_sql("select 1"))),
    )
    .unwrap();
    assert!(
        migration
            .down()
            .unwrap()
            .contains("drop view if exists \"app\".\"v\"")
    );
}

#[test]
fn typed_drops_and_mssql_view_batch_isolation_reach_migrations() {
    let plan = SchemaPlan::new()
        .with(drop_trigger("old").on("app.t").if_exists())
        .with(drop_function("app.f").signature([PgArgType::named("pg_catalog.int4")]));
    let migration =
        Migration::from_schema_plan(1, "drops", SchemaDialect::Postgres, &plan).unwrap();
    assert!(migration.down().is_none());
    let plan = SchemaPlan::new()
        .with(drop_view("old"))
        .with(create_view("v", ViewBody::trusted_sql("select 1")).or_replace())
        .with(drop_view("other"));
    let migration = Migration::from_schema_plan(1, "views", SchemaDialect::Mssql, &plan).unwrap();
    assert_eq!(
        migration.up(),
        "drop view [old]\nGO\ncreate or alter view [v] as select 1\nGO\ndrop view [other]"
    );
}

#[test]
fn d1_compiled_migration_renders_trusted_script_offline() {
    let migration = Migration::from_schema_plan(
        1,
        "d1_trusted",
        SchemaDialect::D1,
        &SchemaPlan::new().with(DialectSql::new().d1(DialectBranch::script(
            "create trigger t after insert on x begin select 1; end",
        ))),
    )
    .unwrap();
    assert_eq!(
        migration.up(),
        "create trigger t after insert on x begin select 1; end\n;"
    );
}
