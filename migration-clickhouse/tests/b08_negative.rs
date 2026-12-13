//! Offline negative acceptance checks; no experimental feature is enabled here.
use neotales_dbapi::ErrorKind;
use neotales_migration::schema::*;
use neotales_migration::{SchemaDirection, SchemaMigration, SchemaMigrationError};

#[test]
fn explicit_up_and_down_reject_unsupported_clickhouse_view_creation() {
    for bad_view in [
        SchemaOp::from(create_view("v", ViewBody::trusted_sql("select 1")).materialized()),
        SchemaOp::from(create_view("v", ViewBody::trusted_sql("select 1")).columns(["one"])),
    ] {
        for direction in [SchemaDirection::Up, SchemaDirection::Down] {
            let good = SchemaPlan::new().with(drop_view("old"));
            let bad = SchemaPlan::new().with(bad_view.clone());
            let definition = match direction {
                SchemaDirection::Up => {
                    SchemaMigration::from_plan(1, "view", bad).with_down_plan(good)
                }
                SchemaDirection::Down => {
                    SchemaMigration::from_plan(1, "view", good).with_down_plan(bad)
                }
            };
            assert!(matches!(
                definition.compile_detailed(SchemaDialect::ClickHouse, &SchemaCompileOptions::default()),
                Err(SchemaMigrationError::Compile { direction: actual, cause: ErrorKind::Unsupported, .. })
                    if actual == direction
            ));
        }
    }
}

#[test]
fn compiled_trusted_multi_unit_up_and_down_fail_provider_validation() {
    for direction in [SchemaDirection::Up, SchemaDirection::Down] {
        let good = SchemaPlan::new()
            .with(DialectSql::new().clickhouse("CREATE TABLE a (n Int64) ENGINE=Memory"));
        let multi = SchemaPlan::new().with(DialectSql::new().clickhouse(DialectBranch::script(
            "CREATE TABLE a (n Int64) ENGINE=Memory; DROP TABLE a",
        )));
        let definition = match direction {
            SchemaDirection::Up => {
                SchemaMigration::from_plan(1, "multi", multi).with_down_plan(good)
            }
            SchemaDirection::Down => {
                SchemaMigration::from_plan(1, "multi", good).with_down_plan(multi)
            }
        };
        let migration = definition.compile(SchemaDialect::ClickHouse).unwrap();
        let sql = match direction {
            SchemaDirection::Up => migration.up(),
            SchemaDirection::Down => migration.down().unwrap(),
        };
        assert!(neotales_dbapi_clickhouse::validate_no_count_statement(sql, &[]).is_err());
    }
}
