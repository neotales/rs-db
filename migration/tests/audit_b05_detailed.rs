//! Regression coverage for indexed migration failures and redacted debug output.
use neotales_dbapi::{DbError, ErrorKind};
use neotales_migration::schema::*;
use neotales_migration::{Migration, SchemaMigrationError};

#[test]
fn reports_native_unit_index_and_direction() {
    for bad in ["-- comment only", "SELECT 'unterminated"] {
        for down in [false, true] {
            let up = SchemaBuilder::new().dialect_sql(DialectSql::new().sqlite("SELECT 1"));
            let bad_plan = || {
                SchemaBuilder::new()
                    .dialect_sql(DialectSql::new().sqlite("SELECT 1"))
                    .dialect_sql(DialectSql::new().sqlite(bad))
                    .build()
            };
            let migration = if down {
                SchemaMigration::from_plan(9, "indexed", up.build()).with_down_plan(bad_plan())
            } else {
                SchemaMigration::from_plan(9, "indexed", bad_plan()).irreversible()
            };
            assert!(
                matches!(migration.compile_detailed(SchemaDialect::Sqlite, &SchemaCompileOptions::default()),
                Err(SchemaMigrationError::Compile { version: 9, op_index: 1, direction, cause: ErrorKind::InvalidArgument, .. })
                if direction == if down { SchemaDirection::Down } else { SchemaDirection::Up })
            );
        }
    }
}

#[test]
fn builder_failure_is_distinct_from_operation_zero() {
    let migration = SchemaMigration::for_dialect(7, "builder", |_, _| {
        Err(DbError::new(ErrorKind::Unsupported))
    });
    assert!(matches!(
        migration.compile_detailed(SchemaDialect::Sqlite, &SchemaCompileOptions::default()),
        Err(SchemaMigrationError::Build {
            version: 7,
            direction: SchemaDirection::Up,
            cause: ErrorKind::Unsupported,
            ..
        })
    ));
}

#[test]
fn migration_debug_hides_sql() {
    let migration = Migration::new(
        1,
        "name",
        "SELECT 'sentinel_secret'",
        Some("SELECT 'sentinel_secret'".into()),
    )
    .unwrap();
    assert!(!format!("{migration:?} {migration:#?}").contains("sentinel_secret"));
}

#[test]
fn detailed_compilation_serializes_the_plan_scripts_and_same_checksum() {
    let up = SchemaBuilder::new()
        .dialect_sql(DialectSql::new().sqlite("CREATE TABLE items (id INTEGER)"))
        .dialect_sql(DialectSql::new().sqlite("CREATE INDEX idx_items ON items (id)"))
        .build();
    let down = SchemaBuilder::new()
        .dialect_sql(DialectSql::new().sqlite("DROP TABLE items"))
        .build();
    let expected_up = up.to_script(SchemaDialect::Sqlite).unwrap();
    let expected_down = down.to_script(SchemaDialect::Sqlite).unwrap();
    let definition = SchemaMigration::from_plan(11, "scripts", up).with_down_plan(down);
    let detailed = definition
        .compile_detailed(SchemaDialect::Sqlite, &SchemaCompileOptions::default())
        .unwrap();
    let expected = Migration::new(11, "scripts", expected_up, Some(expected_down)).unwrap();
    assert_eq!(detailed, expected);
    assert_eq!(detailed, definition.compile(SchemaDialect::Sqlite).unwrap());
}
