//! Driver-aware compilation and ledger identity contracts.
use neotales_dbapi::{DbError, ErrorKind};
use neotales_migration::schema::*;
use neotales_migration::{Error, Migration};

fn definition() -> SchemaMigration {
    SchemaMigration::for_dialect(42, "driver aware", |driver, builder| {
        let sql = driver.select(
            driver
                .switch()
                .sqlite_family("CREATE TABLE selected (sqlite_id int)")
                .postgres("CREATE TABLE selected (pg_id int)")
                .mysql_family("CREATE TABLE selected (mysql_id int)")
                .mariadb("CREATE TABLE selected (maria_id int)")
                .mssql("CREATE TABLE selected (ms_id int)")
                .clickhouse("CREATE TABLE selected (ch_id Int64) ENGINE = Memory"),
        )?;
        Ok(builder.dialect_sql(DialectSql::new().default(sql)))
    })
    .with_down_for_dialect(|_, builder| {
        Ok(builder.dialect_sql(DialectSql::new().default("DROP TABLE selected")))
    })
}

#[test]
fn same_driver_both_directions_deterministic_identity() {
    fn bounds<T: Clone + Send + Sync + std::fmt::Debug>() {}
    bounds::<SchemaMigration>();
    let definition = definition();
    for (dialect, column) in [
        (SchemaDialect::Sqlite, "sqlite_id"),
        (SchemaDialect::LibSql, "sqlite_id"),
        (SchemaDialect::D1, "sqlite_id"),
        (SchemaDialect::Postgres, "pg_id"),
        (SchemaDialect::MySql, "mysql_id"),
        (SchemaDialect::MariaDb, "maria_id"),
        (SchemaDialect::Mssql, "ms_id"),
        (SchemaDialect::ClickHouse, "ch_id"),
    ] {
        let migration = definition.compile(dialect).unwrap();
        assert!(migration.up().contains(column));
        assert!(migration.down().unwrap().contains("DROP TABLE selected"));
        let exact = Migration::new(
            42,
            "driver aware",
            migration.up(),
            migration.down().map(str::to_owned),
        )
        .unwrap();
        assert_eq!(migration.checksum(), exact.checksum());
        assert_eq!(
            migration.checksum(),
            definition.clone().compile(dialect).unwrap().checksum()
        );
        assert_eq!(
            migration.checksum(),
            definition
                .compile_detailed(dialect, &SchemaCompileOptions::default())
                .unwrap()
                .checksum()
        );
    }
}

#[test]
fn predicates_and_paired_once_closures() {
    let migration = Migration::from_schema_for_dialect_with_down(
        1,
        "paired",
        SchemaDialect::MariaDb,
        |driver, b| {
            assert!(driver.is_mariadb() && driver.is_mysql_family());
            assert!(!driver.is_mysql() && !driver.is_sqlite_family());
            assert_eq!(driver.dialect(), SchemaDialect::MariaDb);
            Ok(b.create("pairs", |t| {
                t.integer("id");
            }))
        },
        |driver, b| {
            assert!(driver.is_mariadb());
            Ok(b.drop_table("pairs"))
        },
    )
    .unwrap();
    assert!(migration.down().is_some());
}

#[test]
fn driver_plans_use_identical_options_and_reject_skipped_explicit_down() {
    use neotales_dbapi::query::Ident;
    let definition = SchemaMigration::for_dialect(1, "qualified", |driver, b| {
        assert!(driver.is_postgres());
        Ok(b.create("items", |t| {
            t.integer("id");
        }))
    })
    .with_down_for_dialect(|driver, b| {
        assert!(driver.is_postgres());
        Ok(b.drop_table("items"))
    });
    let options = SchemaCompileOptions::default()
        .default_schema(SchemaDialect::Postgres, Ident::new("chosen").unwrap());
    let compiled = definition
        .compile_detailed(SchemaDialect::Postgres, &options)
        .unwrap();
    assert!(compiled.up().contains("\"chosen\".\"items\""));
    assert!(compiled.down().unwrap().contains("\"chosen\".\"items\""));
    let skipped_down = definition.with_down_for_dialect(|_, b| {
        Ok(b.dialect_sql(DialectSql::new().noop_for(SchemaDialect::Postgres)))
    });
    assert!(matches!(
        skipped_down.compile(SchemaDialect::Postgres),
        Err(Error::InvalidDefinition)
    ));
    let auto =
        Migration::from_schema_for_dialect(2, "automatic", SchemaDialect::Sqlite, |driver, b| {
            assert!(driver.is_sqlite() && driver.is_sqlite_family());
            Ok(b.create("items", |t| {
                t.integer("id");
            }))
        })
        .unwrap();
    assert!(auto.down().is_some());
}

#[test]
fn skipped_and_invalid_direction_are_not_ledger_definitions() {
    let skipped = SchemaMigration::for_dialect(7, "skip", |_, b| {
        Ok(b.dialect_sql(DialectSql::new().noop_for(SchemaDialect::Sqlite)))
    });
    assert!(matches!(
        skipped.compile(SchemaDialect::Sqlite),
        Err(Error::InvalidDefinition)
    ));
    let invalid = SchemaMigration::for_dialect(8, "invalid", |_, b| {
        Ok(b.create("valid", |t| {
            t.integer("id");
        })
        .dialect_sql(DialectSql::new().postgres("SELECT 1")))
    });
    assert!(matches!(
        invalid.compile_detailed(SchemaDialect::Sqlite, &SchemaCompileOptions::default()),
        Err(SchemaMigrationError::Compile {
            version: 8,
            op_index: 1,
            direction: SchemaDirection::Up,
            cause: ErrorKind::Unsupported,
            ..
        })
    ));
    let invalid =
        definition().with_down_for_dialect(|_, b| Ok(b.dialect_sql(DialectSql::new().sqlite(""))));
    assert!(matches!(
        invalid.compile_detailed(SchemaDialect::Sqlite, &SchemaCompileOptions::default()),
        Err(SchemaMigrationError::Compile {
            version: 42,
            op_index: 0,
            direction: SchemaDirection::Down,
            cause: ErrorKind::InvalidArgument,
            ..
        })
    ));
    let closure_error =
        definition().with_down_for_dialect(|_, _| Err(DbError::new(ErrorKind::Unsupported)));
    assert!(matches!(
        closure_error.compile_detailed(SchemaDialect::Sqlite, &SchemaCompileOptions::default()),
        Err(SchemaMigrationError::Compile {
            direction: SchemaDirection::Down,
            ..
        })
    ));
}

#[test]
fn wave5_intentionally_changes_guarded_down_and_mssql_view_batches() {
    use neotales_dbapi::query::{Select, SelectItem, TableRef, prelude::col};
    // The old checksum literals were captured at b4e45fd. Wave 5 deliberately
    // changes guarded ownership and MSSQL view batch boundaries.
    let guarded = SchemaMigration::new(11, "guarded", |b| {
        b.create_if_not_exists("items", |t| {
            t.integer("id");
        })
    })
    .compile(SchemaDialect::Sqlite)
    .unwrap();
    let expected = Migration::new(
        11,
        "guarded",
        "create table if not exists \"items\" (\"id\" integer not null);",
        None,
    )
    .unwrap();
    assert_eq!(guarded, expected);
    assert!(guarded.down().is_none());
    assert_ne!(
        guarded.checksum(),
        "73ad9dc8ff317b8203a1a610aaeacea16abb70041d328d5c901409c5940c1249"
    );

    let query = Select::new()
        .select_item(SelectItem::Expr {
            expr: col("id"),
            alias: None,
        })
        .from(TableRef::new("source").unwrap());
    let views = SchemaMigration::new(12, "neighbors", |b| {
        b.create("source", |t| {
            t.integer("id");
        })
        .create_view("head", query)
        .create("tail", |t| {
            t.integer("id");
        })
    })
    .compile(SchemaDialect::Mssql)
    .unwrap();
    let expected = Migration::new(12, "neighbors",
        "create table [source] ([id] int not null)\nGO\ncreate view [head] as SELECT [id] FROM [source]\nGO\ncreate table [tail] ([id] int not null)",
        Some("drop table if exists [tail];\ndrop view if exists [head];\ndrop table if exists [source];".to_owned())).unwrap();
    assert_eq!(views, expected);
    assert_ne!(
        views.checksum(),
        "869eca367a22590cf2b2f3c4c924d7e2856aa51f9536f2271cf9e199045da2fd"
    );
}
