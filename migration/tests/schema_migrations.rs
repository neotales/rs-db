//! Unit tests for `neotales_migration::schema` integration.

use neotales_dbapi::query::prelude::col;
use neotales_dbapi::schema::EnsureExtension;
use neotales_migration::schema::*;
use neotales_migration::{Dialect, Error, FlattenManifest, Migration};

fn portable_suite() -> SchemaMigrations {
    SchemaMigrations::new()
        .migration(1, "create_accounts", |b| {
            b.create_table("accounts", |t| {
                t.id();
                t.string("email").unique();
                t.integer("balance").default(0);
                t.timestamps();
            })
        })
        .migration(2, "rename_email", |b| {
            b.alter_table("accounts", |t| {
                t.rename_column("email", "contact_email");
            })
        })
}

#[test]
fn compiles_portable_migrations_across_migration_and_dbapi_dialects() {
    let suite = portable_suite();

    for dialect in [
        Dialect::PostgreSql,
        Dialect::Sqlite,
        Dialect::MySql,
        Dialect::Mssql,
    ] {
        let compiled = suite.compile(dialect).expect("compile core dialect");
        assert_eq!(compiled.as_slice().len(), 2);

        let state = compiled
            .validate_state(Vec::new(), "fp".to_owned(), None)
            .expect("empty state");
        let up = compiled.plan_up(&state, "fp").expect("plan up");
        assert_eq!(up.len(), 2);
        assert!(up[0].sql.contains("accounts"));
    }

    for schema_dialect in [
        SchemaDialect::Postgres,
        SchemaDialect::MySql,
        SchemaDialect::MariaDb,
        SchemaDialect::Sqlite,
        SchemaDialect::LibSql,
        SchemaDialect::D1,
        SchemaDialect::Mssql,
        SchemaDialect::ClickHouse,
    ] {
        let m1 = Migration::from_schema(1, "events", schema_dialect, |b| {
            b.create_table("events", |t| {
                t.big_integer("id");
                t.string("kind");
            })
        })
        .expect("from_schema");
        assert!(m1.down().is_some());
    }

    // Static auto-reversal of adding a column compiles on Postgres, MySQL, and MSSQL,
    // while SQLite rejects static drop_column because it requires live schema inspection.
    for d in [Dialect::PostgreSql, Dialect::MySql, Dialect::Mssql] {
        let m = Migration::from_schema(3, "add_bio", d, |b| {
            b.alter_table("accounts", |t| {
                t.string("bio").nullable();
            })
        })
        .expect("add_column auto-reverses on server dialects");
        assert!(m.down().is_some());
    }
    assert_eq!(
        Migration::from_schema(3, "add_bio", Dialect::Sqlite, |b| {
            b.alter_table("accounts", |t| {
                t.string("bio").nullable();
            })
        }),
        Err(Error::UnsupportedSchema)
    );
}

#[test]
fn deterministic_checksums_plan_up_down_with_down_and_baseline() {
    let suite = SchemaMigrations::new()
        .push(
            SchemaMigration::new(2, "add_bio", |b| {
                b.alter_table("users", |t| {
                    t.string("bio").nullable();
                })
            })
            .with_down(|b| {
                b.alter_table("users", |t| {
                    t.drop_column("bio");
                })
            }),
        )
        .push(SchemaMigration::new(1, "create_users", |b| {
            b.create_table("users", |t| {
                t.id();
                t.string("name");
            })
        }));

    let a = suite.compile(Dialect::PostgreSql).expect("compile a");
    let b = suite.compile(Dialect::PostgreSql).expect("compile b");
    assert_eq!(a, b);
    // Migrations::new sorts by version
    assert_eq!(a.as_slice()[0].version(), 1);
    assert_eq!(a.as_slice()[1].version(), 2);
    assert!(
        a.as_slice()[1]
            .down()
            .unwrap()
            .contains("drop column \"bio\"")
    );

    let empty = a
        .validate_state(Vec::new(), "fp".to_owned(), None)
        .expect("empty state");
    let up = a.plan_up(&empty, "fp").expect("plan up");
    assert_eq!(up.len(), 2);

    let applied = a
        .as_slice()
        .iter()
        .map(|m| neotales_migration::Applied {
            version: m.version(),
            checksum: m.checksum().to_owned(),
        })
        .collect();
    let full = a
        .validate_state(applied, "fp".to_owned(), None)
        .expect("full state");
    let down = a.plan_down(&full, "fp", 2).expect("plan down");
    assert_eq!(down[0].version, 2);
    assert_eq!(down[1].version, 1);

    // Irreversible migration rejects rollback planning with MissingDown
    let irrev = SchemaMigrations::new()
        .push(
            SchemaMigration::new(1, "create_items", |b| {
                b.create_table("items", |t| {
                    t.id();
                })
            })
            .irreversible(),
        )
        .compile(Dialect::Sqlite)
        .expect("compile irrev");
    assert!(irrev.as_slice()[0].down().is_none());
    let irrev_applied = vec![neotales_migration::Applied {
        version: 1,
        checksum: irrev.as_slice()[0].checksum().to_owned(),
    }];
    let irrev_state = irrev
        .validate_state(irrev_applied, "fp".to_owned(), None)
        .expect("irrev state");
    assert_eq!(
        irrev.plan_down(&irrev_state, "fp", 1),
        Err(Error::MissingDown)
    );

    // Baseline compilation integrates with FlattenManifest
    let baseline = SchemaMigration::new(10, "baseline_users", |b| {
        b.create_table("users", |t| {
            t.id();
            t.string("name");
            t.string("bio").nullable();
        })
    })
    .into_baseline()
    .compile(Dialect::PostgreSql)
    .expect("compile baseline");
    let manifest = FlattenManifest::new(a.as_slice().to_vec(), baseline).expect("flatten manifest");
    assert_eq!(manifest.baseline().version(), 10);
}

#[test]
fn rejects_empty_unsupported_and_invalid_schema_definitions() {
    let empty = Migration::from_schema(1, "empty", SchemaDialect::Postgres, |b| b);
    assert_eq!(empty, Err(Error::InvalidDefinition));

    // drop_column requires SQLite live rebuild, so compiling static migration SQL fails closed
    let sqlite_drop = Migration::from_schema(1, "drop_col", Dialect::Sqlite, |b| {
        b.alter_table("users", |t| {
            t.drop_column("old_col");
        })
    });
    assert_eq!(sqlite_drop, Err(Error::UnsupportedSchema));

    // PostgreSQL-only extension fails closed on MySQL
    let mysql_ext = SchemaMigration::new(1, "vector_ext", |b| {
        b.ensure_extension(EnsureExtension::vector())
    })
    .compile(Dialect::MySql);
    assert_eq!(mysql_ext, Err(Error::UnsupportedSchema));

    // Invalid identifier rejects as InvalidSchema
    let bad_ident = Migration::from_schema_irreversible(1, "bad", Dialect::PostgreSql, |b| {
        b.create_table("", |t| {
            t.id();
        })
    });
    assert_eq!(bad_ident, Err(Error::InvalidSchema));

    // Invalid check expression/identifier on empty column name
    let bad_col = Migration::from_schema(1, "bad_col", Dialect::PostgreSql, |b| {
        b.create_table("ok_tbl", |t| {
            t.integer("").check("nonneg", col("").gt(0));
        })
    });
    assert_eq!(bad_col, Err(Error::InvalidSchema));
}
