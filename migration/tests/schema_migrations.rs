//! Unit tests for `neotales_migration::schema` integration.

use neotales_dbapi::query::prelude::col;
use neotales_migration::schema::*;
use neotales_migration::{Dialect, Error, FlattenManifest, Migration};

#[tokio::test]
async fn sqlite_check_helpers_measure_utf8_bytes_and_allow_explicit_nulls() {
    use check::{Length, Storage};
    use neotales_dbapi::{Pool, QueryOptions};
    use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};
    let migration = SchemaMigration::new(1, "checks", |builder| {
        builder.create("checked", |table| {
            table.indexed_string("text", 20).nullable();
            table.binary("payload");
            table.check(
                "text_bytes",
                check::nullable_byte_len("text", Storage::Text, Length::Exact(2)),
            );
            table.check(
                "payload_bytes",
                check::byte_len("payload", Storage::Binary, Length::Exact(2)),
            );
            table.check("not_zero", col("payload").ne(check::zero_bytes(2)));
        })
    })
    .compile(Dialect::Sqlite)
    .unwrap();
    // A constraint error discards the provider session, so every case owns its fixture.
    for (sql, valid) in [
        ("INSERT INTO checked VALUES ('é', X'00ff')", true),
        ("INSERT INTO checked VALUES (NULL, X'ff00')", true),
        ("INSERT INTO checked VALUES ('€', X'00ff')", false),
        ("INSERT INTO checked VALUES ('a', X'00ff')", false),
        ("INSERT INTO checked VALUES ('ab', X'00')", false),
        ("INSERT INTO checked VALUES ('ab', X'0000')", false),
    ] {
        let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
            .await
            .unwrap();
        let mut session = pool.acquire_async().await.unwrap();
        session
            .execute_trusted_script_async(migration.up(), QueryOptions::new())
            .await
            .unwrap();
        let result = session.execute_async(sql, QueryOptions::new()).await;
        if valid {
            result.unwrap();
        } else {
            assert_eq!(
                result.unwrap_err().kind(),
                neotales_dbapi::ErrorKind::Constraint
            );
        }
    }
}

#[test]
fn compile_options_cover_all_rollback_modes_and_default_checksums() {
    use neotales_dbapi::query::Ident;
    use neotales_migration::SchemaCompileOptions;
    for dialect in [
        SchemaDialect::Sqlite,
        SchemaDialect::LibSql,
        SchemaDialect::D1,
        SchemaDialect::Postgres,
        SchemaDialect::MySql,
        SchemaDialect::MariaDb,
        SchemaDialect::Mssql,
        SchemaDialect::ClickHouse,
    ] {
        let definition = SchemaMigration::new(1, "items", |builder| {
            builder.create("items", |table| {
                table.integer("id");
            })
        });
        let defaults = SchemaCompileOptions::default();
        let original = definition.compile(dialect).unwrap();
        assert_eq!(
            original,
            definition.compile_with_options(dialect, &defaults).unwrap()
        );
        let frozen = Migration::new(
            1,
            "items",
            original.up(),
            original.down().map(str::to_owned),
        )
        .unwrap();
        assert_eq!(original.checksum(), frozen.checksum());
        let options = defaults.default_schema(dialect, Ident::new("chosen").unwrap());
        let compiled = definition.compile_with_options(dialect, &options).unwrap();
        assert!(compiled.up().contains("chosen"));
        assert!(compiled.down().unwrap().contains("chosen"));
        assert_ne!(compiled.checksum(), original.checksum());
        let explicit = definition
            .clone()
            .with_down(|builder| builder.drop("items"))
            .compile_with_options(dialect, &options)
            .unwrap();
        assert!(explicit.down().unwrap().contains("chosen"));
        let raw = "DROP TABLE frozen_items;\n-- keep these bytes\n";
        let explicit_sql = definition
            .clone()
            .with_down_sql(raw)
            .compile_with_options(dialect, &options)
            .unwrap();
        assert_eq!(explicit_sql.down(), Some(raw));
        assert!(explicit_sql.up().contains("chosen"));
        let irreversible = definition
            .clone()
            .irreversible()
            .compile_with_options(dialect, &options)
            .unwrap();
        assert!(irreversible.down().is_none());
        assert!(irreversible.up().contains("chosen"));
        let baseline = definition
            .clone()
            .into_baseline()
            .compile_with_options(dialect, &options)
            .unwrap();
        assert_eq!(
            baseline,
            Migration::new(1, "items", baseline.up(), None)
                .unwrap()
                .into_baseline()
        );
        assert!(baseline.down().is_none());
        let collection = SchemaMigrations::new().push(definition);
        assert_eq!(
            collection
                .compile_with_options(dialect, &options)
                .unwrap()
                .as_slice(),
            [compiled]
        );
    }
}

#[test]
fn options_keep_schema_error_categories_and_mssql_down_bytes_are_explicit() {
    use neotales_dbapi::query::Ident;
    let options = SchemaCompileOptions::default()
        .default_schema(SchemaDialect::Mssql, Ident::new("dbo").unwrap());
    let definition = SchemaMigration::new(1, "defaults", |builder| {
        builder.table("items", |table| {
            table.integer("counter").default(0);
            table.string("label").default("new");
        })
    });
    let compiled = definition
        .compile_with_options(SchemaDialect::Mssql, &options)
        .unwrap();
    let down = compiled.down().unwrap();
    assert_eq!(
        down.matches(neotales_dbapi::schema::DROP_DEFAULT_PREFIX)
            .count(),
        2
    );
    assert!(down.contains("N'[dbo].[items]', N'counter'"));
    let invalid = SchemaMigration::new(2, "invalid", |builder| {
        builder.create("items", |table| {
            table.integer("id");
            table.index("id").columns([]);
        })
    });
    assert_eq!(
        invalid.compile_with_options(SchemaDialect::Mssql, &options),
        Err(Error::InvalidSchema)
    );
    let unsupported = SchemaMigration::new(2, "unsupported", |builder| {
        builder.create("items", |table| {
            table.integer("id");
            table.index("id").where_expr(col("id").gt(0));
        })
    });
    assert_eq!(
        unsupported.compile_with_options(SchemaDialect::MySql, &options),
        Err(Error::UnsupportedSchema)
    );
}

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
    let mysql_ext = SchemaMigration::new(1, "vector_ext", SchemaBuilder::ensure_vector_extension)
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
