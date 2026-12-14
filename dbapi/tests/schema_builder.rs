//! Cross-dialect unit tests for [`neotales_dbapi::schema`].

use std::ops::{Add, Mul};

use neotales_dbapi::query::{Select, SelectItem, TableRef, prelude::col};
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{Dialect, ErrorKind};

const WP1_DIALECTS: [Dialect; 8] = [
    Dialect::Sqlite,
    Dialect::LibSql,
    Dialect::D1,
    Dialect::Postgres,
    Dialect::MySql,
    Dialect::MariaDb,
    Dialect::Mssql,
    Dialect::ClickHouse,
];

#[test]
fn schema_boundary_clauses_reject_malformed_sql() {
    for raw in [
        "MergeTree(); DROP TABLE t",
        "MergeTree() --",
        "MergeTree() /*x*/",
        "MergeTree() // x",
        "MergeTree() SETTINGS index_granularity=1",
        "MergeTree() ORDER BY id",
        "MergeTree() AS SELECT 1",
        "MergeTree(\0)",
        "MergeTree(",
        "ReplicatedMergeTree('unclosed)",
    ] {
        let table = CreateTable::new("t", |t| {
            t.integer("id");
            t.clickhouse_engine(raw);
        });
        assert!(table.to_sql(Dialect::ClickHouse).is_err(), "{raw:?}");
    }
    for raw in [
        "id; DROP TABLE t",
        "id --",
        "id /*x*/",
        "id // x",
        "id ORDER BY id",
        "id SETTINGS index_granularity=1",
        "id AS SELECT 1",
        "id PRIMARY KEY id",
        "id SAMPLE BY id",
        "id TTL id",
        "id\0",
        "(id",
        "'unclosed",
    ] {
        let table = CreateTable::new("t", |t| {
            t.integer("id");
            t.clickhouse_partition_by(raw);
        });
        assert!(table.to_sql(Dialect::ClickHouse).is_err(), "{raw:?}");
    }
    for engine in [
        "MergeTree()",
        "ReplacingMergeTree(updated_at)",
        "ReplicatedMergeTree('/clickhouse/tables/{shard}/t', '{replica}')",
        r"ReplicatedMergeTree('escaped\'//quoted', '/* -- */')",
    ] {
        let table = CreateTable::new("t", |t| {
            t.integer("id");
            t.clickhouse_engine(engine);
        });
        assert!(table.to_sql(Dialect::ClickHouse).is_ok(), "{engine}");
    }
    for expression in [r"concat('escaped\'//quoted', '/* -- */')", "toYYYYMM(id)"] {
        assert!(
            CreateTable::new("t", |t| {
                t.integer("id");
                t.clickhouse_partition_by(expression);
            })
            .to_sql(Dialect::ClickHouse)
            .is_ok(),
            "{expression}"
        );
    }
    for name in ["bad\0name", "bad\nname", ""] {
        let table = CreateTable::new("t", |t| {
            t.string("x").collation(name);
        });
        assert!(table.to_sql(Dialect::Postgres).is_err());
        let change = AlterTable::new("t", |t| {
            t.string("x").collation(name).change();
        });
        assert!(change.to_sql(Dialect::Postgres).is_err());
    }
    let oversized = "a".repeat(129);
    assert!(
        CreateTable::new("t", |t| {
            t.string("x").collation(&oversized);
        })
        .to_sql(Dialect::Postgres)
        .is_err()
    );
    assert!(
        CreateTable::new("t", |t| {
            t.string("x").collation("C");
        })
        .to_sql(Dialect::Postgres)
        .is_ok()
    );
    assert!(
        SchemaBuilder::new()
            .raw("SELECT\0 1")
            .build()
            .to_sql(Dialect::Postgres)
            .is_err()
    );
}

#[test]
fn temporary_creates_have_no_automatic_permanent_table_teardown() {
    use neotales_dbapi::query::Ident;
    let create = CreateTable::new("entries", |t| {
        t.integer("id");
    })
    .temporary();
    assert!(SchemaOp::from(create.clone()).reverse().is_none());
    let plan = SchemaBuilder::new().op(create).build();
    assert!(plan.to_down_plan().is_none());
    for dialect in WP1_DIALECTS {
        if dialect == Dialect::ClickHouse {
            continue;
        }
        let options =
            SchemaCompileOptions::default().default_schema(dialect, Ident::new("app").unwrap());
        let (_, down) = plan
            .to_migration_scripts_with_options(dialect, &options)
            .unwrap();
        assert!(
            down.is_none(),
            "{dialect:?}: no DROP may resolve to a permanent namesake"
        );
    }
}

#[test]
fn bare_rename_destinations_inherit_source_namespace_in_both_directions() {
    use neotales_dbapi::query::Ident;
    for dialect in [
        Dialect::Postgres,
        Dialect::Sqlite,
        Dialect::LibSql,
        Dialect::D1,
        Dialect::Mssql,
    ] {
        for (source, default) in [
            ("app.before", None),
            ("before", Some("app")),
            ("app.before", Some("other")),
        ] {
            let mut options = SchemaCompileOptions::default();
            if let Some(default) = default {
                options = options.default_schema(dialect, Ident::new(default).unwrap());
            }
            let plan = SchemaBuilder::new()
                .op(RenameTable::new(source, "after"))
                .build();
            let (up, down) = plan
                .to_migration_scripts_with_options(dialect, &options)
                .unwrap();
            let down = down.unwrap();
            let (before, after) = match dialect {
                Dialect::Mssql => ("[app].[before]", "[app].[after]"),
                _ => ("\"app\".\"before\"", "\"app\".\"after\""),
            };
            assert!(up.contains(before), "{dialect:?}: {up}");
            assert!(down.contains(after), "{dialect:?}: {down}");
            assert!(!down.contains("other"), "{dialect:?}: {down}");
            let conflict = SchemaBuilder::new()
                .op(RenameTable::new(source, "conflict.after"))
                .build();
            assert_eq!(
                conflict
                    .to_sql_with_options(dialect, &options)
                    .unwrap_err()
                    .kind(),
                ErrorKind::Unsupported
            );
        }
        let sql = RenameTable::new("app.before", "after")
            .to_sql(dialect)
            .unwrap();
        assert!(!sql.is_empty());
        assert!(
            RenameTable::new("app.before", "app.after")
                .to_sql(dialect)
                .is_ok()
        );
    }
}

#[test]
fn full_destination_rename_dialects_keep_cross_namespace_round_trips() {
    use neotales_dbapi::query::Ident;
    for dialect in [Dialect::MySql, Dialect::MariaDb, Dialect::ClickHouse] {
        let options = SchemaCompileOptions::default()
            .default_schema(dialect, Ident::new("fallback").unwrap());
        for (source, destination, up, down) in [
            (
                "app.before",
                "after",
                "rename table `app`.`before` to `fallback`.`after`",
                "rename table `fallback`.`after` to `app`.`before`",
            ),
            (
                "before",
                "app.after",
                "rename table `fallback`.`before` to `app`.`after`",
                "rename table `app`.`after` to `fallback`.`before`",
            ),
        ] {
            let plan = SchemaBuilder::new()
                .op(RenameTable::new(source, destination))
                .build();
            let (actual_up, actual_down) = plan
                .to_migration_scripts_with_options(dialect, &options)
                .unwrap();
            assert!(actual_up.contains(up), "{actual_up}");
            assert!(actual_down.unwrap().contains(down));
        }
    }
}

#[test]
fn wp1_default_qualifiers_cover_views_alters_drops_and_index_owners() {
    use neotales_dbapi::query::Ident;
    for dialect in [
        Dialect::Postgres,
        Dialect::Mssql,
        Dialect::MySql,
        Dialect::MariaDb,
    ] {
        let options =
            SchemaCompileOptions::default().default_schema(dialect, Ident::new("chosen").unwrap());
        let query = Select::new()
            .from(TableRef::new("source").unwrap())
            .select_item(SelectItem::Expr {
                expr: col("id"),
                alias: None,
            });
        let plan = SchemaBuilder::new()
            .create_if_not_exists("items", |table| {
                table.integer("id");
            })
            .table("items", |table| {
                table.integer("extra");
            })
            .truncate("items")
            .op(CreateIndex::new("items", "id").name("ix"))
            .op(DropIndex::new("items", "ix"))
            .create_view("view", query)
            .drop_view("view")
            .drop("items")
            .build();
        let sql = plan.to_sql_with_options(dialect, &options).unwrap();
        for statement in &sql {
            assert!(statement.contains("chosen"), "{dialect:?}: {statement}");
        }
        let view = sql
            .iter()
            .find(|statement| statement.starts_with("create view"))
            .unwrap();
        assert!(!view.contains("chosen\".\"source"));
        assert!(!view.contains("chosen].[source"));
        assert!(!view.contains("chosen`.`source"));
        if dialect == Dialect::Postgres {
            assert!(sql.iter().any(
                |statement| statement == "create index \"ix\" on \"chosen\".\"items\" (\"id\")"
            ));
            assert!(
                sql.iter()
                    .any(|statement| statement == "drop index \"chosen\".\"ix\"")
            );
        }
        if dialect == Dialect::Mssql {
            assert!(sql[0].contains("object_id('[chosen].[items]'"));
        }
        let rename = SchemaBuilder::new()
            .rename("old", "new")
            .rename_index("new", "ix", "new_ix")
            .build()
            .to_script_with_options(dialect, &options)
            .unwrap();
        assert!(rename.contains("chosen"));
        assert!(!rename.contains("chosen_new_ix"));
    }
    for dialect in [Dialect::Sqlite, Dialect::LibSql, Dialect::D1] {
        let options = SchemaCompileOptions::default()
            .default_schema(dialect, Ident::new("attached").unwrap());
        let plan = SchemaBuilder::new()
            .op(CreateIndex::new("items", "id").name("ix"))
            .op(DropIndex::new("items", "ix"))
            .build();
        assert_eq!(
            plan.to_sql_with_options(dialect, &options).unwrap(),
            [
                "create index \"attached\".\"ix\" on \"items\" (\"id\")",
                "drop index \"attached\".\"ix\"",
            ]
        );
    }
}

#[test]
fn wp1_prefix_validation_and_fallback() {
    for dialect in WP1_DIALECTS {
        let index = CreateIndex::new("files", "path")
            .unique()
            .columns([
                IndexColumn::new("tenant"),
                IndexColumn::new("path").prefix(255),
            ])
            .column_desc("path")
            .where_expr(col("live").eq(true));
        assert_eq!(
            index.to_sql(dialect).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        let index = index.partial_index_fallback(PartialIndexFallback::DropPredicateNonUnique);
        if matches!(dialect, Dialect::MySql | Dialect::MariaDb) {
            assert_eq!(
                index.to_sql(dialect).unwrap(),
                [
                    "alter table `files` add index `files_tenant_path_unique`(`tenant`, `path`(255) desc)"
                ]
            );
            let inverse = SchemaOp::from(index)
                .reverse()
                .unwrap()
                .to_sql(dialect)
                .unwrap();
            assert!(!inverse[0].contains("constraint"));
            assert!(inverse[0].contains("files_tenant_path_unique"));
        } else {
            assert_eq!(
                index.to_sql(dialect).unwrap_err().kind(),
                ErrorKind::Unsupported
            );
        }
        for columns in [
            vec![],
            vec![IndexColumn::new("")],
            vec![IndexColumn::new("path").prefix(0)],
        ] {
            let index = CreateIndex::new("files", "path").columns(columns.clone());
            assert_eq!(
                index.to_sql(dialect).unwrap_err().kind(),
                ErrorKind::InvalidArgument
            );
            let create = CreateTable::new("files", |t| {
                t.string("path");
                t.primary("path").columns(columns.clone());
            });
            assert_eq!(
                create.to_sql(dialect).unwrap_err().kind(),
                ErrorKind::InvalidArgument
            );
            let alter = AlterTable::new("files", |t| {
                t.primary("path").columns(columns);
            });
            assert_eq!(
                alter.to_sql(dialect).unwrap_err().kind(),
                ErrorKind::InvalidArgument
            );
        }
    }
    for dialect in [Dialect::MySql, Dialect::MariaDb] {
        let no_predicate = CreateIndex::new("files", "path")
            .unique()
            .partial_index_fallback(PartialIndexFallback::DropPredicateNonUnique);
        assert!(no_predicate.to_sql(dialect).unwrap()[0].contains("add unique"));
        let partial_primary = CreateTable::new("files", |t| {
            t.string("path");
            t.primary("path")
                .where_expr(col("path").is_not_null())
                .partial_index_fallback(PartialIndexFallback::DropPredicateNonUnique);
        });
        assert_eq!(
            partial_primary.to_sql(dialect).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    }
}

#[test]
fn wp1_physical_index_inverses() {
    for index in [
        CreateIndex::new("files", "path")
            .unique()
            .where_expr(col("live").eq(true)),
        CreateIndex::new("files", "path").unique().include(["live"]),
    ] {
        let inverse = SchemaOp::from(index)
            .reverse()
            .unwrap()
            .to_sql(Dialect::Postgres)
            .unwrap();
        assert!(inverse[0].starts_with("drop index"));
    }
    assert!(
        SchemaOp::from(CreateIndex::new("files", "path").unique().if_not_exists())
            .reverse()
            .is_none()
    );
    let true_constraint = SchemaOp::from(CreateIndex::new("files", "path").unique())
        .reverse()
        .unwrap();
    assert!(true_constraint.to_sql(Dialect::Postgres).unwrap()[0].contains("drop constraint"));
    let alter = SchemaBuilder::new()
        .table("files", |t| {
            t.unique("path").include(["live"]);
        })
        .build();
    assert!(
        alter
            .to_migration_scripts(Dialect::Postgres)
            .unwrap()
            .1
            .unwrap()
            .contains("drop index")
    );
    let auto = SchemaOp::from(CreateIndex::new("files", "path"))
        .reverse()
        .unwrap();
    assert_eq!(
        auto.to_sql(Dialect::MySql).unwrap(),
        ["alter table `files` drop index `files_path_index`"]
    );
    assert_eq!(
        DropIndex::new("files", "ix")
            .if_exists()
            .to_sql(Dialect::MySql)
            .unwrap_err()
            .kind(),
        ErrorKind::Unsupported
    );
}

#[test]
fn wp1_prefixes_reject_non_secondary_kinds_before_extraction() {
    for dialect in WP1_DIALECTS {
        let primary = CreateTable::new("items", |table| {
            table.string("path");
            table
                .primary("path")
                .columns([IndexColumn::new("path").prefix(4)]);
        });
        assert_eq!(
            primary.to_sql(dialect).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        let full_text = CreateIndex::new("items", "path")
            .full_text()
            .columns([IndexColumn::new("path").prefix(4)]);
        assert_eq!(
            full_text.to_sql(dialect).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    }
    for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mssql] {
        let index = CreateIndex::new("items", "path")
            .unique()
            .where_expr(col("live").eq(true))
            .partial_index_fallback(PartialIndexFallback::DropPredicateNonUnique);
        let sql = index.to_sql(dialect).unwrap().join("\n");
        assert!(sql.contains("unique index"));
        assert!(sql.contains("where"));
    }
}

#[test]
fn wp1_check_helpers_cover_dialects_bounds_and_escaping() {
    use check::{Length, Storage};
    for dialect in WP1_DIALECTS {
        let create = CreateTable::new("checks", |t| {
            t.binary("payload");
            t.string("text");
            t.check(
                "binary_len",
                check::byte_len("payload", Storage::Binary, Length::Exact(16)),
            );
            t.check(
                "text_len",
                check::nullable_byte_len(
                    "text",
                    Storage::Text,
                    Length::Between { min: 2, max: 30 },
                ),
            );
            t.check(
                "max_len",
                check::byte_len("text", Storage::Text, Length::AtMost(30)),
            );
            t.check("hex_value", col("payload").ne(check::hex(&[0, 255])));
            t.check("zero_value", col("payload").ne(check::zero_bytes(2)));
        });
        if dialect == Dialect::ClickHouse {
            assert_eq!(
                create.to_sql(dialect).unwrap_err().kind(),
                ErrorKind::Unsupported
            );
            continue;
        }
        let sql = create.to_sql(dialect).unwrap().join("\n");
        assert!(
            sql.to_ascii_lowercase().contains("between 2 and 30"),
            "{sql}"
        );
        assert!(sql.to_ascii_lowercase().contains("is null"));
        assert!(sql.contains("<= 30"));
        let (length, hex, zeros) = match dialect {
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
                ("length(CAST(\"text\" AS BLOB))", "X'00ff'", "X'0000'")
            }
            Dialect::Postgres => (
                "octet_length(\"text\")",
                "decode('00ff','hex')",
                "decode('0000','hex')",
            ),
            Dialect::MySql | Dialect::MariaDb => ("octet_length(`text`)", "X'00ff'", "X'0000'"),
            Dialect::Mssql => ("(DATALENGTH([text]) / 2)", "0x00ff", "0x0000"),
            _ => panic!("unexpected test dialect"),
        };
        assert!(sql.contains(length), "{dialect:?}");
        assert!(sql.contains(hex), "{dialect:?}");
        assert!(sql.contains(zeros), "{dialect:?}");
        for expression in [
            check::hex(&[]),
            check::hex(&vec![0; 65_536]),
            check::zero_bytes(0),
            check::zero_bytes(65_536),
            check::byte_len("", Storage::Binary, Length::Exact(2)),
            check::byte_len("text", Storage::Text, Length::Between { min: 2, max: 1 }),
        ] {
            let invalid = CreateTable::new("invalid", |t| {
                t.string("text");
                t.check("invalid", expression);
            });
            assert_eq!(
                invalid.to_sql(dialect).unwrap_err().kind(),
                ErrorKind::InvalidArgument
            );
        }
        let boundary = CreateTable::new("boundary", |t| {
            t.binary("data");
            t.check("large", col("data").ne(check::zero_bytes(65_535)));
        });
        assert!(boundary.to_sql(dialect).is_ok());
    }
    for dialect in WP1_DIALECTS {
        assert!(check::pattern(dialect, "text", "\0", "").is_err());
        let pattern = check::pattern(dialect, "text", "[a-z]*'x", "^[a-z]+'x$");
        match dialect {
            Dialect::ClickHouse => assert_eq!(pattern.unwrap_err().kind(), ErrorKind::Unsupported),
            Dialect::MySql | Dialect::MariaDb | Dialect::Mssql => {
                assert!(pattern.unwrap().is_none());
            }
            _ => {
                let create = CreateTable::new("patterns", |t| {
                    t.string("text");
                    t.check("pattern", pattern.unwrap().unwrap());
                });
                let sql = create.to_sql(dialect).unwrap().join("\n");
                assert!(sql.contains("''x"));
                assert!(sql.contains(if dialect == Dialect::Postgres {
                    " ~ "
                } else {
                    " GLOB "
                }));
            }
        }
    }
}

#[test]
fn wp1_indexed_string_cap_survives_length_changes() {
    let create = CreateTable::new("strings", |t| {
        t.indexed_string("key", 900).length(700);
        t.indexed_string("short", 12);
        t.string("ordinary").length(700);
    });
    let sql = create.to_sql(Dialect::Mssql).unwrap().join("\n");
    assert!(sql.contains("[key] nvarchar(450)"));
    assert!(sql.contains("[short] nvarchar(12)"));
    assert!(sql.contains("[ordinary] nvarchar(700)"));
    assert!(create.to_sql(Dialect::Postgres).unwrap()[0].contains("\"key\" varchar(700)"));
    for dialect in WP1_DIALECTS {
        let invalid = CreateTable::new("strings", |t| {
            t.indexed_string("key", 1).length(0);
        });
        assert_eq!(
            invalid.to_sql(dialect).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
    }
}

#[test]
fn wp1_schema_defaults_resolve_each_object_and_reverse() {
    use neotales_dbapi::query::Ident;
    let plan = SchemaBuilder::new()
        .create("items", |t| {
            t.big_integer("id");
            t.foreign_id("owner_id")
                .constrained_on("owners")
                .restrict_on_delete()
                .restrict_on_update();
            t.index("owner_id");
        })
        .build();
    for dialect in WP1_DIALECTS {
        let options = SchemaCompileOptions::default()
            .default_schema(dialect, Ident::new("ignored").unwrap())
            .default_schema(dialect, Ident::new("chosen").unwrap());
        if dialect == Dialect::ClickHouse {
            assert!(plan.to_sql_with_options(dialect, &options).is_err());
            continue;
        }
        let sql = plan.to_script_with_options(dialect, &options).unwrap();
        assert!(!sql.contains("ignored"));
        assert!(sql.contains("chosen"));
        assert!(sql.contains("items_owner_id_index"));
        let (_, down) = plan
            .to_migration_scripts_with_options(dialect, &options)
            .unwrap();
        assert!(down.unwrap().contains("chosen"));
        if matches!(dialect, Dialect::Sqlite | Dialect::LibSql | Dialect::D1) {
            assert!(sql.contains("references \"owners\""));
            assert!(sql.contains("index \"chosen\".\"items_owner_id_index\" on \"items\""));
        }
    }
    let options = SchemaCompileOptions::default()
        .default_schema(Dialect::Mssql, Ident::new("dbo").unwrap())
        .mssql_restrict_as_no_action();
    let sql = plan
        .to_script_with_options(Dialect::Mssql, &options)
        .unwrap();
    assert!(sql.contains("references [dbo].[owners]"));
    assert!(sql.contains("on delete no action on update no action"));
    assert!(
        plan.to_script(Dialect::Mssql)
            .unwrap()
            .contains("on delete restrict")
    );
    let explicit = SchemaBuilder::new()
        .create("other.items", |t| {
            t.foreign_id("owner_id").constrained_on("different.owners");
        })
        .build()
        .to_script_with_options(Dialect::Mssql, &options)
        .unwrap();
    assert!(explicit.contains("create table [other].[items]"));
    assert!(explicit.contains("references [different].[owners]"));
    assert!(!explicit.contains("[dbo]"));
    let sqlite_options = SchemaCompileOptions::default()
        .default_schema(Dialect::Sqlite, Ident::new("attached").unwrap());
    let cross_fk = SchemaBuilder::new()
        .create("items", |t| {
            t.foreign_id("owner_id").constrained_on("other.owners");
        })
        .build();
    assert_eq!(
        cross_fk
            .to_sql_with_options(Dialect::Sqlite, &sqlite_options)
            .unwrap_err()
            .kind(),
        ErrorKind::Unsupported
    );
    let cross_rename = SchemaBuilder::new().rename("a.items", "b.items").build();
    assert_eq!(
        cross_rename.to_sql(Dialect::ClickHouse).unwrap(),
        ["rename table `a`.`items` to `b`.`items`"]
    );
    for dialect in [
        Dialect::Sqlite,
        Dialect::LibSql,
        Dialect::D1,
        Dialect::Postgres,
        Dialect::Mssql,
    ] {
        assert_eq!(
            cross_rename.to_sql(dialect).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    }
    let untouched = SchemaBuilder::new()
        .dialect_sql(neotales_dbapi::schema::DialectSql::new().mssql("CREATE TABLE raw (id int)"))
        .op(CreateTable::new("scratch", |t| {
            t.integer("id");
            t.index("id");
        })
        .temporary())
        .build()
        .to_script_with_options(Dialect::Mssql, &options)
        .unwrap();
    assert!(!untouched.contains("[dbo]"));
}

#[test]
fn wp1_mssql_guard_and_default_teardown_are_qualified_and_fixed() {
    use neotales_dbapi::query::Ident;
    let options =
        SchemaCompileOptions::default().default_schema(Dialect::Mssql, Ident::new("dbo").unwrap());
    let create = SchemaBuilder::new()
        .op(CreateIndex::new("t", "c")
            .name("ix")
            .unique()
            .include(["extra"])
            .where_expr(col("live").eq(true))
            .if_not_exists())
        .build();
    let sql = create
        .to_script_with_options(Dialect::Mssql, &options)
        .unwrap();
    assert!(sql.starts_with("IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'[dbo].[t]', N'U') AND name = N'ix') create unique index [ix] on [dbo].[t]"));
    assert!(sql.contains("include ([extra]) where"));
    let alter = SchemaBuilder::new()
        .table("t", |t| {
            t.integer("first").default(1);
            t.string("second").default("x");
        })
        .build();
    let (_, down) = alter
        .to_migration_scripts_with_options(Dialect::Mssql, &options)
        .unwrap();
    let explicit = SchemaBuilder::new()
        .table("t", |t| {
            t.drop_column(["first", "second"]);
        })
        .build()
        .to_script_with_options(Dialect::Mssql, &options)
        .unwrap();
    assert_eq!(down.unwrap(), explicit);
    assert_eq!(
        explicit
            .matches(neotales_dbapi::schema::DROP_DEFAULT_PREFIX)
            .count(),
        2
    );
    assert!(
        explicit.contains("N'[dbo].[t]', N'first'\nGO\nalter table [dbo].[t] drop column [first]")
    );
}

#[test]
fn create_table_renders_across_all_eight_dialects() {
    let create = CreateTable::new("analytics.posts", |t| {
        t.id();
        t.foreign_id("author_id")
            .constrained_on("users")
            .cascade_on_delete();
        t.uuid("external_id").unique();
        t.string("title").length(120);
        t.text("body").nullable();
        t.integer("votes")
            .default(0)
            .check("votes_nonneg", col("votes").ge(0));
        t.decimal("rating", 4, 2).nullable();
        t.boolean("published").default(false);
        t.jsonb("meta").nullable();
        t.timestamps_tz();
        t.soft_deletes_tz();
        t.index(["author_id", "published"]);
    })
    .if_not_exists();

    let pg = create.to_sql(Dialect::Postgres).expect("postgres sql");
    assert_eq!(pg.len(), 3);
    assert!(pg[0].contains("create table if not exists \"analytics\".\"posts\""));
    assert!(pg[0].contains("\"id\" bigserial not null primary key"));
    assert!(pg[0].contains("\"author_id\" bigint not null"));
    assert!(
        pg[0].contains(
            "foreign key (\"author_id\") references \"users\" (\"id\") on delete cascade"
        )
    );
    assert!(pg[0].contains("\"meta\" jsonb"));
    assert!(pg[0].contains("constraint \"votes_nonneg\" check ((\"votes\" >= 0))"));
    assert!(pg[1].contains("add constraint \"analytics_posts_external_id_unique\" unique"));
    assert!(pg[2].contains(
        "create index \"analytics_posts_author_id_published_index\" on \"analytics\".\"posts\""
    ));

    let mysql = create.to_sql(Dialect::MySql).expect("mysql sql");
    assert_eq!(mysql.len(), 3);
    assert!(mysql[0].contains("create table if not exists `analytics`.`posts`"));
    assert!(mysql[0].contains("`id` bigint unsigned not null auto_increment primary key"));
    assert!(mysql[0].contains("`external_id` char(36) not null"));
    assert!(mysql[0].contains("`meta` json"));

    let mariadb = create.to_sql(Dialect::MariaDb).expect("mariadb sql");
    assert!(mariadb[0].contains("`external_id` uuid not null"));

    for sqlite_dialect in [Dialect::Sqlite, Dialect::LibSql, Dialect::D1] {
        let sql = create.to_sql(sqlite_dialect).expect("sqlite family sql");
        assert_eq!(sql.len(), 3);
        assert!(sql[0].contains("create table if not exists \"analytics\".\"posts\""));
        assert!(sql[0].contains("\"id\" integer primary key autoincrement"));
        assert!(sql[0].contains("\"meta\" text"));
    }

    let sqlserver = create.to_sql(Dialect::Mssql).expect("mssql sql");
    assert!(sqlserver[0].contains(
        "if object_id('[analytics].[posts]', N'U') is null create table [analytics].[posts]"
    ));
    assert!(sqlserver[0].contains("[id] bigint identity(1, 1) primary key not null"));
    assert!(sqlserver[0].contains("[external_id] uniqueidentifier not null"));
    assert!(sqlserver[0].contains("[published] bit not null default 0"));

    // ClickHouse requires non-FK / non-secondary-index table definition
    let ch_create = CreateTable::new("analytics.events", |t| {
        t.big_integer("id");
        t.uuid("trace_id");
        t.string("kind").length(64).comment("event kind");
        t.json("payload").nullable();
        t.decimal("amount", 10, 2);
        t.date_time_tz("occurred_at").precision(3);
        t.clickhouse_engine("ReplacingMergeTree()");
        t.clickhouse_order_by(["kind", "id"]);
        t.clickhouse_partition_by("toYYYYMM(occurred_at)");
    });
    let ch = ch_create
        .to_sql(Dialect::ClickHouse)
        .expect("clickhouse sql");
    assert_eq!(ch.len(), 1);
    assert!(ch[0].contains("create table `analytics`.`events`"));
    assert!(ch[0].contains("`kind` String comment 'event kind'"));
    assert!(ch[0].contains("`payload` Nullable(String)"));
    assert!(ch[0].contains("`occurred_at` DateTime64(3, 'UTC')"));
    assert!(ch[0].contains("engine = ReplacingMergeTree()"));
    assert!(ch[0].contains("order by (`kind`, `id`)"));
    assert!(ch[0].contains("partition by toYYYYMM(occurred_at)"));
}

#[test]
fn mysql_table_column_options_and_dialect_overrides() {
    let create = CreateTable::new("items", |t| {
        t.id().starting_value(100);
        t.string("sku").charset("utf8mb4").collation("utf8mb4_bin");
        t.string("secret").nullable().invisible().after("sku");
        t.decimal("price", 10, 2);
        t.decimal("tax", 10, 2).stored_as(col("price").mul(0.1));
        t.decimal("total", 10, 2)
            .virtual_as(col("price").add(col("tax")));
        t.enumeration("status", ["draft", "live"]).default("draft");
        t.custom_type("payload", "blob")
            .dialect_type(Dialect::Postgres, "jsonb")
            .dialect_type(Dialect::MySql, "longblob");
        t.engine("InnoDB");
        t.charset("utf8mb4");
        t.collation("utf8mb4_unicode_ci");
        t.comment("catalog items");
    });

    let mysql = create.to_sql(Dialect::MySql).expect("mysql");
    assert!(mysql[0].contains("`secret` varchar(255) null invisible after `sku`"));
    assert!(mysql[0].contains("`tax` decimal(10, 2) generated always as ((`price` * 0.1)) stored"));
    assert!(
        mysql[0].contains("`total` decimal(10, 2) generated always as ((`price` + `tax`)) virtual")
    );
    assert!(mysql[0].contains("`payload` longblob"));
    assert!(mysql[0].contains("default character set utf8mb4 collate utf8mb4_unicode_ci engine = InnoDB comment = 'catalog items'"));
    assert!(
        mysql
            .iter()
            .any(|s| s == "alter table `items` auto_increment = 100")
    );

    let pg = create.to_sql(Dialect::Postgres).expect("postgres");
    assert!(pg[0].contains("\"payload\" jsonb"));
    assert!(
        pg.iter()
            .any(|s| s == "comment on table \"items\" is 'catalog items'")
    );
    assert!(
        pg.iter()
            .any(|s| s == "alter sequence \"items_id_seq\" restart with 100")
    );
}

#[test]
fn alter_table_change_rename_drop_and_indexes() {
    let alter = AlterTable::new("users", |t| {
        t.string("bio").length(500).nullable().change();
        t.rename_column("nick", "handle");
        t.drop_column(["legacy_a", "legacy_b"]).if_exists();
        t.unique(["email"])
            .name("users_email_uniq")
            .where_expr(col("deleted_at").is_null());
        t.index(["handle", "created_at"]).include(["email"]);
        t.rename_index("users_old_idx", "users_new_idx");
        t.drop_check("old_check");
    });

    let pg = alter.to_sql(Dialect::Postgres).expect("postgres alter");
    assert!(pg.iter().any(
        |s| s.contains("alter column \"bio\" type varchar(500)") && s.contains("drop not null")
    ));
    assert!(
        pg.iter()
            .any(|s| s == "alter table \"users\" rename column \"nick\" to \"handle\"")
    );
    assert!(pg.iter().any(|s| s == "alter table \"users\" drop column if exists \"legacy_a\", drop column if exists \"legacy_b\""));
    assert!(
        pg.iter()
            .any(|s| s.contains("where (\"deleted_at\" IS NULL)"))
    );
    assert!(pg.iter().any(|s| s.contains("include (\"email\")")));
    assert!(
        pg.iter()
            .any(|s| s == "alter index \"users_old_idx\" rename to \"users_new_idx\"")
    );
    assert!(
        pg.iter()
            .any(|s| s == "alter table \"users\" drop constraint \"old_check\"")
    );

    let mssql = alter.to_sql(Dialect::Mssql).expect("mssql alter");
    assert!(
        mssql
            .iter()
            .any(|s| s == "alter table [users] alter column [bio] nvarchar(500) null")
    );
    assert!(
        mssql
            .iter()
            .any(|s| s == "exec sp_rename '[users].[nick]', 'handle', N'COLUMN'")
    );
    assert!(
        mssql
            .iter()
            .any(|s| s == "exec sp_rename '[users].[users_old_idx]', 'users_new_idx', N'INDEX'")
    );

    // SQLite alter that only adds a column compiles statically without rebuild
    let sqlite_add = AlterTable::new("users", |t| {
        t.string("nickname").nullable();
    });
    assert_eq!(
        sqlite_add.to_sql(Dialect::Sqlite).expect("sqlite add col"),
        vec!["alter table \"users\" add column \"nickname\" varchar null"]
    );

    // SQLite column drop requires live introspection, so static .to_sql rejects as Unsupported
    let err = AlterTable::new("users", |t| {
        t.drop_column("legacy");
    })
    .to_sql(Dialect::Sqlite)
    .expect_err("sqlite drop_column requires live runner");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
}

#[test]
fn views_schemas_truncate_extensions_and_vector_indexes() {
    let query = Select::new()
        .select_item(SelectItem::Expr {
            expr: col("id"),
            alias: None,
        })
        .select_item(SelectItem::Expr {
            expr: col("email"),
            alias: None,
        })
        .from(TableRef::new("users").expect("users"))
        .where_expr(col("active").eq(true));

    let view = CreateView::new("active_users", query.clone()).or_replace();
    assert!(
        view.to_sql(Dialect::Postgres).expect("pg view")[0]
            .starts_with("create or replace view \"active_users\" as SELECT")
    );
    assert_eq!(
        view.to_sql(Dialect::Sqlite)
            .expect_err("sqlite or_replace view unsupported")
            .kind(),
        ErrorKind::Unsupported
    );
    let sqlite_view = CreateView::new("active_users", query).if_not_exists();
    assert!(
        sqlite_view.to_sql(Dialect::Sqlite).expect("sqlite view")[0]
            .starts_with("create view if not exists \"active_users\" as SELECT")
    );

    let trunc = TruncateTable::new("events").restart_identity().cascade();
    assert_eq!(
        trunc.to_sql(Dialect::Postgres).expect("pg trunc"),
        vec!["truncate table \"events\" restart identity cascade"]
    );
    assert_eq!(
        TruncateTable::new("events")
            .to_sql(Dialect::Sqlite)
            .expect("sqlite trunc"),
        vec!["delete from \"events\""]
    );

    assert_eq!(
        EnsureExtension::vector()
            .to_sql(Dialect::Postgres)
            .expect("pgvector"),
        vec!["create extension if not exists \"vector\""]
    );
    assert_eq!(
        EnsureExtension::vector()
            .to_sql(Dialect::MySql)
            .expect_err("mysql extension unsupported")
            .kind(),
        ErrorKind::Unsupported
    );

    let vec_table = CreateTable::new("docs", |t| {
        t.id();
        t.vector("embedding", 1536);
        t.vector_index("embedding");
    });
    let pg_vec = vec_table.to_sql(Dialect::Postgres).expect("pg vector");
    assert!(pg_vec[0].contains("\"embedding\" vector(1536)"));
    assert!(pg_vec[1].contains("using hnsw (\"embedding\" vector_cosine_ops)"));
}

#[test]
fn schema_builder_plan_and_automatic_down_scripts() {
    let ext_plan = SchemaBuilder::new().ensure_extension("pgcrypto").build();
    assert!(ext_plan.to_down_plan().is_none());
    assert!(
        ext_plan
            .to_script(Dialect::Postgres)
            .expect("pg ext script")
            .contains("create extension if not exists \"pgcrypto\";")
    );

    let plan = SchemaBuilder::new()
        .create_schema("app")
        .create("app.users", |t| {
            t.id();
            t.string("email").unique();
            t.timestamps();
        })
        .table("app.users", |t| {
            t.string("display_name").nullable();
            t.rename_column("display_name", "name");
        })
        .create_index("app.users", ["created_at"])
        .rename_index(
            "app.users",
            "app_users_created_at_index",
            "idx_users_created",
        )
        .create_view(
            "app.user_emails",
            Select::new()
                .select_item(SelectItem::Expr {
                    expr: col("email"),
                    alias: None,
                })
                .from(TableRef::with_schema("app", "users").expect("app.users")),
        )
        .rename("app.users", "app.accounts")
        .build();

    let (up, down) = plan
        .to_migration_scripts(Dialect::Postgres)
        .expect("up and down scripts");
    let down = down.expect("reversible down script");

    assert!(up.contains("create schema \"app\";"));
    assert!(up.contains("create table \"app\".\"users\""));

    // Down script must reverse order: rename_table back, drop view, rename index back,
    // drop index, reverse alter (rename column back + drop added column), drop table, drop schema.
    let idx_rename_table = down
        .find("alter table \"app\".\"accounts\" rename to \"users\";")
        .expect("undo rename table");
    let idx_drop_view = down
        .find("drop view if exists \"app\".\"user_emails\";")
        .expect("undo create view");
    let idx_rename_idx = down
        .find("alter index \"app\".\"idx_users_created\" rename to \"app_users_created_at_index\";")
        .expect("undo rename index");
    let idx_drop_idx = down
        .find("drop index if exists \"app\".\"app_users_created_at_index\";")
        .expect("undo create index");
    let idx_rev_alter = down
        .find("rename column \"name\" to \"display_name\"")
        .expect("undo rename column");
    let idx_drop_added = down
        .find("drop column \"display_name\"")
        .expect("undo add column");
    let idx_drop_table = down
        .find("drop table if exists \"app\".\"users\";")
        .expect("undo create table");
    let idx_drop_schema = down
        .find("drop schema if exists \"app\";")
        .expect("undo create schema");

    assert!(idx_rename_table < idx_drop_view);
    assert!(idx_drop_view < idx_rename_idx);
    assert!(idx_rename_idx < idx_drop_idx);
    assert!(idx_drop_idx < idx_rev_alter);
    assert!(idx_rev_alter < idx_drop_added);
    assert!(idx_drop_added < idx_drop_table);
    assert!(idx_drop_table < idx_drop_schema);

    // Destructive ops are omitted cleanly rather than fabricated in down plans.
    let destructive = SchemaBuilder::new()
        .drop_table("legacy")
        .raw("insert into audit (event) values ('init')")
        .build();
    assert!(destructive.to_down_plan().is_none());
}
