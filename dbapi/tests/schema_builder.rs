//! Cross-dialect unit tests for [`neotales_dbapi::schema`].

use std::ops::{Add, Mul};

use neotales_dbapi::query::{Select, SelectItem, TableRef, prelude::col};
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{Dialect, ErrorKind};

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
    let ext_plan = SchemaBuilder::new()
        .ensure_extension(EnsureExtension::new("pgcrypto"))
        .build();
    assert!(ext_plan.to_down_plan().is_none());
    assert!(
        ext_plan
            .to_script(Dialect::Postgres)
            .expect("pg ext script")
            .contains("create extension if not exists \"pgcrypto\";")
    );

    let plan = SchemaBuilder::new()
        .create_schema(CreateSchema::new("app").if_not_exists())
        .create_table("app.users", |t| {
            t.id();
            t.string("email").unique();
            t.timestamps();
        })
        .alter_table("app.users", |t| {
            t.string("display_name").nullable();
            t.rename_column("display_name", "name");
        })
        .create_index(CreateIndex::new("app.users", ["created_at"]))
        .rename_index(RenameIndex::new(
            "app.users",
            "app_users_created_at_index",
            "idx_users_created",
        ))
        .create_view(CreateView::new(
            "app.user_emails",
            Select::new()
                .select_item(SelectItem::Expr {
                    expr: col("email"),
                    alias: None,
                })
                .from(TableRef::with_schema("app", "users").expect("app.users")),
        ))
        .rename_table("app.users", "app.accounts")
        .build();

    let (up, down) = plan
        .to_migration_scripts(Dialect::Postgres)
        .expect("up and down scripts");
    let down = down.expect("reversible down script");

    assert!(up.contains("create schema if not exists \"app\";"));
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
