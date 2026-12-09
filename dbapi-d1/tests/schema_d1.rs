//! Cloudflare D1 schema compilation tests for [`neotales_dbapi::schema`].

use neotales_dbapi::schema::{CreateIndex, SchemaBuilder};
use neotales_dbapi::{Dialect, ErrorKind};

#[test]
fn d1_schema_plan_renders_sqlite_compatible_ddl_and_rejects_live_rebuild() {
    let plan = SchemaBuilder::new()
        .create_table_if_not_exists("d1_posts", |t| {
            t.id();
            t.string("slug").unique();
            t.text("body").nullable();
            t.timestamps();
        })
        .create_index(CreateIndex::new("d1_posts", ["body"]))
        .rename_table("d1_posts", "d1_articles")
        .build();

    let script = plan.to_script(Dialect::D1).expect("D1 DDL script compiles");
    assert!(script.contains("create table if not exists \"d1_posts\""));
    assert!(script.contains("\"id\" integer primary key autoincrement not null"));
    assert!(script.contains("create index \"d1_posts_body_index\" on \"d1_posts\" (\"body\")"));
    assert!(script.contains("alter table \"d1_posts\" rename to \"d1_articles\""));

    let down = plan
        .to_down_plan()
        .expect("invertible D1 schema plan")
        .to_script(Dialect::D1)
        .expect("D1 down script compiles");
    assert!(down.contains("alter table \"d1_articles\" rename to \"d1_posts\""));
    assert!(down.contains("drop index if exists \"d1_posts_body_index\""));
    assert!(down.contains("drop table if exists \"d1_posts\""));

    let add_col = SchemaBuilder::new()
        .alter_table("d1_articles", |t| {
            t.integer("views").default(0);
        })
        .build();
    let add_sql = add_col.to_sql(Dialect::D1).expect("add column renders");
    assert_eq!(add_sql.len(), 1);
    assert!(add_sql[0].contains("alter table \"d1_articles\" add column \"views\""));

    let live_only = SchemaBuilder::new()
        .alter_table("d1_articles", |t| {
            t.string("slug").length(120).change();
        })
        .build();
    let err = live_only
        .to_sql(Dialect::D1)
        .expect_err("SQLite/D1 column rebuild requires live session inspection");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
}
