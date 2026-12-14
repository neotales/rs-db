//! Cloudflare D1 schema compilation tests for [`neotales_dbapi::schema`].

use neotales_dbapi::schema::SchemaBuilder;
use neotales_dbapi::{Dialect, ErrorKind};

#[test]
fn d1_schema_plan_renders_sqlite_compatible_ddl_and_rejects_live_rebuild() {
    let plan = SchemaBuilder::new()
        .create("d1_posts", |t| {
            t.id();
            t.string("slug").unique();
            t.text("body").nullable();
            t.timestamps();
        })
        .create_index("d1_posts", ["body"])
        .rename("d1_posts", "d1_articles")
        .build();

    let script = plan.to_script(Dialect::D1).expect("D1 DDL script compiles");
    assert!(script.contains("create table \"d1_posts\""));
    assert!(script.contains("\"id\" integer primary key autoincrement not null"));
    assert!(script.contains("create index \"d1_posts_body_index\" on \"d1_posts\" (\"body\")"));
    assert!(script.contains("alter table \"d1_posts\" rename to \"d1_articles\""));

    let down = plan
        .to_down_plan()
        .expect("invertible D1 schema plan")
        .to_script(Dialect::D1)
        .expect("D1 down script compiles");
    assert_eq!(
        down,
        "alter table \"d1_articles\" rename to \"d1_posts\";\n\
         drop index if exists \"d1_posts_body_index\";\n\
         drop table if exists \"d1_posts\";"
    );

    let guarded = SchemaBuilder::new()
        .create_if_not_exists("d1_posts", |t| {
            t.id();
        })
        .build();
    let guarded_script = guarded
        .to_script(Dialect::D1)
        .expect("guarded D1 DDL script compiles");
    assert!(guarded_script.contains("create table if not exists \"d1_posts\""));
    assert!(guarded.to_down_plan().is_none());

    let add_col = SchemaBuilder::new()
        .table("d1_articles", |t| {
            t.integer("views").default(0);
        })
        .build();
    let add_sql = add_col.to_sql(Dialect::D1).expect("add column renders");
    assert_eq!(add_sql.len(), 1);
    assert!(add_sql[0].contains("alter table \"d1_articles\" add column \"views\""));

    let live_only = SchemaBuilder::new()
        .table("d1_articles", |t| {
            t.string("slug").length(120).change();
        })
        .build();
    let err = live_only
        .to_sql(Dialect::D1)
        .expect_err("SQLite/D1 column rebuild requires live session inspection");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
}
