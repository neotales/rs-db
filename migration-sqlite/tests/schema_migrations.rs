//! End-to-end integration tests running [`neotales_migration::SchemaMigrations`]
//! through [`neotales_migration_sqlite::SqliteBackend`] against real SQLite.

use neotales_dbapi::Pool;
use neotales_dbapi::query::prelude::*;
use neotales_dbapi::query::{Select, SelectItem, TableRef};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};
use neotales_migration::schema::*;
use neotales_migration::{Dialect, FlattenManifest};
use neotales_migration_sqlite::SqliteBackend;
use std::time::Duration;

fn build_blog_suite() -> (SchemaMigrations, SchemaMigration) {
    let published_select = Select::new()
        .select_item(SelectItem::Expr {
            expr: col("id"),
            alias: None,
        })
        .select_item(SelectItem::Expr {
            expr: col("title"),
            alias: None,
        })
        .from(TableRef::new("posts").expect("posts"))
        .where_expr(col("published").eq(true));

    let suite = SchemaMigrations::new()
        .migration(1, "create_authors_and_posts", |b| {
            b.create_table("authors", |t| {
                t.id();
                t.string("email").unique();
            })
            .create_table("posts", |t| {
                t.id();
                t.foreign_id("author_id").constrained().cascade_on_delete();
                t.string("title");
                t.boolean("published").default(false);
            })
        })
        .push(
            SchemaMigration::new(2, "add_posts_slug", |b| {
                b.alter_table("posts", |t| {
                    t.string("slug").nullable();
                })
                .create_index(CreateIndex::new("posts", ["slug"]))
            })
            .with_down_sql(
                "DROP INDEX IF EXISTS \"posts_slug_index\"; ALTER TABLE \"posts\" DROP COLUMN \"slug\";",
            ),
        )
        .migration(3, "create_published_view", |b| {
            b.create_view(CreateView::new("published_posts", published_select.clone()))
        });

    let baseline = SchemaMigration::new(10, "baseline_blog", |b| {
        b.create_table("authors", |t| {
            t.id();
            t.string("email").unique();
        })
        .create_table("posts", |t| {
            t.id();
            t.foreign_id("author_id").constrained().cascade_on_delete();
            t.string("title");
            t.boolean("published").default(false);
            t.string("slug").nullable();
        })
        .create_index(CreateIndex::new("posts", ["slug"]))
        .create_view(CreateView::new("published_posts", published_select))
    })
    .into_baseline();

    (suite, baseline)
}

async fn verify_applied_schema_and_data(pool: &SqlitePoolProvider) {
    assert!(pool.schema().has_table("authors").await.expect("authors"));
    assert!(pool.schema().has_table("posts").await.expect("posts"));
    assert!(
        pool.schema()
            .has_columns("posts", ["id", "author_id", "title", "published", "slug"])
            .await
            .expect("posts columns")
    );
    assert!(
        pool.schema()
            .has_index("posts", "posts_slug_index")
            .await
            .expect("slug index")
    );
    assert!(
        pool.schema()
            .has_unique("authors", "authors_email_unique")
            .await
            .expect("unique email")
    );
    assert!(
        pool.schema()
            .has_view("published_posts")
            .await
            .expect("view exists")
    );

    let fks = pool.schema().foreign_keys("posts").await.expect("fks");
    assert_eq!(fks.len(), 1);
    assert_eq!(fks[0].foreign_table, "authors");

    pool.insert_into("authors")
        .set("email", "ada@example.org")
        .execute()
        .await
        .expect("insert author");
    pool.insert_into("posts")
        .set("author_id", 1_i64)
        .set("title", "Hello Schema")
        .set("published", true)
        .set("slug", "hello-schema")
        .execute()
        .await
        .expect("insert post");

    let titles: Vec<(String,)> = pool
        .from("published_posts")
        .select(["title"])
        .all_as()
        .await
        .expect("query view");
    assert_eq!(titles, vec![("Hello Schema".to_owned(),)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_migrations_up_down_and_flatten_on_live_sqlite() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("schema_migrations.sqlite");
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(&db_path))
        .await
        .expect("connect sqlite");
    let backend = SqliteBackend::new("_migrations", 500).expect("backend");
    let fp = "schema-migrations-sqlite-v1";
    let managed = ["authors", "posts", "posts_slug_index", "published_posts"];

    let (suite, baseline_def) = build_blog_suite();

    let migrations = suite.compile(Dialect::Sqlite).expect("compile sqlite");
    backend
        .up(&pool, "blog", &migrations, fp, &managed)
        .await
        .expect("up");

    verify_applied_schema_and_data(&pool).await;

    // Roll back step 3 (view) automatically
    backend
        .down(&pool, "blog", &migrations, fp, 1, &managed)
        .await
        .expect("down 1");
    assert!(
        !pool
            .schema()
            .has_view("published_posts")
            .await
            .expect("view dropped")
    );
    assert!(pool.schema().has_table("posts").await.expect("posts kept"));

    // Roll back remaining steps 2 and 1 automatically
    backend
        .down(&pool, "blog", &migrations, fp, 2, &managed)
        .await
        .expect("down 2");
    assert!(
        !pool
            .schema()
            .has_table("posts")
            .await
            .expect("posts dropped")
    );
    assert!(
        !pool
            .schema()
            .has_table("authors")
            .await
            .expect("authors dropped")
    );

    // Re-apply cleanly, then flatten to a baseline schema migration
    backend
        .up(&pool, "blog", &migrations, fp, &managed)
        .await
        .expect("re-up");

    let baseline = baseline_def
        .compile(Dialect::Sqlite)
        .expect("compile baseline");

    let manifest =
        FlattenManifest::new(migrations.as_slice().to_vec(), baseline).expect("flatten manifest");
    backend
        .flatten(&pool, "blog", &manifest, fp.to_owned(), &managed)
        .await
        .expect("flatten");

    // Pool stays healthy after flatten
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(
        pool.schema()
            .has_view("published_posts")
            .await
            .expect("view")
    );
    pool.close();
    pool.wait_for_cleanup_async().await.expect("cleanup");
}
