//! Live SQLite integration tests for [`neotales_dbapi::schema`].

use std::marker::PhantomData;
use std::rc::Rc;

use neotales_dbapi::local::{self, DbFuture as LocalFuture, PoolQueryExt as _};
use neotales_dbapi::query::{Insert, Select, SelectItem, TableRef, prelude::*};
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{
    Capabilities, Dialect, ErrorKind, Pool, PoolDefaults, QueryOptions, Row, RowLimit, Session,
    Transaction, TxOptions, with_transaction,
};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};
use tempfile::tempdir;

fn limit(rows: usize) -> RowLimit {
    RowLimit::new(rows, 64 * 1024).expect("valid row limit")
}

async fn setup_and_seed_posts(pool: &SqlitePoolProvider) {
    // 1. Create parent & child tables + index
    pool.schema()
        .create("authors", |t| {
            t.id();
            t.string("email").unique();
            t.string("name");
        })
        .await
        .expect("create authors");

    pool.schema()
        .create_if_not_exists("posts", |t| {
            t.id();
            t.foreign_id("author_id").constrained().cascade_on_delete();
            t.string("title");
            t.string("slug").unique();
            t.integer("views").default(0);
            t.timestamps();
            t.index(["author_id", "title"]);
        })
        .await
        .expect("create posts");

    assert!(
        pool.schema()
            .has_table("authors")
            .await
            .expect("has authors")
    );
    assert!(pool.schema().has_table("posts").await.expect("has posts"));
    assert!(
        pool.schema()
            .has_columns("posts", ["id", "author_id", "title", "slug", "views"])
            .await
            .expect("has_columns posts")
    );
    assert!(
        pool.schema()
            .has_index("posts", "posts_author_id_title_index")
            .await
            .expect("has compound index")
    );
    assert!(
        pool.schema()
            .has_unique("posts", "posts_slug_unique")
            .await
            .expect("has unique slug")
    );

    let fks = pool.schema().foreign_keys("posts").await.expect("fks");
    assert_eq!(fks.len(), 1);
    assert_eq!(fks[0].foreign_table, "authors");
    assert_eq!(fks[0].columns, vec!["author_id"]);

    // 2. Seed rows and advance sqlite_sequence on posts
    pool.execute_query_async(
        &Insert::into(TableRef::new("authors").expect("authors"))
            .columns(["id", "email", "name"])
            .values((1_i64, "ada@example.org", "Ada")),
    )
    .await
    .expect("insert author");

    for (id, title, slug) in [(1_i64, "First", "first"), (5_i64, "Fifth", "fifth")] {
        pool.execute_query_async(
            &Insert::into(TableRef::new("posts").expect("posts"))
                .columns(["id", "author_id", "title", "slug", "views"])
                .values((id, 1_i64, title, slug, 42_i64)),
        )
        .await
        .expect("insert post");
    }
}

async fn verify_alter_and_rebuild(pool: &SqlitePoolProvider) {
    // 3. Alter in place (add column + rename index) and full rebuild (modify column, rename column, drop covering-indexed column)
    pool.schema()
        .alter("posts", |t| {
            t.string("subtitle").nullable();
            t.rename_index("posts_author_id_title_index", "idx_posts_author_title");
        })
        .await
        .expect("in-place alter");

    assert!(
        pool.schema()
            .has_column("posts", "subtitle")
            .await
            .expect("subtitle exists")
    );
    assert!(
        pool.schema()
            .has_index("posts", "idx_posts_author_title")
            .await
            .expect("renamed index exists")
    );

    // Rebuild triggered by .change() + .drop_column("slug") (which drops covering unique index posts_slug_unique)
    pool.schema()
        .alter("posts", |t| {
            t.integer("views").default(1).nullable().change();
            t.rename_column("title", "headline");
            t.drop_column("slug");
        })
        .await
        .expect("rebuild posts");

    let cols = pool
        .schema()
        .columns("posts")
        .await
        .expect("columns after rebuild");
    let col_names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
    assert!(!col_names.contains(&"slug"));
    assert!(col_names.contains(&"headline"));
    assert!(col_names.contains(&"subtitle"));
    assert!(
        !pool
            .schema()
            .has_index("posts", "posts_slug_unique")
            .await
            .expect("covering unique dropped")
    );

    // Existing rows must survive rebuild intact
    let rows = pool
        .fetch_all_async(
            "select id, headline, views from posts order by id",
            QueryOptions::new().limit(limit(10)),
        )
        .await
        .expect("read rebuilt rows");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].read_at::<i64>(0).expect("id"), 1);
    assert_eq!(rows[0].read_at::<String>(1).expect("headline"), "First");
    assert_eq!(rows[1].read_at::<i64>(0).expect("id"), 5);

    // sqlite_sequence preserved: inserting without id gets id > 5
    pool.execute_query_async(
        &Insert::into(TableRef::new("posts").expect("posts"))
            .columns(["author_id", "headline"])
            .values((1_i64, "Next")),
    )
    .await
    .expect("insert post after rebuild");
    let next_row = pool
        .fetch_one_async(
            "select max(id) from posts",
            QueryOptions::new().limit(limit(1)),
        )
        .await
        .expect("max id");
    assert!(next_row.read_at::<i64>(0).expect("max id") > 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_create_alter_rebuild_introspect_and_views() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("schema_builder.db");
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(&db_path))
        .await
        .expect("connect sqlite");

    setup_and_seed_posts(&pool).await;
    verify_alter_and_rebuild(&pool).await;

    // 4. Views & introspection
    let view_select = Select::new()
        .select_item(SelectItem::Expr {
            expr: col("id"),
            alias: None,
        })
        .select_item(SelectItem::Expr {
            expr: col("headline"),
            alias: None,
        })
        .from(TableRef::new("posts").expect("posts"));

    pool.schema()
        .create_view("post_headlines", view_select)
        .await
        .expect("create view");
    assert!(
        pool.schema()
            .has_view("post_headlines")
            .await
            .expect("has view")
    );
    let view_rows = pool
        .fetch_all_async(
            "select id, headline from post_headlines order by id",
            QueryOptions::new().limit(limit(10)),
        )
        .await
        .expect("query view");
    assert_eq!(view_rows.len(), 3);

    // 5. Truncate with sequence reset + drop view & table rename
    pool.schema()
        .truncate_restart_identity("posts")
        .await
        .expect("truncate restart identity");
    let count_row = pool
        .fetch_one_async(
            "select count(*) from posts",
            QueryOptions::new().limit(limit(1)),
        )
        .await
        .expect("count posts");
    assert_eq!(count_row.read_at::<i64>(0).expect("zero count"), 0);

    pool.schema()
        .drop_view_if_exists("post_headlines")
        .await
        .expect("drop view");
    assert!(
        !pool
            .schema()
            .has_view("post_headlines")
            .await
            .expect("view dropped")
    );

    pool.close();
    pool.wait_for_cleanup_async().await.expect("cleanup");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_plan_roundtrip_transaction_and_fk_checks() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("schema_plan_and_fk.db");
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(&db_path))
        .await
        .expect("connect sqlite");

    // Plan round-trip (up then automatic down)
    let up = SchemaBuilder::new()
        .create_table("orgs", |t| {
            t.id();
            t.string("name");
        })
        .create_table("members", |t| {
            t.id();
            t.foreign_id("org_id").constrained().cascade_on_delete();
            t.string("email").unique();
        })
        .rename_table("members", "team_members")
        .build();

    up.execute_on_pool(&pool).await.expect("apply up plan");
    assert!(pool.schema().has_table("orgs").await.expect("orgs"));
    assert!(
        pool.schema()
            .has_table("team_members")
            .await
            .expect("team_members")
    );

    let down = up.to_down_plan().expect("reversible down plan");
    down.execute_on_pool(&pool).await.expect("apply down plan");
    assert!(!pool.schema().has_table("orgs").await.expect("orgs dropped"));
    assert!(
        !pool
            .schema()
            .has_table("team_members")
            .await
            .expect("team_members dropped")
    );

    // Transaction-scoped schema DDL
    let mut session = pool.acquire_async().await.expect("acquire session");
    with_transaction(&mut *session, TxOptions::default(), |tx| {
        Box::pin(async move {
            tx.schema()
                .create("parents", |t| {
                    t.id();
                })
                .await?;
            tx.schema()
                .create("children", |t| {
                    t.id();
                    t.foreign_id("parent_id").constrained();
                })
                .await
        })
    })
    .await
    .expect("tx schema");
    drop(session);

    // Re-enable FK check inside without_foreign_key_constraints succeeds when consistent...
    pool.schema()
        .without_foreign_key_constraints(async |tx| {
            tx.execute_async(
                "insert into children (id, parent_id) values (1, 10)",
                QueryOptions::new(),
            )
            .await?;
            tx.execute_async("insert into parents (id) values (10)", QueryOptions::new())
                .await?;
            Ok(())
        })
        .await
        .expect("consistent out-of-order fk insert succeeds");

    // ...and rejects with Constraint error + rolls back when inconsistent.
    let fk_err = pool
        .schema()
        .without_foreign_key_constraints(async |tx| {
            tx.execute_async(
                "insert into children (id, parent_id) values (2, 999)",
                QueryOptions::new(),
            )
            .await?;
            Ok(())
        })
        .await
        .expect_err("dangling FK must fail integrity check");
    assert_eq!(fk_err.kind(), ErrorKind::Constraint);

    let count = pool
        .fetch_one_async(
            "select count(*) from children",
            QueryOptions::new().limit(limit(1)),
        )
        .await
        .expect("count children");
    assert_eq!(count.read_at::<i64>(0).expect("row count"), 1);

    pool.close();
    pool.wait_for_cleanup_async().await.expect("cleanup");
}

struct LocalSqlitePool<'p> {
    inner: &'p SqlitePoolProvider,
    _not_send: PhantomData<Rc<()>>,
}

struct LocalSqliteSession {
    inner: Box<dyn Session>,
    _not_send: PhantomData<Rc<()>>,
}

struct LocalSqliteTx<'session> {
    inner: Box<dyn Transaction<'session> + 'session>,
    _not_send: PhantomData<Rc<()>>,
}

impl local::Pool for LocalSqlitePool<'_> {
    fn dialect(&self) -> Option<Dialect> {
        Pool::dialect(self.inner)
    }

    fn capabilities(&self) -> Capabilities {
        Pool::capabilities(self.inner)
    }

    fn defaults(&self) -> PoolDefaults {
        Pool::defaults(self.inner)
    }

    fn acquire_async(&self) -> LocalFuture<'_, Box<dyn local::Session>> {
        Box::pin(async move {
            let inner = Pool::acquire_async(self.inner).await?;
            let session: Box<dyn local::Session> = Box::new(LocalSqliteSession {
                inner,
                _not_send: PhantomData,
            });
            Ok(session)
        })
    }

    fn fetch_all_async<'a>(
        &'a self,
        sql: &'a str,
        options: QueryOptions,
    ) -> LocalFuture<'a, Vec<Row>> {
        Box::pin(async move { Pool::fetch_all_async(self.inner, sql, options).await })
    }
}

impl local::Session for LocalSqliteSession {
    fn supports_schema_session_invalidation(&self) -> bool {
        self.inner.supports_schema_session_invalidation()
    }

    fn invalidate_schema_session(&mut self) {
        self.inner.invalidate_schema_session();
    }

    fn preflight_trusted_script(&self, sql: &str) -> Result<(), neotales_dbapi::DbError> {
        self.inner.preflight_trusted_script(sql)
    }
    fn dialect(&self) -> Option<Dialect> {
        self.inner.dialect()
    }

    fn execute_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> LocalFuture<'a, u64> {
        Box::pin(async move {
            self.inner.execute_async(sql, options).await?;
            Ok(0)
        })
    }

    fn fetch_async<'a>(
        &'a mut self,
        _sql: &'a str,
        _options: QueryOptions,
    ) -> LocalFuture<'a, Box<dyn local::Reader + 'a>> {
        Box::pin(async { Err(neotales_dbapi::DbError::new(ErrorKind::Unsupported)) })
    }

    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> LocalFuture<'a, Vec<Row>> {
        Box::pin(async move { self.inner.fetch_all_async(sql, options).await })
    }

    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> LocalFuture<'a, Option<Row>> {
        Box::pin(async move { self.inner.fetch_first_async(sql, options).await })
    }

    fn execute_trusted_script_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> LocalFuture<'a, ()> {
        Box::pin(async move { self.inner.execute_trusted_script_async(sql, options).await })
    }

    fn begin_async<'a>(
        &'a mut self,
        options: TxOptions,
    ) -> LocalFuture<'a, Box<dyn local::Transaction<'a> + 'a>> {
        Box::pin(async move {
            let inner = self.inner.begin_async(options).await?;
            let tx: Box<dyn local::Transaction<'a> + 'a> = Box::new(LocalSqliteTx {
                inner,
                _not_send: PhantomData,
            });
            Ok(tx)
        })
    }
}

#[tokio::test]
async fn local_dialect_sql_preserves_trigger_bodies() {
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
        .await
        .unwrap();
    let local_pool = LocalSqlitePool {
        inner: &pool,
        _not_send: PhantomData,
    };
    let plan = SchemaBuilder::new()
        .create("source", |t| { t.integer("id"); })
        .create("audit", |t| { t.integer("id"); })
        .dialect_sql(DialectSql::new().sqlite(
            "CREATE TRIGGER log AFTER INSERT ON source BEGIN INSERT INTO audit VALUES (new.id); UPDATE audit SET id = id + 1; END;"
        )).build();
    local_pool.schema().apply(&plan).await.unwrap();
    let mut session = pool.acquire_async().await.unwrap();
    session
        .execute_async("INSERT INTO source VALUES (1)", QueryOptions::new())
        .await
        .unwrap();
    let row = session
        .fetch_one_async(
            "SELECT id FROM audit",
            QueryOptions::new().limit(RowLimit::ONE),
        )
        .await
        .unwrap();
    assert_eq!(row.read_at::<i64>(0).unwrap(), 2);
}

impl<'session> local::Transaction<'session> for LocalSqliteTx<'session> {
    fn preflight_trusted_script(&self, sql: &str) -> Result<(), neotales_dbapi::DbError> {
        self.inner.preflight_trusted_script(sql)
    }
    fn dialect(&self) -> Option<Dialect> {
        self.inner.dialect()
    }

    fn execute_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> LocalFuture<'a, u64> {
        Box::pin(async move {
            self.inner.execute_async(sql, options).await?;
            Ok(0)
        })
    }

    fn fetch_async<'a>(
        &'a mut self,
        _sql: &'a str,
        _options: QueryOptions,
    ) -> LocalFuture<'a, Box<dyn local::Reader + 'a>> {
        Box::pin(async { Err(neotales_dbapi::DbError::new(ErrorKind::Unsupported)) })
    }

    fn fetch_all_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> LocalFuture<'a, Vec<Row>> {
        Box::pin(async move { self.inner.fetch_all_async(sql, options).await })
    }

    fn fetch_first_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> LocalFuture<'a, Option<Row>> {
        Box::pin(async move { self.inner.fetch_first_async(sql, options).await })
    }

    fn execute_trusted_script_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> LocalFuture<'a, ()> {
        Box::pin(async move { self.inner.execute_trusted_script_async(sql, options).await })
    }

    fn commit_async(self: Box<Self>) -> LocalFuture<'session, ()> {
        Box::pin(async move { self.inner.commit_async().await })
    }

    fn rollback_async(self: Box<Self>) -> LocalFuture<'session, ()> {
        Box::pin(async move { self.inner.rollback_async().await })
    }
}

async fn verify_local_rebuild_and_views(local_pool: &LocalSqlitePool<'_>) {
    local_pool
        .schema()
        .alter("notes", |t| {
            t.string("title").length(200).change();
            t.rename_index("notes_title_index", "idx_notes_title");
            t.text("body").nullable();
        })
        .await
        .expect("rebuild notes via local::Pool");

    assert!(
        local_pool
            .schema()
            .has_table("notes")
            .await
            .expect("has notes")
    );
    assert!(
        local_pool
            .schema()
            .has_columns("notes", ["id", "author_id", "title", "body"])
            .await
            .expect("has columns")
    );
    assert!(
        local_pool
            .schema()
            .has_index("notes", "idx_notes_title")
            .await
            .expect("renamed index")
    );

    let mut session = local::Pool::acquire_async(local_pool)
        .await
        .expect("local session");
    session
        .schema()
        .create_view(
            "recent_notes",
            Select::new()
                .select_item(SelectItem::Expr {
                    expr: col("id"),
                    alias: None,
                })
                .select_item(SelectItem::Expr {
                    expr: col("title"),
                    alias: None,
                })
                .from(TableRef::new("notes").expect("notes")),
        )
        .await
        .expect("session create view");
    assert!(
        session
            .schema()
            .has_view("recent_notes")
            .await
            .expect("has view")
    );

    let mut tx = local::Session::begin_async(&mut *session, TxOptions::default())
        .await
        .expect("local tx");
    tx.schema()
        .alter("notes", |t| {
            t.drop_column("body");
        })
        .await
        .expect("tx drop column");
    tx.commit_async().await.expect("commit");

    assert!(
        !local_pool
            .schema()
            .has_column("notes", "body")
            .await
            .expect("body dropped")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_schema_live_sqlite_roundtrip() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("local_schema.db");
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(&db_path))
        .await
        .expect("connect sqlite");
    let local_pool = LocalSqlitePool {
        inner: &pool,
        _not_send: PhantomData,
    };

    local_pool
        .schema()
        .create("authors", |t| {
            t.id();
            t.string("name");
        })
        .await
        .expect("create authors");
    local_pool
        .schema()
        .create("notes", |t| {
            t.id();
            t.foreign_id("author_id").constrained().cascade_on_delete();
            t.string("title");
            t.index(["title"]);
        })
        .await
        .expect("create notes");

    verify_local_rebuild_and_views(&local_pool).await;

    local_pool
        .schema()
        .without_foreign_key_constraints(async |tx| {
            tx.execute_async(
                "insert into notes (id, author_id, title) values (1, 10, 'Hello')",
                QueryOptions::new(),
            )
            .await?;
            tx.execute_async(
                "insert into authors (id, name) values (10, 'Ada')",
                QueryOptions::new(),
            )
            .await?;
            Ok(())
        })
        .await
        .expect("without_foreign_key_constraints on local pool");

    let plan = SchemaBuilder::new()
        .create_table("audit_log", |t| {
            t.id();
            t.string("event");
        })
        .build();
    plan.execute_on_local_pool(&local_pool)
        .await
        .expect("plan up");
    assert!(
        local_pool
            .schema()
            .has_table("audit_log")
            .await
            .expect("audit_log exists")
    );
    plan.to_down_plan()
        .expect("down plan")
        .execute_on_local_pool(&local_pool)
        .await
        .expect("plan down");
    assert!(
        !local_pool
            .schema()
            .has_table("audit_log")
            .await
            .expect("audit_log dropped")
    );

    pool.close();
    pool.wait_for_cleanup_async().await.expect("cleanup");
}
