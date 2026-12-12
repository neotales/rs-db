//! Real SQLite model writes, database timestamps, transactions and batch relations.
use neotales_dbapi::{
    Pool, QueryOptions, TxOptions, Value,
    model::{Fill, Model, load_belongs_to, load_belongs_to_many, load_has_many, load_has_one},
};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};

async fn readable_pool() -> SqlitePoolProvider {
    use neotales_dbapi::prelude::*;
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
        .await
        .unwrap();
    pool.schema()
        .create("users", |t| {
            t.id();
            t.string("name");
            t.big_integer("tenant");
            t.big_integer("amount");
        })
        .await
        .unwrap();
    pool
}

#[tokio::test]
async fn readable_queries_preserve_tenant_and_cardinality_contracts() {
    use neotales_dbapi::prelude::*;
    let pool = readable_pool().await;
    for (name, tenant, amount) in [("Ada", 1_i64, 20_i64), ("Grace", 1, 40), ("Ada", 2, 60)] {
        pool.sql("INSERT INTO users (name, tenant, amount) VALUES (?1, ?2, ?3)")
            .bind(name)
            .bind(tenant)
            .bind(amount)
            .execute()
            .await
            .unwrap();
    }
    let cap = RowLimit::new(10, 4096).unwrap();
    let users: Vec<(String,)> = pool
        .from("users")
        .select("name")
        .where_eq("tenant", 1)
        .where_any([col("name").eq("Ada"), col("name").eq("Grace")])
        .where_between("amount", 10, 50)
        .order_asc("amount")
        .row_limit(cap)
        .all_as()
        .await
        .unwrap();
    assert_eq!(users, vec![("Ada".into(),), ("Grace".into(),)]);
    let total: i64 = pool
        .from("users")
        .where_eq("tenant", 1)
        .select_expr(sum(col("amount")))
        .scalar_as()
        .await
        .unwrap();
    assert_eq!(total, 60);
    let query = Select::from_table("users")
        .select("name")
        .where_eq("tenant", 1)
        .order_asc("amount");
    assert_eq!(
        pool.query(&query).first_as::<(String,)>().await.unwrap(),
        Some(("Ada".into(),))
    );
    assert_eq!(
        pool.query(&query)
            .one_as::<(String,)>()
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::TooManyRows
    );
    assert!(
        pool.query(&query.clone().limit(0))
            .first()
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        pool.query(&query.clone().offset(1))
            .first_as::<(String,)>()
            .await
            .unwrap(),
        Some(("Grace".into(),))
    );
    assert_eq!(
        pool.query(&query)
            .row_limit(RowLimit::new(1, 4096).unwrap())
            .one()
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Overflow
    );
    assert_eq!(
        pool.update("users")
            .set("amount", 99)
            .where_eq("tenant", 1)
            .where_any([col("name").eq("Ada"), col("name").eq("Grace")])
            .where_between("amount", 10, 50)
            .execute()
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        pool.delete_from("users")
            .where_eq("tenant", 1)
            .where_any([col("name").eq("Ada"), col("name").eq("Grace")])
            .where_not_between("amount", 0, 50)
            .execute()
            .await
            .unwrap(),
        2
    );
    let remaining: i64 = pool
        .sql("SELECT tenant FROM users")
        .scalar_as()
        .await
        .unwrap();
    assert_eq!(remaining, 2);
}

#[tokio::test]
async fn indexed_sql_in_transaction_and_savepoint() {
    use neotales_dbapi::prelude::*;
    let pool = readable_pool().await;
    let cap = RowLimit::new(10, 4096).unwrap();
    pool.transaction(TxOptions::default(), async |tx| {
        tx.sql("INSERT INTO users (name, tenant, amount) VALUES (?1, ?2, ?3)")
            .bind("transaction")
            .bind(3_i64)
            .bind(1_i64)
            .execute()
            .await?;
        tx.with_savepoint("read", async |step| {
            let row = step
                .sql("SELECT name FROM users WHERE tenant = ?1")
                .bind(3_i64)
                .row_limit(cap)
                .one()
                .await?;
            assert_eq!(row.read::<String>("name")?, "transaction");
            assert_eq!(row.read_at::<String>(0)?, "transaction");
            Ok(())
        })
        .await
    })
    .await
    .unwrap();
}

#[neotales_dbapi::model(table = "defaults_only")]
struct DefaultsOnly {
    #[default]
    id: i64,
}

#[tokio::test]
async fn model_create_using_only_database_defaults() {
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
        .await
        .unwrap();
    pool.execute_async(
        "CREATE TABLE defaults_only (id INTEGER PRIMARY KEY)",
        QueryOptions::new(),
    )
    .await
    .unwrap();
    let mut executor: &dyn Pool = &pool;
    assert_eq!(
        DefaultsOnly::create(&mut executor).execute().await.unwrap(),
        1
    );
    assert_eq!(
        DefaultsOnly::create(&mut executor)
            .returning()
            .await
            .unwrap()
            .id,
        2
    );
    assert_eq!(
        DefaultsOnly::query(&mut executor)
            .all()
            .await
            .unwrap()
            .len(),
        2
    );
}

#[neotales_dbapi::model(table = "users", timestamps, soft_deletes)]
#[derive(Clone, Debug)]
struct User {
    #[default]
    #[has_many(Post, name = "posts", foreign_key = "user_id")]
    #[has_one(Post, name = "post", foreign_key = "user_id")]
    #[belongs_to_many(
        Role,
        name = "roles",
        table = "role_user",
        parent_fk = "user_id",
        related_fk = "role_id"
    )]
    id: i64,
    #[fillable]
    name: String,
    #[fillable]
    #[skip_if_none]
    nickname: Option<String>,
    created_at: String,
    updated_at: String,
    deleted_at: Option<String>,
}
#[neotales_dbapi::model(table = "posts", soft_deletes)]
#[derive(Clone, Debug)]
struct Post {
    #[default]
    id: i64,
    #[fillable]
    #[belongs_to(User, name = "author")]
    user_id: i64,
    #[fillable]
    title: String,
    deleted_at: Option<String>,
}
#[neotales_dbapi::model(table = "roles", soft_deletes)]
#[derive(Clone, Debug)]
struct Role {
    #[default]
    id: i64,
    #[fillable]
    label: String,
    deleted_at: Option<String>,
}
#[tokio::test]
#[allow(clippy::too_many_lines)] // One end-to-end lifecycle shares a real database and transaction.
async fn sqlite_models_timestamps_returning_soft_deletes_and_relations() {
    let temp = tempfile::tempdir().unwrap();
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(temp.path().join("models.db")))
        .await
        .unwrap();
    for sql in [
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, nickname TEXT DEFAULT 'fallback', created_at TEXT NOT NULL, updated_at TEXT NOT NULL, deleted_at TEXT)",
        "CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, title TEXT NOT NULL, deleted_at TEXT)",
        "CREATE TABLE roles (id INTEGER PRIMARY KEY, label TEXT NOT NULL, deleted_at TEXT)",
        "CREATE TABLE role_user (user_id INTEGER NOT NULL, role_id INTEGER NOT NULL)",
    ] {
        pool.execute_async(sql, QueryOptions::new()).await.unwrap();
    }
    let mut exec: &dyn Pool = &pool;
    let user = User::create(&mut exec)
        .fill(Fill::new().set(User::name, "Ada"))
        .returning()
        .await
        .unwrap();
    assert!(!user.created_at.is_empty());
    assert_eq!(user.created_at, user.updated_at);
    assert!(user.deleted_at.is_none());
    assert_eq!(user.nickname.as_deref(), Some("fallback"));
    assert_eq!(
        User::create(&mut exec)
            .set(User::name, "Grace")
            .set(User::nickname, None::<String>)
            .execute()
            .await
            .unwrap(),
        1
    );
    let users = User::query(&mut exec)
        .order_by(User::id)
        .all()
        .await
        .unwrap();
    assert_eq!(users.len(), 2);
    assert!(users[1].nickname.is_none());
    User::query(&mut exec)
        .update(user.id)
        .set(User::name, "Ada updated")
        .execute()
        .await
        .unwrap();
    assert_eq!(
        User::query(&mut exec)
            .find_or_fail(user.id)
            .await
            .unwrap()
            .name,
        "Ada updated"
    );
    let post = Post::create(&mut exec)
        .set(Post::user_id, user.id)
        .set(Post::title, "First")
        .returning()
        .await
        .unwrap();
    let posts = load_has_many(&mut exec, &users, User::posts).await.unwrap();
    assert_eq!(posts[&user.id][0].title, "First");
    assert_eq!(
        load_has_one(&mut exec, &users, User::post)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        load_belongs_to(&mut exec, &[post.clone(), post.clone()], Post::author)
            .await
            .unwrap()
            .len(),
        1
    );
    let role = Role::create(&mut exec)
        .set(Role::label, "editor")
        .returning()
        .await
        .unwrap();
    assert_eq!(role.label, "editor");
    for _ in 0..2 {
        pool.execute_async(
            "INSERT INTO role_user VALUES (?, ?)",
            QueryOptions::new().bind_i64(user.id).bind_i64(role.id),
        )
        .await
        .unwrap();
    }
    let roles = load_belongs_to_many(&mut exec, &users, User::roles)
        .await
        .unwrap();
    assert_eq!(roles[&user.id].len(), 1);
    // Real driver chunk boundary: only the first two parent IDs exist, but all 501
    // unique input keys must be batched without losing the matching child/edge.
    let paged = (1..=501)
        .map(|id| User { id, ..user.clone() })
        .collect::<Vec<_>>();
    assert_eq!(
        load_has_many(&mut exec, &paged, User::posts).await.unwrap()[&user.id].len(),
        1
    );
    assert_eq!(
        load_belongs_to_many(&mut exec, &paged, User::roles)
            .await
            .unwrap()[&user.id]
            .len(),
        1
    );
    Role::query(&mut exec).delete(role.id).await.unwrap();
    assert!(
        load_belongs_to_many(&mut exec, &users, User::roles)
            .await
            .unwrap()
            .is_empty()
    );
    Post::query(&mut exec).delete(post.id).await.unwrap();
    assert!(
        load_has_many(&mut exec, &users, User::posts)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        Post::query(&mut exec)
            .find(post.id)
            .await
            .unwrap()
            .is_none()
    );
    let trashed = Post::query(&mut exec)
        .only_trashed()
        .first()
        .await
        .unwrap()
        .unwrap();
    assert!(trashed.deleted_at.is_some());
    assert_eq!(Post::query(&mut exec).restore(post.id).await.unwrap(), 1);
    assert_eq!(
        Post::query(&mut exec).force_delete(post.id).await.unwrap(),
        1
    );
    assert!(
        Post::query(&mut exec)
            .with_trashed()
            .all()
            .await
            .unwrap()
            .is_empty()
    );
    let mut session = pool.acquire_async().await.unwrap();
    let mut tx = session.begin_async(TxOptions::default()).await.unwrap();
    User::create(&mut tx)
        .set(User::name, "rolled back")
        .execute()
        .await
        .unwrap();
    tx.rollback_async().await.unwrap();
    User::query(&mut session)
        .filter(User::name.eq("Ada updated"))
        .delete(user.id)
        .await
        .unwrap();
    assert_eq!(User::query(&mut exec).all().await.unwrap().len(), 1);
    assert_eq!(
        User::query(&mut exec)
            .only_trashed()
            .all()
            .await
            .unwrap()
            .len(),
        1
    );
    User::query(&mut exec).restore(user.id).await.unwrap();
    assert_eq!(User::query(&mut exec).all().await.unwrap().len(), 2);
    assert!(
        User::query(&mut exec)
            .first()
            .await
            .unwrap()
            .unwrap()
            .visible_attributes()
            .iter()
            .any(|(column, value)| *column == "created_at" && matches!(value, Value::Text(_)))
    );
}
