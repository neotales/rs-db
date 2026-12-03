//! End-to-end walkthrough of the fluent query builder against a real SQLite database.
//!
//! Run it with:
//!
//! ```sh
//! cargo run -p neotales-dbapi-sqlite --example query_builder
//! ```

use neotales_dbapi::query::prelude::*;
use neotales_dbapi::{DbError, FromRow, Pool, QueryOptions, Row, TxOptions, with_transaction};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};

#[derive(Debug)]
struct User {
    id: i64,
    name: String,
    nick: Option<String>,
    active: bool,
}

impl FromRow for User {
    fn from_row(row: &Row) -> Result<Self, DbError> {
        // SQLite stores booleans as integer 0/1, so decode `active` via i64.
        let active: i64 = row.read("active")?;
        Ok(Self {
            id: row.read("id")?,
            name: row.read("name")?,
            nick: row.read("nick")?,
            active: active != 0,
        })
    }
}

#[tokio::main]
async fn main() -> Result<(), DbError> {
    let path = std::env::temp_dir().join(format!(
        "neotales-dbapi-query-builder-{}.sqlite",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);

    let pool = SqlitePoolProvider::connect(SqliteConfig::new(&path)).await?;

    pool.execute_async(
        "CREATE TABLE users (\
            id INTEGER PRIMARY KEY AUTOINCREMENT, \
            name TEXT NOT NULL, \
            nick TEXT, \
            active INTEGER NOT NULL DEFAULT 1\
        )",
        QueryOptions::new(),
    )
    .await?;

    // 1. Single-row insert: omit `id` so SQLite generates it automatically.
    let ada_id: i64 = pool
        .insert_into("users")
        .set("name", "Ada")
        .set("nick", "ada_l")
        .set("active", true)
        .returning("id")
        .scalar_as()
        .await?;

    // 2. Multi-row upsert using `row!` (named columns, bare `null`, order-independent).
    let upserted: Vec<(i64, Option<String>)> = pool
        .insert_into("users")
        .rows([
            row! { id: ada_id, name: "Ada",   nick: "lovelace", active: true },
            row! { id: ada_id + 1, name: "Grace", nick: null,   active: true },
        ])
        .upsert(["id"], ["nick"])
        .returning(["id", "nick"])
        .all_as()
        .await?;
    println!("Upserted: {upserted:?}");

    // 3. Query with fluent WHERE / ORDER BY / LIMIT and decode into a custom `FromRow` struct.
    let users: Vec<User> = pool
        .from("users")
        .select(["id", "name", "nick", "active"])
        .where_eq("active", true)
        .where_ilike("name", "%a%")
        .order_asc("id")
        .limit(10)
        .all_as()
        .await?;
    println!("Matched users: {users:?}");

    // 4. Partial PATCH update via `.set_opt(...)` (skips None fields cleanly).
    let patch_name: Option<&str> = None;
    let patch_nick: Option<&str> = Some("countess");
    let patched: User = pool
        .update("users")
        .set_opt("name", patch_name)
        .set_opt("nick", patch_nick)
        .where_eq("id", ada_id)
        .returning(["id", "name", "nick", "active"])
        .one_as()
        .await?;
    println!("Patched user: {patched:?}");
    assert_eq!(patched.id, ada_id);
    assert_eq!(patched.name, "Ada");
    assert_eq!(patched.nick.as_deref(), Some("countess"));
    assert!(patched.active);

    // 5. Existence, count, and interactive transactions use the exact same fluent methods.
    let mut session = pool.acquire_async().await?;
    let remaining = with_transaction(session.as_mut(), TxOptions::default(), |tx| {
        Box::pin(async move {
            let grace_exists = tx.from("users").where_eq("name", "Grace").exists().await?;
            assert!(grace_exists);

            tx.delete_from("users")
                .where_eq("name", "Grace")
                .execute()
                .await?;

            tx.from("users").where_eq("active", true).count().await
        })
    })
    .await?;
    println!("Active users remaining: {remaining}");
    assert_eq!(remaining, 1);

    drop(session);
    pool.close();
    pool.wait_for_cleanup_async().await?;
    let _ = std::fs::remove_file(&path);
    Ok(())
}
