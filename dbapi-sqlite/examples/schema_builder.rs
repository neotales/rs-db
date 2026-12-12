//! End-to-end walkthrough of the schema builder, SQLite rebuilds, and introspection.
//!
//! Run it with:
//!
//! ```sh
//! cargo run -p neotales-dbapi-sqlite --example schema_builder
//! ```

use neotales_dbapi::query::prelude::*;
use neotales_dbapi::query::{Select, SelectItem, TableRef};
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{DbError, Pool, QueryOptions, RowLimit};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};

#[tokio::main]
async fn main() -> Result<(), DbError> {
    let path = std::env::temp_dir().join(format!(
        "neotales-dbapi-schema-builder-{}.sqlite",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);

    let pool = SqlitePoolProvider::connect(SqliteConfig::new(&path)).await?;

    // 1. Create parent & child tables with fluent Laravel-style Blueprint DSL.
    pool.schema()
        .create_if_not_exists("authors", |t| {
            t.id();
            t.string("email").unique();
            t.string("name");
            t.timestamps();
        })
        .await?;

    pool.schema()
        .create_if_not_exists("posts", |t| {
            t.id();
            t.foreign_id("author_id").constrained().cascade_on_delete();
            t.string("title");
            t.string("slug").unique();
            t.integer("votes").default(0);
            t.timestamps();
            t.index(["author_id", "title"]);
        })
        .await?;

    // Seed initial rows.
    let ada_id: i64 = pool
        .insert_into("authors")
        .set("email", "ada@example.org")
        .set("name", "Ada Lovelace")
        .returning("id")
        .scalar_as()
        .await?;
    pool.insert_into("posts")
        .set("author_id", ada_id)
        .set("title", "Notes on the Analytical Engine")
        .set("slug", "analytical-engine")
        .set("votes", 10_i64)
        .execute()
        .await?;

    // 2. Alter `posts`: triggers a transactional SQLite table rebuild because of
    // `.change()`, `.rename_column(...)`, and `.drop_column("slug")` (dropping
    // the covering unique index automatically while preserving existing rows).
    pool.schema()
        .alter("posts", |t| {
            t.string("summary").nullable();
            t.integer("votes").default(1).nullable().change();
            t.rename_column("title", "headline");
            t.drop_column("slug");
        })
        .await?;

    // 3. Create a view and introspect the live database schema.
    let view_query = Select::new()
        .select_item(SelectItem::Expr {
            expr: col("id"),
            alias: None,
        })
        .select_item(SelectItem::Expr {
            expr: col("headline"),
            alias: None,
        })
        .select_item(SelectItem::Expr {
            expr: col("votes"),
            alias: None,
        })
        .from(TableRef::new("posts").expect("posts"));
    pool.schema()
        .create_view("post_summaries", view_query)
        .await?;

    let cols = pool.schema().columns("posts").await?;
    println!(
        "posts columns after rebuild: {:?}",
        cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>()
    );
    println!(
        "has view `post_summaries`: {}",
        pool.schema().has_view("post_summaries").await?
    );

    let row = pool
        .fetch_one_async(
            "SELECT id, headline, votes FROM post_summaries",
            QueryOptions::new().row_limit(RowLimit::new(1, 1024)?),
        )
        .await?;
    println!(
        "preserved post: id={}, headline={:?}, votes={}",
        row.read_at::<i64>(0)?,
        row.read_at::<String>(1)?,
        row.read_at::<i64>(2)?
    );

    demo_schema_plan(&pool).await?;

    let _ = std::fs::remove_file(&path);
    Ok(())
}

async fn demo_schema_plan(pool: &SqlitePoolProvider) -> Result<(), DbError> {
    let extra_plan = SchemaBuilder::new()
        .create_table("tags", |t| {
            t.id();
            t.string("name").unique();
        })
        .build();
    extra_plan.execute_on_pool(pool).await?;
    println!("created `tags`: {}", pool.schema().has_table("tags").await?);

    if let Some(down) = extra_plan.to_down_plan() {
        down.execute_on_pool(pool).await?;
    }
    println!(
        "rolled back `tags`: exists={}",
        pool.schema().has_table("tags").await?
    );
    Ok(())
}
