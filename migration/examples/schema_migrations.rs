//! Driver-free example compiling portable Rust `SchemaMigrations` for PostgreSQL and SQLite.
//!
//! Run with:
//!
//! ```sh
//! cargo run -p neotales-migration --example schema_migrations
//! ```

use neotales_dbapi::query::prelude::col;
use neotales_migration::Dialect;
use neotales_migration::schema::SchemaMigrations;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let portable = SchemaMigrations::new()
        .migration(1, "create_users", |b| {
            b.create_table("users", |t| {
                t.id();
                t.string("email").unique();
                t.integer("credits")
                    .default(0)
                    .check("credits_nonneg", col("credits").ge(0));
                t.timestamps();
            })
        })
        .migration(2, "add_user_handle_index", |b| {
            b.alter_table("users", |t| {
                t.rename_column("email", "contact_email");
            })
        });

    for dialect in [Dialect::PostgreSql, Dialect::Sqlite] {
        let compiled = portable.compile(dialect)?;
        let state = compiled.validate_state(Vec::new(), "schema-v1".to_owned(), None)?;
        let up = compiled.plan_up(&state, "schema-v1")?;

        println!("=== {:?} up ({} steps) ===", dialect, up.len());
        for step in &up {
            println!("-- v{}\n{}", step.version, step.sql);
        }
    }

    Ok(())
}
