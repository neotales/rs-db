//! Exact identity for inferred SQLite primary-key reversals.
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{Dialect, Pool, QueryOptions};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};

#[tokio::test]
async fn named_primary_reverse_and_wrong_kind_refusal() {
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
        .await
        .unwrap();
    pool.execute_async("create table t (id integer)", QueryOptions::new())
        .await
        .unwrap();
    let op = SchemaOp::from(AlterTable::new("t", |b| {
        b.primary("id").name("known_pk");
    }));
    let down = op.reverse().unwrap();
    assert!(op.to_sql(Dialect::Sqlite).is_err());
    assert!(down.to_sql(Dialect::Sqlite).is_err());
    SchemaPlan::new()
        .with(op)
        .execute_on_pool(&pool)
        .await
        .unwrap();
    pool.execute_async("insert into t values (1)", QueryOptions::new())
        .await
        .unwrap();
    assert!(
        pool.execute_async("insert into t values (1)", QueryOptions::new())
            .await
            .is_err()
    );
    SchemaPlan::new()
        .with(down.clone())
        .execute_on_pool(&pool)
        .await
        .unwrap();
    pool.execute_async("insert into t values (1)", QueryOptions::new())
        .await
        .unwrap();

    pool.execute_async(
        "create table other (id integer, constraint known_pk check (id > 0))",
        QueryOptions::new(),
    )
    .await
    .unwrap();
    let other = SchemaOp::from(AlterTable::new("other", |b| {
        b.primary("id").name("known_pk");
    }))
    .reverse()
    .unwrap();
    assert!(
        SchemaPlan::new()
            .with(other)
            .execute_on_pool(&pool)
            .await
            .is_err()
    );
    assert!(
        pool.execute_async("insert into other values (-1)", QueryOptions::new())
            .await
            .is_err()
    );

    pool.execute_async(
        "create table inline_pk (id integer constraint known_pk primary key)",
        QueryOptions::new(),
    )
    .await
    .unwrap();
    let inline_down = SchemaOp::from(AlterTable::new("inline_pk", |b| {
        b.primary("id").name("known_pk");
    }))
    .reverse()
    .unwrap();
    assert!(
        SchemaPlan::new()
            .with(inline_down)
            .execute_on_pool(&pool)
            .await
            .is_err()
    );
}
