//! Live SQLite portable DDL safety regression tests.
use neotales_dbapi::query::prelude::col;
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{ErrorKind, Pool, QueryOptions, RowLimit, TxOptions};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};

async fn pool() -> SqlitePoolProvider {
    SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
        .await
        .unwrap()
}
async fn exec(pool: &SqlitePoolProvider, sql: &str) {
    pool.execute_async(sql, QueryOptions::new()).await.unwrap();
}
async fn scalar(pool: &SqlitePoolProvider, sql: &str) -> i64 {
    pool.fetch_all_async(sql, QueryOptions::new().limit(RowLimit::DEFAULT))
        .await
        .unwrap()[0]
        .get::<i64>("n")
        .unwrap()
}
async fn catalog(pool: &SqlitePoolProvider) -> String {
    pool.fetch_all_async("select group_concat(sql, '|') as sql from (select sql from sqlite_master where sql is not null order by name)", QueryOptions::new().limit(RowLimit::DEFAULT))
        .await.unwrap()[0].get::<String>("sql").unwrap()
}

#[tokio::test]
async fn replace_check_preserves_fk_and_rolls_back_invalid_data() {
    for fk_name in ["rule", "other"] {
        let pool = pool().await;
        exec(&pool, "pragma foreign_keys = on").await;
        exec(&pool, "create table parent (id integer primary key)").await;
        exec(&pool, "insert into parent values (1)").await;
        exec(&pool, &format!("create table child (id integer primary key autoincrement, parent_id integer, value integer, constraint rule check (value > 0), constraint {fk_name} foreign key (parent_id) references parent(id))")).await;
        exec(&pool, "create index child_value on child(value)").await;
        exec(&pool, "insert into child values (10, 1, 5)").await;
        exec(&pool, "insert into child values (50, 1, 5)").await;
        exec(&pool, "delete from child where id = 50").await;
        pool.schema()
            .op(AlterTable::replace_check(
                "child",
                "rule",
                col("value").gt(1),
            ))
            .await
            .unwrap();
        assert_eq!(pool.schema().foreign_keys("child").await.unwrap().len(), 1);
        assert_eq!(
            scalar(&pool, "select count(*) as n from child where value = 5").await,
            1
        );
        let before = catalog(&pool).await;
        assert!(
            pool.schema()
                .op(AlterTable::replace_check(
                    "child",
                    "rule",
                    col("value").gt(9)
                ))
                .await
                .is_err()
        );
        assert_eq!(before, catalog(&pool).await);
        assert_eq!(scalar(&pool, "select count(*) as n from child").await, 1);
        assert_eq!(
            scalar(&pool, "select foreign_keys as n from pragma_foreign_keys").await,
            1
        );
        exec(&pool, "insert into child(parent_id, value) values (1, 6)").await;
        assert_eq!(scalar(&pool, "select max(id) as n from child").await, 51);
        assert!(
            pool.execute_async(
                "insert into child(parent_id, value) values (99, 6)",
                QueryOptions::new()
            )
            .await
            .is_err()
        );
    }
}

#[tokio::test]
async fn check_target_kind_missing_inline_and_ambiguous_are_safe() {
    for definition in [
        "id integer, constraint rule foreign key(id) references parent(id)",
        "id integer constraint rule check (id > 0)",
        "id integer, constraint rule check(id > 0), constraint rule check(id < 10)",
    ] {
        let pool = pool().await;
        exec(&pool, "create table parent(id integer primary key)").await;
        exec(&pool, &format!("create table child ({definition})")).await;
        let before = catalog(&pool).await;
        for alter in [
            AlterTable::drop_check("child", "rule"),
            AlterTable::replace_check("child", "rule", col("id").gt(1)),
        ] {
            assert_eq!(
                pool.schema().op(alter).await.unwrap_err().kind(),
                ErrorKind::Unsupported
            );
            assert_eq!(catalog(&pool).await, before);
        }
    }
}

#[tokio::test]
async fn catalog_program_refusal_preserves_all_state_and_typed_drop_works() {
    let pool = pool().await;
    exec(&pool, "pragma foreign_keys = on").await;
    exec(&pool, "create table parent(id integer primary key)").await;
    exec(&pool, "insert into parent values(1)").await;
    exec(&pool, "create table child(id integer primary key autoincrement, parent_id integer references parent(id), value integer, constraint rule check(value > 0))").await;
    exec(&pool, "create index child_value on child(value)").await;
    exec(&pool, "create table audit(value integer)").await;
    exec(&pool, "insert into child values(100, 1, 5)").await;
    exec(&pool, "delete from child where id = 100").await;
    // Catalog modules are installed explicitly through the trusted API, never ordinary execute.
    pool.schema().op(DialectSql::new().sqlite(DialectBranch::script(
        "create trigger changed after insert on child begin insert into audit values(new.value); insert into audit values(new.value); end"
    ))).await.unwrap();
    exec(&pool, "insert into child values(20, 1, 5)").await;
    let before = catalog(&pool).await;
    assert_eq!(
        pool.schema()
            .op(AlterTable::replace_check(
                "child",
                "rule",
                col("value").gt(1)
            ))
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Unsupported
    );
    assert_eq!(before, catalog(&pool).await);
    assert_eq!(scalar(&pool, "select count(*) as n from child").await, 1);
    assert_eq!(scalar(&pool, "select count(*) as n from audit").await, 2);
    assert_eq!(
        scalar(&pool, "select foreign_keys as n from pragma_foreign_keys").await,
        1
    );
    exec(&pool, "insert into child(parent_id, value) values(1, 6)").await;
    assert_eq!(scalar(&pool, "select max(id) as n from child").await, 101);
    assert_eq!(scalar(&pool, "select count(*) as n from audit").await, 4);
    pool.schema().op(drop_trigger("changed")).await.unwrap();
    exec(&pool, "insert into child(parent_id, value) values(1, 7)").await;
    assert_eq!(scalar(&pool, "select count(*) as n from audit").await, 4);
}

#[tokio::test]
async fn views_and_preexisting_object_ownership() {
    let pool = pool().await;
    pool.schema()
        .op(create_view("v", ViewBody::trusted_sql("select 7")).columns(["n"]))
        .await
        .unwrap();
    assert_eq!(scalar(&pool, "select * from v").await, 7);
    let guarded = create_view("v", ViewBody::trusted_sql("select 9"))
        .columns(["n"])
        .if_not_exists();
    assert!(SchemaOp::from(guarded.clone()).reverse().is_none());
    pool.schema().op(guarded).await.unwrap();
    assert_eq!(scalar(&pool, "select n from v").await, 7);
    pool.schema().drop_view("v").await.unwrap();
    pool.schema()
        .create_view("v", neotales_dbapi::query::Select::new().select_expr(8))
        .await
        .unwrap();
    assert_eq!(scalar(&pool, "select \"8\" as n from v").await, 8);
    pool.schema().drop_view("v").await.unwrap();
    exec(&pool, "create table kept(id integer)").await;
    let guarded = CreateTable::new("kept", |b| {
        b.integer("other");
    })
    .if_not_exists();
    assert!(SchemaOp::from(guarded.clone()).reverse().is_none());
    pool.schema().op(guarded).await.unwrap();
    assert!(pool.schema().has_columns("kept", ["id"]).await.unwrap());
}

#[tokio::test]
async fn caller_transaction_rollback_restores_replaced_check() {
    let pool = pool().await;
    exec(
        &pool,
        "create table t(value integer, constraint rule check(value > 0))",
    )
    .await;
    let mut session = pool.acquire_async().await.unwrap();
    let mut tx = session.begin_async(TxOptions::default()).await.unwrap();
    tx.schema()
        .op(AlterTable::replace_check("t", "rule", col("value").gt(10)))
        .await
        .unwrap();
    tx.rollback_async().await.unwrap();
    drop(session);
    exec(&pool, "insert into t values(1)").await;
}
