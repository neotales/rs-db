//! End-to-end SQLite integration tests for [`neotales_dbapi::query`] executed through [`Pool`].

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use neotales_dbapi::{
    ConstraintKind, DbError, DbType, Dialect, ErrorKind, PolicyPool, Pool, PoolPolicy,
    QueryOptions, Row, RowLimit, TxOptions, Value,
    blocking::BlockingPool,
    query::{
        Delete, Expr, Ident, Insert, OrderBy, Select, SelectItem, TableRef, Update, prelude::*,
    },
    with_transaction,
};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};
use tempfile::tempdir;

fn limit(rows: usize) -> RowLimit {
    RowLimit::new(rows, 64 * 1024).expect("valid row limit")
}

async fn setup_schema(pool: &SqlitePoolProvider) {
    pool.execute_async(
        "CREATE TABLE users (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            nick TEXT,
            active INTEGER NOT NULL
        )",
        QueryOptions::new(),
    )
    .await
    .expect("create users");
    pool.execute_async(
        "CREATE TABLE profiles (
            user_id INTEGER PRIMARY KEY,
            bio TEXT
        )",
        QueryOptions::new(),
    )
    .await
    .expect("create profiles");
}

async fn seed_users_and_profiles(pool: &SqlitePoolProvider) {
    setup_schema(pool).await;

    let user_cols = || {
        vec![
            Ident::new("id").expect("col"),
            Ident::new("name").expect("col"),
            Ident::new("nick").expect("col"),
            Ident::new("active").expect("col"),
        ]
    };

    let ins_alice = Insert::into(TableRef::new("users").expect("table"))
        .columns(user_cols())
        .values_row(vec![
            Expr::val(1_i64),
            Expr::val("Alice Smith"),
            Expr::val("ali"),
            Expr::val(1_i64),
        ])
        .expect("row")
        .returning(vec![SelectItem::Expr {
            expr: Expr::column("id").expect("col"),
            alias: None,
        }]);
    let returned = pool
        .fetch_one_query_async(&ins_alice, limit(4))
        .await
        .expect("insert returning");
    assert_eq!(returned.read_at::<i64>(0).expect("id"), 1);

    let ins_others = Insert::into(TableRef::new("users").expect("table"))
        .columns(user_cols())
        .values_row(vec![
            Expr::val(2_i64),
            Expr::val("Bob Jones"),
            Expr::val(Value::Null(DbType::Untyped)),
            Expr::val(1_i64),
        ])
        .expect("row 2")
        .values_row(vec![
            Expr::val(3_i64),
            Expr::val("alice cooper"),
            Expr::val("coop"),
            Expr::val(0_i64),
        ])
        .expect("row 3");
    assert_eq!(
        pool.execute_query_async(&ins_others)
            .await
            .expect("insert two rows"),
        2
    );

    let upsert_alice = Insert::into(TableRef::new("users").expect("table"))
        .columns(user_cols())
        .values_row(vec![
            Expr::val(1_i64),
            Expr::val("Alice Smith"),
            Expr::val("alice_s"),
            Expr::val(1_i64),
        ])
        .expect("row")
        .on_conflict_do_update(
            vec![Ident::new("id").expect("col")],
            vec![(
                Ident::new("nick").expect("col"),
                Expr::qualified_column("excluded", "nick").expect("col"),
            )],
        )
        .returning(vec![SelectItem::Expr {
            expr: Expr::column("nick").expect("col"),
            alias: None,
        }]);
    let upserted = pool
        .fetch_one_query_async(&upsert_alice, limit(4))
        .await
        .expect("upsert returning");
    assert_eq!(upserted.read_at::<String>(0).expect("nick"), "alice_s");

    let ins_profile = Insert::into(TableRef::new("profiles").expect("table"))
        .columns(vec![
            Ident::new("user_id").expect("col"),
            Ident::new("bio").expect("col"),
        ])
        .values_row(vec![Expr::val(1_i64), Expr::val("Maintainer")])
        .expect("profile");
    pool.execute_query_async(&ins_profile)
        .await
        .expect("insert profile");
}

async fn verify_select_join_and_ilike(pool: &SqlitePoolProvider) {
    let select_all = Select::new()
        .select_item(SelectItem::Expr {
            expr: Expr::qualified_column("u", "id").expect("col"),
            alias: None,
        })
        .select_item(SelectItem::Expr {
            expr: Expr::qualified_column("u", "nick").expect("col"),
            alias: None,
        })
        .select_item(SelectItem::Expr {
            expr: Expr::qualified_column("p", "bio").expect("col"),
            alias: None,
        })
        .from(TableRef::new("users").expect("t").alias("u").expect("a"))
        .left_join(
            TableRef::new("profiles").expect("t").alias("p").expect("a"),
            Expr::qualified_column("p", "user_id")
                .expect("col")
                .eq(Expr::qualified_column("u", "id").expect("col")),
        )
        .where_expr(
            Expr::qualified_column("u", "active")
                .expect("col")
                .eq(Expr::val(1_i64)),
        )
        .order_by(OrderBy::asc(Expr::qualified_column("u", "nick").expect("col")).nulls_last())
        .limit(2)
        .offset(0);
    let rows = pool
        .fetch_all_query_async(&select_all, limit(8))
        .await
        .expect("fetch_all");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].read_at::<i64>(0).expect("id"), 1);
    assert_eq!(
        rows[0]
            .read_at::<Option<String>>(1)
            .expect("nick")
            .as_deref(),
        Some("alice_s")
    );
    assert_eq!(
        rows[0]
            .read_at::<Option<String>>(2)
            .expect("bio")
            .as_deref(),
        Some("Maintainer")
    );
    assert_eq!(rows[1].read_at::<i64>(0).expect("id"), 2);
    assert_eq!(rows[1].read_at::<Option<String>>(1).expect("nick"), None);
    assert_eq!(rows[1].read_at::<Option<String>>(2).expect("bio"), None);

    let ilike_query = Select::new()
        .select_col("id")
        .expect("col")
        .from(TableRef::new("users").expect("t"))
        .where_expr(
            Expr::column("name")
                .expect("col")
                .ilike(Expr::val("ALICE COOPER")),
        )
        .order_by(OrderBy::asc(Expr::column("id").expect("col")))
        .limit(1)
        .offset(0);
    let first = pool
        .fetch_first_query_async(&ilike_query, limit(4))
        .await
        .expect("fetch_first")
        .expect("row present");
    assert_eq!(first.read_at::<i64>(0).expect("id"), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_builder_crud_upsert_join_and_pool_helpers_work_against_sqlite() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("query_builder.db");
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(&db_path))
        .await
        .expect("connect sqlite");
    assert_eq!(pool.dialect(), Some(Dialect::Sqlite));

    seed_users_and_profiles(&pool).await;
    verify_select_join_and_ilike(&pool).await;

    let upd = Update::table(TableRef::new("users").expect("t"))
        .set(Ident::new("active").expect("col"), Expr::val(1_i64))
        .where_expr(Expr::column("id").expect("col").eq(Expr::val(3_i64)));
    assert_eq!(pool.execute_query_async(&upd).await.expect("update"), 1);

    let del = Delete::from(TableRef::new("users").expect("t"))
        .where_expr(Expr::column("id").expect("col").eq(Expr::val(2_i64)));
    assert_eq!(pool.execute_query_async(&del).await.expect("delete"), 1);

    let remaining = pool
        .fetch_all_query_async(
            &Select::new()
                .select_col("id")
                .expect("col")
                .from(TableRef::new("users").expect("t"))
                .order_by(OrderBy::asc(Expr::column("id").expect("col"))),
            limit(8),
        )
        .await
        .expect("remaining");
    let ids: Vec<i64> = remaining
        .iter()
        .map(|row| row.read_at::<i64>(0).expect("id"))
        .collect();
    assert_eq!(ids, vec![1, 3]);

    pool.close();
    pool.wait_for_cleanup_async().await.expect("cleanup");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ergonomic_prelude_runners_transactions_decode_and_policy_forwarding() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("ergonomic_query_builder.db");
    let raw_pool = SqlitePoolProvider::connect(SqliteConfig::new(&db_path))
        .await
        .expect("connect sqlite");
    setup_schema(&raw_pool).await;

    let events = Arc::new(AtomicUsize::new(0));
    let events_hook = Arc::clone(&events);
    let pool_policy = PoolPolicy {
        telemetry_enabled: true,
        observer: Some(Arc::new(move |_| {
            events_hook.fetch_add(1, Ordering::Relaxed);
        })),
        ..Default::default()
    };
    let policy = PolicyPool::new(raw_pool, pool_policy);
    assert_eq!(policy.dialect(), Some(Dialect::Sqlite));

    // Fluent Insert with tuple values, .on_conflict().do_update_excluded(), and .query(&q) runner
    let ins = Insert::into(tbl!("users"))
        .columns(["id", "name", "nick", "active"])
        .values((1_i64, "Ada", Some("ada_l"), 1_i64))
        .values((2_i64, "Grace", Option::<String>::None, 1_i64))
        .on_conflict(["id"])
        .do_update_excluded(["nick"]);
    // Verify .timeout(...) is forwarded through PolicyPool and fails closed on SQLite (Unsupported)
    let timeout_err = policy
        .query(&ins)
        .timeout(Duration::from_secs(5))
        .execute()
        .await
        .expect_err("sqlite rejects per-statement timeout");
    assert_eq!(timeout_err.kind(), neotales_dbapi::ErrorKind::Unsupported);

    assert_eq!(policy.query(&ins).execute().await.expect("insert two"), 2);

    // Upsert update using fluent .on_conflict().do_update_excluded()
    let upsert = Insert::into("users")
        .columns(["id", "name", "nick", "active"])
        .values((1_i64, "Ada", "lovelace", 1_i64))
        .on_conflict(["id"])
        .do_update_excluded(["nick"])
        .returning(["nick"]);
    let updated_nick: String = policy
        .query(&upsert)
        .limit(limit(2))
        .scalar_as::<String>()
        .await
        .expect("upsert scalar_as");
    assert_eq!(updated_nick, "lovelace");

    // Interactive transaction via `with_transaction` + `tx.query(&q)` + session dialect forwarding
    let mut session = policy.acquire_async().await.expect("acquire session");
    assert_eq!(session.dialect(), Some(Dialect::Sqlite));

    let moved_ins = Insert::into("profiles")
        .columns(["user_id", "bio"])
        .values((1_i64, "Computing pioneer"));
    let count = with_transaction(session.as_mut(), TxOptions::default(), move |tx| {
        Box::pin(async move {
            assert_eq!(tx.dialect(), Some(Dialect::Sqlite));
            tx.query(&moved_ins).execute().await?;
            tx.query(&Select::new().select(count_all()).from("profiles"))
                .scalar_as::<i64>()
                .await
        })
    })
    .await
    .expect("with_transaction commit");
    assert_eq!(count, 1);
    drop(session);

    // Pool query inheriting defaults().limit and Row::decode::<(i64, Option<String>)>
    let select = Select::new()
        .select((col!("id"), col!("nick")))
        .from(tbl!("users"))
        .filter(all((col!("active").eq(1_i64), col!("id").ge(1_i64))))
        .order_by(col!("id").asc());
    let rows = policy
        .query(&select)
        .replay_safe()
        .all()
        .await
        .expect("policy query all");
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0].decode::<(i64, Option<String>)>().expect("decode 0"),
        (1, Some("lovelace".to_owned()))
    );
    assert_eq!(
        rows[1].decode::<(i64, Option<String>)>().expect("decode 1"),
        (2, None)
    );
    assert!(
        events.load(Ordering::Relaxed) >= 4,
        "PolicyPool observer must record executed queries routed via .query(&q)"
    );

    policy.close();
    policy.wait_for_cleanup_async().await.expect("cleanup");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn human_friendly_direct_fluent_builders_across_pool_session_and_tx() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("fluent_phase1.db");
    let raw_pool = SqlitePoolProvider::connect(SqliteConfig::new(&db_path))
        .await
        .expect("connect sqlite");
    setup_schema(&raw_pool).await;
    let pool = PolicyPool::new(raw_pool, PoolPolicy::default());

    // 1. Single-row named insert omitting `id` (auto-generated by SQLite) + returning scalar_as
    let ada_id: i64 = pool
        .insert_into("users")
        .set("name", "Ada")
        .set_opt("nick", Some("ada_l"))
        .set("active", true)
        .returning("id")
        .scalar_as()
        .await
        .expect("insert Ada with auto id");
    assert!(ada_id >= 1);

    // 2. Bulk upsert with `row!`, bare `null`, out-of-order columns, and `.all_as()`
    let upserted: Vec<(i64, Option<String>)> = pool
        .insert_into("users")
        .rows([
            row! { id: ada_id, name: "Ada", nick: "lovelace", active: true },
            row! { active: true, nick: null, name: "Grace", id: ada_id + 1 },
        ])
        .upsert(["id"], ["nick"])
        .returning(["id", "nick"])
        .all_as()
        .await
        .expect("bulk upsert returning all_as");
    assert_eq!(
        upserted,
        vec![(ada_id, Some("lovelace".to_owned())), (ada_id + 1, None)]
    );

    // 3. Direct fluent SELECT with where_* shortcuts, order_desc, limit, and typed decode
    let found: Vec<(i64, String, Option<String>)> = pool
        .from("users")
        .select(["id", "name", "nick"])
        .where_eq("active", true)
        .where_ilike("name", "%a%")
        .where_eq_opt("nick", Option::<&str>::None)
        .order_desc("id")
        .limit(10)
        .row_limit(limit(10))
        .all_as()
        .await
        .expect("fluent select all_as");
    assert_eq!(
        found,
        vec![
            (ada_id + 1, "Grace".to_owned(), None),
            (ada_id, "Ada".to_owned(), Some("lovelace".to_owned())),
        ]
    );

    // 4. `.exists()` and `.count()` helpers + fail-closed `.count()` with explicit select
    assert!(
        pool.from("users")
            .where_eq("name", "Ada")
            .exists()
            .await
            .expect("exists true")
    );
    assert!(
        !pool
            .from("users")
            .where_eq("name", "Nobody")
            .exists()
            .await
            .expect("exists false")
    );
    assert_eq!(
        pool.from("users")
            .where_eq("active", true)
            .count()
            .await
            .expect("count active"),
        2
    );
    let bad_count = pool
        .from("users")
        .select("id")
        .count()
        .await
        .expect_err("count with explicit select must fail closed");
    assert_eq!(bad_count.kind(), neotales_dbapi::ErrorKind::InvalidArgument);

    // 5. Partial PATCH update via `.set_opt(...)`, `.set_null(...)`, and `.one_as()`
    let patched: (i64, String, Option<String>) = pool
        .update("users")
        .set_opt("name", Option::<&str>::None)
        .set_opt("nick", Some("countess"))
        .where_eq("id", ada_id)
        .returning(["id", "name", "nick"])
        .one_as()
        .await
        .expect("partial update one_as");
    assert_eq!(
        patched,
        (ada_id, "Ada".to_owned(), Some("countess".to_owned()))
    );

    pool.update("users")
        .set_null("nick")
        .where_eq("id", ada_id)
        .execute()
        .await
        .expect("clear nick to NULL");
    let cleared: Option<(i64, Option<String>)> = pool
        .from("users")
        .select(["id", "nick"])
        .where_eq("id", ada_id)
        .first_as()
        .await
        .expect("first_as after set_null");
    assert_eq!(cleared, Some((ada_id, None)));

    // 6. Session + interactive transaction direct fluent builders
    let mut session = pool.acquire_async().await.expect("acquire session");
    let grace_count: i64 = session
        .from("users")
        .where_eq("name", "Grace")
        .count()
        .await
        .expect("session fluent count");
    assert_eq!(grace_count, 1);

    let inserted_in_tx = with_transaction(session.as_mut(), TxOptions::default(), |tx| {
        Box::pin(async move {
            tx.insert_into("profiles")
                .set("user_id", ada_id)
                .set("bio", "First programmer")
                .execute()
                .await?;
            tx.from("profiles")
                .where_eq("user_id", ada_id)
                .exists()
                .await
        })
    })
    .await
    .expect("tx fluent builders");
    assert!(inserted_in_tx);
    drop(session);

    // 7. Runner decode helpers on Tier 1 AST (`pool.query(&select).first_as()` / `.exists()`)
    let ast_select = Select::from_table("users")
        .select(["id", "name"])
        .where_eq("id", ada_id);
    assert!(
        pool.query(&ast_select)
            .exists()
            .await
            .expect("runner exists")
    );
    assert_eq!(
        pool.query(&ast_select)
            .one_as::<(i64, String)>()
            .await
            .expect("runner one_as"),
        (ada_id, "Ada".to_owned())
    );

    // 8. Delete with safety guard + redacted Debug on fluent builders
    let secret_builder = pool
        .from("users")
        .select("id")
        .where_eq("name", "super-secret-name");
    assert!(!format!("{secret_builder:?}").contains("super-secret-name"));
    let rendered = secret_builder.render().expect("render on builder");
    assert!(rendered.sql().contains("SELECT \"id\" FROM \"users\""));

    let unfiltered_err = pool
        .delete_from("users")
        .execute()
        .await
        .expect_err("unfiltered delete must fail closed");
    assert_eq!(
        unfiltered_err.reason(),
        Some(neotales_dbapi::InvalidArgumentReason::MissingWhereClause)
    );
    assert_eq!(
        pool.delete_from("users")
            .where_eq("id", ada_id + 1)
            .execute()
            .await
            .expect("delete Grace"),
        1
    );

    pool.close();
    pool.wait_for_cleanup_async().await.expect("cleanup");
}

async fn setup_p0_accounts_schema(pool: &SqlitePoolProvider) {
    let mut session = pool.acquire_async().await.expect("acquire");
    session
        .execute_trusted_script_async(
            "CREATE TABLE accounts (
                id INTEGER PRIMARY KEY,
                email TEXT NOT NULL UNIQUE,
                balance INTEGER NOT NULL CHECK (balance >= 0)
            );
            CREATE TABLE orders (
                id INTEGER PRIMARY KEY,
                account_id INTEGER NOT NULL REFERENCES accounts(id)
            );",
            QueryOptions::new(),
        )
        .await
        .expect("create schema");
}

#[tokio::test]
async fn sqlite_constraint_kinds_roundtrip() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("p0_constraints.sqlite");
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(&db_path))
        .await
        .expect("connect sqlite");
    setup_p0_accounts_schema(&pool).await;

    pool.insert_into("accounts")
        .set("id", 1_i64)
        .set("email", "ada@example.com")
        .set("balance", 100_i64)
        .execute()
        .await
        .expect("seed ada");

    let unique_err = pool
        .insert_into("accounts")
        .set("id", 2_i64)
        .set("email", "ada@example.com")
        .set("balance", 50_i64)
        .execute()
        .await
        .unwrap_err();
    assert_eq!(unique_err.kind(), ErrorKind::Constraint);
    assert_eq!(unique_err.constraint_kind(), Some(ConstraintKind::Unique));

    let fk_err = pool
        .insert_into("orders")
        .set("id", 10_i64)
        .set("account_id", 999_i64)
        .execute()
        .await
        .unwrap_err();
    assert_eq!(fk_err.constraint_kind(), Some(ConstraintKind::ForeignKey));

    let not_null_err = pool
        .insert_into("accounts")
        .set("id", 3_i64)
        .set("balance", 10_i64)
        .execute()
        .await
        .unwrap_err();
    assert_eq!(
        not_null_err.constraint_kind(),
        Some(ConstraintKind::NotNull)
    );

    let check_err = pool
        .insert_into("accounts")
        .set("id", 4_i64)
        .set("email", "bad@example.com")
        .set("balance", -5_i64)
        .execute()
        .await
        .unwrap_err();
    assert_eq!(check_err.constraint_kind(), Some(ConstraintKind::Check));

    pool.close();
    pool.wait_for_cleanup_async().await.expect("cleanup");
}

#[tokio::test]
async fn sqlite_async_and_blocking_savepoints_and_operators() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("p0_savepoints.sqlite");
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(&db_path))
        .await
        .expect("connect sqlite");
    setup_p0_accounts_schema(&pool).await;
    pool.insert_into("accounts")
        .set("id", 1_i64)
        .set("email", "ada@example.com")
        .set("balance", 100_i64)
        .execute()
        .await
        .expect("seed ada");

    pool.transaction(TxOptions::default(), async |tx| {
        tx.insert_into("accounts")
            .set("id", 2_i64)
            .set("email", "grace@example.com")
            .set("balance", 200_i64)
            .execute()
            .await?;

        let app_err: Result<(), DbError> = tx
            .with_savepoint("sp_app", async |tx| {
                tx.update("accounts")
                    .set("balance", 999_i64)
                    .where_eq("id", 2_i64)
                    .execute()
                    .await?;
                Err(DbError::new(ErrorKind::InvalidArgument))
            })
            .await;
        assert!(app_err.is_err());

        let constraint_err = tx
            .with_savepoint("sp_constraint", async |tx| {
                tx.update("accounts")
                    .set("balance", 500_i64)
                    .where_eq("id", 2_i64)
                    .execute()
                    .await?;
                tx.insert_into("accounts")
                    .set("id", 5_i64)
                    .set("email", "ada@example.com")
                    .set("balance", 10_i64)
                    .execute()
                    .await
            })
            .await
            .unwrap_err();
        assert_eq!(
            constraint_err.constraint_kind(),
            Some(ConstraintKind::Unique)
        );

        tx.with_savepoint("sp_outer", async |tx| {
            tx.update("accounts")
                .set("balance", 250_i64)
                .where_eq("id", 2_i64)
                .execute()
                .await?;
            tx.with_savepoint("sp_inner", async |tx| {
                tx.insert_into("orders")
                    .set("id", 1_i64)
                    .set("account_id", 2_i64)
                    .execute()
                    .await
            })
            .await?;
            Ok(())
        })
        .await?;

        let empty_sp = tx.savepoint_async("").await.unwrap_err();
        assert_eq!(empty_sp.kind(), ErrorKind::InvalidArgument);
        let nul_sp = tx.savepoint_async("bad\0sp").await.unwrap_err();
        assert_eq!(nul_sp.kind(), ErrorKind::InvalidArgument);
        Ok(())
    })
    .await
    .expect("transaction with savepoints");

    let q = Select::from_table("accounts")
        .select(["id", "email", "balance"])
        .where_expr(col("id").eq(2_i64) & (col("balance").gt(200_i64) | !col("email").is_null()))
        .order_asc("id");
    let rows = pool.query(&q).all().await.expect("fetch rows");
    let decoded = Row::decode_all::<(i64, String, i64)>(&rows).expect("Row::decode_all");
    assert_eq!(decoded, vec![(2, "grace@example.com".to_owned(), 250)]);

    pool.close();
    pool.wait_for_cleanup_async().await.expect("cleanup");
}

#[tokio::test]
async fn sqlite_blocking_savepoints_and_sync_decode() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("p0_blocking_savepoints.sqlite");
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(&db_path))
        .await
        .expect("connect sqlite");
    setup_p0_accounts_schema(&pool).await;
    pool.insert_into("accounts")
        .set("id", 1_i64)
        .set("email", "ada@example.com")
        .set("balance", 100_i64)
        .execute()
        .await
        .expect("seed ada");
    pool.close();
    pool.wait_for_cleanup_async().await.expect("cleanup");

    let blocking_provider =
        SqlitePoolProvider::connect_sync(SqliteConfig::new(&db_path)).expect("connect sync sqlite");
    tokio::task::spawn_blocking(move || {
        use neotales_dbapi::sync::PoolQueryExt as _;
        let blocking = BlockingPool::new(blocking_provider);
        blocking
            .transaction(TxOptions::default(), |tx| {
                let _: Result<(), DbError> = tx.with_savepoint("sp_sync", |tx| {
                    let q = Update::table("accounts")
                        .set("balance", 1_i64)
                        .where_eq("id", 1_i64);
                    tx.query(&q).execute()?;
                    Err(DbError::new(ErrorKind::InvalidArgument))
                });
                Ok(())
            })
            .expect("blocking savepoint");

        let q = Select::from_table("accounts")
            .select(["id", "balance"])
            .order_asc("id");
        let list = blocking
            .query(&q)
            .all_as::<(i64, i64)>()
            .expect("sync all_as");
        assert_eq!(list, vec![(1, 100)]);
    })
    .await
    .expect("spawn_blocking");
}

#[tokio::test]
async fn sqlite_macros_table_from_row_and_sql_work_end_to_end() {
    #[derive(Debug, PartialEq, neotales_dbapi::FromRow, neotales_dbapi::Table)]
    #[db(table = "macro_users")]
    struct MacroUser {
        #[db(primary_key)]
        id: i64,
        #[db(rename = "full_name")]
        name: String,
        #[db(default)]
        role: String,
    }

    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("p1_macros.sqlite");
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(&db_path))
        .await
        .expect("connect sqlite");
    {
        let mut session = pool.acquire_async().await.expect("acquire");
        session
            .execute_async(
                "CREATE TABLE macro_users (id INTEGER PRIMARY KEY, full_name TEXT NOT NULL)",
                QueryOptions::new(),
            )
            .await
            .expect("create table");
    }

    let insert = Insert::into(MacroUser::table())
        .columns(["id", MacroUser::name.column_name()])
        .values([Expr::val(1_i64), Expr::val("Ada Lovelace")])
        .values([Expr::val(2_i64), Expr::val("Grace Hopper")]);
    pool.query(&insert).execute().await.expect("insert users");

    let target_ids = [1_i64, 2_i64];
    let q = neotales_dbapi::sql!(
        "SELECT id, full_name FROM macro_users WHERE id IN ({...target_ids}) ORDER BY id"
    );
    let rows = pool
        .query(&q)
        .all_as::<MacroUser>()
        .await
        .expect("query via sql! + FromRow");
    assert_eq!(
        rows,
        vec![
            MacroUser {
                id: 1,
                name: "Ada Lovelace".to_owned(),
                role: String::new(),
            },
            MacroUser {
                id: 2,
                name: "Grace Hopper".to_owned(),
                role: String::new(),
            },
        ]
    );

    let typed_q = Select::from_table(MacroUser::table())
        .select((MacroUser::id, MacroUser::name))
        .where_expr(MacroUser::id.eq(1) & MacroUser::name.like("%Ada%"));
    let ada = pool
        .query(&typed_q)
        .one_as::<MacroUser>()
        .await
        .expect("typed table query");
    assert_eq!(ada.name, "Ada Lovelace");

    pool.close();
    pool.wait_for_cleanup_async().await.expect("cleanup");
}

#[tokio::test]
async fn sqlite_rich_typed_values_round_trip() {
    use neotales_dbapi::{
        DbDate, DbDecimal, DbJson, DbTimestamp, DbTimestampTz, DbUuid, FromRow, Table,
    };

    #[derive(Debug, PartialEq, FromRow, Table)]
    #[db(table = "rich_items")]
    struct RichItem {
        id: DbUuid,
        born: DbDate,
        created: DbTimestamp,
        updated: DbTimestampTz,
        amount: DbDecimal,
        meta: DbJson,
        opt_date: Option<DbDate>,
    }

    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("p2_rich.sqlite");
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(&db_path))
        .await
        .expect("connect sqlite");
    {
        let mut session = pool.acquire_async().await.expect("acquire");
        session
            .execute_async(
                "CREATE TABLE rich_items (
                    id UUID PRIMARY KEY,
                    born DATE NOT NULL,
                    created TIMESTAMP NOT NULL,
                    updated TIMESTAMPTZ NOT NULL,
                    amount DECIMAL(18, 4) NOT NULL,
                    meta JSON NOT NULL,
                    opt_date DATE
                )",
                QueryOptions::new(),
            )
            .await
            .expect("create rich_items");
    }

    let item_id = DbUuid::parse("01234567-89ab-cdef-0123-456789abcdef").unwrap();
    let born = DbDate::parse("2024-02-29").unwrap();
    let created = DbTimestamp::parse("2024-02-29T12:34:56.789").unwrap();
    let updated = DbTimestampTz::parse("2024-02-29T14:34:56.789+02:00").unwrap();
    let amount = DbDecimal::new("12345.6789").unwrap();
    let meta = DbJson::new(r#"{"kind":"event","count":3}"#).unwrap();

    let ins = Insert::into(RichItem::table())
        .columns(RichItem::columns().iter().copied())
        .values([
            Expr::val(item_id),
            Expr::val(born),
            Expr::val(created),
            Expr::val(updated),
            Expr::val(amount.clone()),
            Expr::val(meta.clone()),
            Expr::typed_null(DbType::Date),
        ]);
    pool.query(&ins).execute().await.expect("insert rich item");

    let q = Select::from_table(RichItem::table())
        .select_all()
        .where_expr(RichItem::id.eq(item_id));
    let fetched = pool.query(&q).one_as::<RichItem>().await.expect("fetch");
    assert_eq!(
        fetched,
        RichItem {
            id: item_id,
            born,
            created,
            updated,
            amount,
            meta,
            opt_date: None,
        }
    );

    // Null cell must retain declared DATE DbType
    let raw_row = pool.query(&q).one().await.expect("raw row");
    assert_eq!(raw_row.values()[6], Value::Null(DbType::Date));

    pool.close();
    pool.wait_for_cleanup_async().await.expect("cleanup");
}
