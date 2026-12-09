//! Live PostgreSQL integration coverage for [`neotales_dbapi::schema`].
//!
//! Requires Docker. Marked `#[ignore]` so `cargo test` stays fixture-free.

use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    process::Command,
    time::Duration,
};

use neotales_dbapi::query::prelude::*;
use neotales_dbapi::query::{Select, SelectItem, TableRef};
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{Pool, QueryOptions, RowLimit};
use neotales_dbapi_postgres::{Config, PoolOptions, PostgresPool, Profile};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{WaitFor, wait::LogWaitStrategy},
    runners::AsyncRunner,
};

const IMAGE: &str = "postgres";
const TAG: &str =
    "17-alpine@sha256:d3244e8ce3f165ee3c93d9c4a4b1d0fe48b3a89e2287b717fdcbbde92d405065";
const READY: &str = "database system is ready to accept connections";

fn disposable_password() -> String {
    use std::fmt::Write as _;
    let mut bytes = [0u8; 24];
    getrandom::fill(&mut bytes).expect("OS cryptographic random");
    let mut password = String::with_capacity(4 + bytes.len() * 2);
    password.push_str("Nt-");
    for byte in bytes {
        write!(&mut password, "{byte:02x}").expect("write");
    }
    password
}

async fn start_postgres(password: &str) -> ContainerAsync<GenericImage> {
    GenericImage::new(IMAGE, TAG)
        .with_wait_for(WaitFor::log(
            LogWaitStrategy::stdout_or_stderr(READY).with_times(2),
        ))
        .with_env_var("POSTGRES_PASSWORD", password)
        .with_env_var("POSTGRES_USER", "postgres")
        .with_env_var("POSTGRES_DB", "postgres")
        .with_host_config_modifier(|host_config| {
            host_config.publish_all_ports = Some(false);
            host_config.port_bindings = Some(HashMap::new());
        })
        .with_startup_timeout(Duration::from_secs(120))
        .start()
        .await
        .expect("PostgreSQL container")
}

fn assert_no_published_ports(container: &ContainerAsync<GenericImage>) {
    let inspect = Command::new("docker")
        .args([
            "inspect",
            "--format",
            "{{.HostConfig.PublishAllPorts}}|{{json .HostConfig.PortBindings}}",
            container.id(),
        ])
        .output()
        .expect("docker inspect");
    assert!(inspect.status.success());
    assert_eq!(String::from_utf8_lossy(&inspect.stdout).trim(), "false|{}");
}

async fn loopback_proxy(target: SocketAddr) -> u16 {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("loopback listener");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        loop {
            let Ok((mut inbound, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                if let Ok(mut outbound) = tokio::net::TcpStream::connect(target).await {
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });
    port
}

async fn connect(port: u16, password: &str) -> PostgresPool {
    let profile = Profile::normal(Duration::from_secs(5), Duration::from_millis(100)).unwrap();
    let policy = PoolOptions::new(8, profile, Duration::from_secs(60)).unwrap();
    for _ in 0..60 {
        let mut config = Config::new();
        config
            .host("127.0.0.1")
            .port(port)
            .user("postgres")
            .dbname("postgres")
            .password(password);
        if let Ok(pool) = PostgresPool::loopback_plaintext_for_tests(config, policy)
            && pool.acquire_async().await.is_ok()
        {
            return pool;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("disposable PostgreSQL did not accept connections");
}

async fn verify_create_and_introspect(pool: &PostgresPool) {
    pool.schema()
        .create_schema_if_not_exists("app")
        .await
        .expect("create schema app");

    pool.schema()
        .create_if_not_exists("authors", |t| {
            t.id();
            t.uuid("external_id").unique();
            t.string("email");
            t.enumeration("role", ["reader", "editor"])
                .default("reader");
            t.timestamps_tz();
            t.timestamp_tz("deleted_at").nullable();
            t.unique(["email"])
                .name("authors_active_email_uniq")
                .where_expr(col("deleted_at").is_null());
        })
        .await
        .expect("create authors");

    pool.schema()
        .create_if_not_exists("posts", |t| {
            t.id();
            t.foreign_id("author_id").constrained().cascade_on_delete();
            t.string("title").length(120);
            t.jsonb("meta").nullable();
            t.integer("votes")
                .default(0)
                .check("posts_votes_nonneg", col("votes").ge(0));
            t.timestamps_tz();
            t.index(["author_id"]).include(["title"]);
        })
        .await
        .expect("create posts");

    pool.schema()
        .create_if_not_exists("app.audit", |t| {
            t.id();
            t.string("action");
        })
        .await
        .expect("create app.audit");

    let tables = pool.schema().tables().await.expect("tables");
    assert!(tables.iter().any(|t| t.name == "authors"));
    assert!(tables.iter().any(|t| t.name == "posts"));
    assert!(
        pool.schema()
            .has_table("app.audit")
            .await
            .expect("has app.audit")
    );
    assert!(
        pool.schema()
            .has_columns("posts", ["id", "author_id", "title", "meta", "votes"])
            .await
            .expect("has_columns")
    );
    assert!(
        pool.schema()
            .has_unique("authors", "authors_active_email_uniq")
            .await
            .expect("has_unique")
    );
    assert!(
        pool.schema()
            .has_index("posts", "posts_author_id_index")
            .await
            .expect("has_index")
    );
    let fks = pool.schema().foreign_keys("posts").await.expect("fks");
    assert_eq!(fks.len(), 1);
    assert_eq!(fks[0].foreign_table, "authors");
}

async fn verify_alter_views_and_truncate(pool: &PostgresPool) {
    pool.schema()
        .alter("posts", |t| {
            t.string("summary").nullable();
            t.string("title").length(200).nullable().change();
            t.rename_column("summary", "excerpt");
            t.rename_index("posts_author_id_index", "idx_posts_author");
            t.drop_check("posts_votes_nonneg");
        })
        .await
        .expect("alter posts");

    assert!(
        pool.schema()
            .has_column("posts", "excerpt")
            .await
            .expect("excerpt")
    );
    assert!(
        pool.schema()
            .has_index("posts", "idx_posts_author")
            .await
            .expect("renamed idx")
    );

    pool.schema()
        .alter("posts", |t| {
            t.drop_column("excerpt");
        })
        .await
        .expect("drop excerpt");
    assert!(
        !pool
            .schema()
            .has_column("posts", "excerpt")
            .await
            .expect("dropped")
    );

    let view_select = Select::new()
        .select_item(SelectItem::Expr {
            expr: col("id"),
            alias: None,
        })
        .select_item(SelectItem::Expr {
            expr: col("title"),
            alias: None,
        })
        .from(TableRef::new("posts").expect("posts"));

    pool.schema()
        .create_view("post_titles", view_select)
        .await
        .expect("create view");
    assert!(
        pool.schema()
            .has_view("post_titles")
            .await
            .expect("has view")
    );
    let views = pool.schema().views().await.expect("views");
    assert!(views.iter().any(|v| v.name == "post_titles"));

    pool.schema()
        .without_foreign_key_constraints(async |tx| {
            tx.execute_async(
                "insert into authors (id, external_id, email) values (10, '00000000-0000-4000-8000-000000000010', 'ada@example.org')",
                QueryOptions::new(),
            )
            .await?;
            tx.execute_async(
                "insert into posts (id, author_id, title) values (1, 10, 'Live PG')",
                QueryOptions::new(),
            )
            .await?;
            Ok(())
        })
        .await
        .expect("fk constraints block");

    let row = pool
        .fetch_one_async(
            "select title from post_titles where id = 1",
            QueryOptions::new().limit(RowLimit::new(1, 1024).unwrap()),
        )
        .await
        .expect("select view");
    assert_eq!(row.read_at::<String>(0).expect("val"), "Live PG");

    pool.schema()
        .drop_view_if_exists("post_titles")
        .await
        .expect("drop view");
    pool.schema()
        .truncate_restart_identity("posts")
        .await
        .expect("truncate posts");
    pool.schema()
        .rename("posts", "articles")
        .await
        .expect("rename posts");
    assert!(pool.schema().has_table("articles").await.expect("articles"));
}

#[tokio::test]
#[ignore = "requires Docker (PostgreSQL 17 container)"]
async fn postgres_schema_builder_live_contract() {
    let password = disposable_password();
    let container = start_postgres(&password).await;
    assert_no_published_ports(&container);
    let ip: IpAddr = container.get_bridge_ip_address().await.expect("bridge ip");
    let proxy_port = loopback_proxy(SocketAddr::new(ip, 5432)).await;
    let pool = connect(proxy_port, &password).await;

    verify_create_and_introspect(&pool).await;
    verify_alter_views_and_truncate(&pool).await;

    let plan = SchemaBuilder::new()
        .create_table("plan_items", |t| {
            t.id();
            t.string("label");
        })
        .rename_table("plan_items", "plan_entries")
        .build();
    plan.execute_on_pool(&pool).await.expect("apply plan");
    assert!(
        pool.schema()
            .has_table("plan_entries")
            .await
            .expect("plan_entries")
    );
    let down = plan.to_down_plan().expect("down plan");
    down.execute_on_pool(&pool).await.expect("down plan exec");
    assert!(
        !pool
            .schema()
            .has_table("plan_items")
            .await
            .expect("plan_items gone")
    );

    pool.close();
}
