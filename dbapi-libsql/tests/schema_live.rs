//! Live libSQL/Turso (`sqld`) integration coverage for [`neotales_dbapi::schema`].
//!
//! Requires Docker and the pinned `libsql-server` image. Marked `#[ignore]` so plain
//! `cargo test` stays fixture-free.

use std::{
    net::{IpAddr, SocketAddr},
    process::Command,
    time::Duration,
};

use neotales_dbapi::query::prelude::*;
use neotales_dbapi::query::{Select, SelectItem, TableRef};
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{ErrorKind, Pool, QueryOptions, RowLimit};
use neotales_dbapi_libsql::{LibsqlConfig, LibsqlPoolProvider};

const IMAGE: &str = "ghcr.io/tursodatabase/libsql-server@sha256:6dd3eb276d9d3604e4a48ac4a999a2e267814732d57d7e94c04ba71482333a67";

struct Container(String);

impl Drop for Container {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", &self.0]).output();
    }
}

fn start_sqld() -> Container {
    let output = Command::new("docker")
        .args([
            "run",
            "--pull",
            "never",
            "--detach",
            "--rm",
            "--network",
            "bridge",
            "--env",
            "SQLD_HTTP_LISTEN_ADDR=0.0.0.0:8080",
            IMAGE,
        ])
        .output()
        .expect("docker run");
    assert!(
        output.status.success(),
        "docker run failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Container(String::from_utf8(output.stdout).unwrap().trim().to_owned())
}

fn bridge_address(container: &Container) -> SocketAddr {
    let output = Command::new("docker")
        .args([
            "inspect",
            "--format",
            "{{with index .NetworkSettings.Networks \"bridge\"}}{{.IPAddress}}{{end}}",
            &container.0,
        ])
        .output()
        .expect("docker inspect");
    assert!(output.status.success());
    let ip: IpAddr = String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse()
        .expect("bridge ip");
    SocketAddr::new(ip, 8080)
}

fn assert_no_published_ports(container: &Container) {
    let inspect = Command::new("docker")
        .args([
            "inspect",
            "--format",
            "{{.HostConfig.PublishAllPorts}}|{{json .HostConfig.PortBindings}}",
            &container.0,
        ])
        .output()
        .expect("docker inspect");
    assert!(inspect.status.success());
    let text = String::from_utf8_lossy(&inspect.stdout).trim().to_owned();
    assert!(
        text == "false|null" || text == "false|{}",
        "container must not publish host ports: {text}"
    );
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

async fn connect(port: u16) -> LibsqlPoolProvider {
    let last = ErrorKind::Connection;
    for _ in 0..30 {
        if let Ok(provider) = LibsqlPoolProvider::connect(
            LibsqlConfig::plaintext_loopback(format!("http://127.0.0.1:{port}"), "")
                .expect("loopback config")
                .max_connections(8)
                .acquire_timeout(Duration::from_secs(5)),
        )
        .await
        {
            return provider;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("disposable sqld did not accept connections: {last:?}");
}

async fn verify_create_seed_and_introspect(pool: &LibsqlPoolProvider) {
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
            .expect("has_columns")
    );
    assert!(
        pool.schema()
            .has_index("posts", "posts_author_id_title_index")
            .await
            .expect("has_index")
    );
    assert!(
        pool.schema()
            .has_unique("posts", "posts_slug_unique")
            .await
            .expect("has_unique")
    );

    let fks = pool.schema().foreign_keys("posts").await.expect("fks");
    assert_eq!(fks.len(), 1);
    assert_eq!(fks[0].foreign_table, "authors");

    pool.insert_into("authors")
        .set("id", 1_i64)
        .set("email", "ada@example.org")
        .set("name", "Ada")
        .execute()
        .await
        .expect("insert author");

    for (id, title, slug) in [(1_i64, "First", "first"), (5_i64, "Fifth", "fifth")] {
        pool.insert_into("posts")
            .set("id", id)
            .set("author_id", 1_i64)
            .set("title", title)
            .set("slug", slug)
            .set("views", 42_i64)
            .execute()
            .await
            .expect("insert post");
    }
}

async fn verify_alter_rebuild_and_views(pool: &LibsqlPoolProvider) {
    // In-place add + rename_index
    pool.schema()
        .alter("posts", |t| {
            t.string("subtitle").nullable();
            t.rename_index("posts_author_id_title_index", "idx_posts_author_title");
        })
        .await
        .expect("in-place alter");
    assert!(
        pool.schema()
            .has_index("posts", "idx_posts_author_title")
            .await
            .expect("renamed index")
    );

    // Transactional rebuild: modify column + rename column + drop covering-indexed column
    pool.schema()
        .alter("posts", |t| {
            t.integer("views").default(1).nullable().change();
            t.rename_column("title", "headline");
            t.drop_column("slug");
        })
        .await
        .expect("rebuild posts");

    assert!(
        pool.schema()
            .has_columns("posts", ["id", "headline", "views", "subtitle"])
            .await
            .expect("rebuilt columns")
    );
    assert!(
        !pool
            .schema()
            .has_index("posts", "posts_slug_unique")
            .await
            .expect("covering unique dropped")
    );

    // Autoincrement sequence preserved across rebuild
    pool.insert_into("posts")
        .set("author_id", 1_i64)
        .set("headline", "Next")
        .execute()
        .await
        .expect("insert post after rebuild");
    let max_id = pool
        .fetch_one_async(
            "select max(id) from posts",
            QueryOptions::new().limit(RowLimit::new(1, 1024).unwrap()),
        )
        .await
        .expect("max id")
        .read_at::<i64>(0)
        .expect("i64");
    assert!(max_id > 5);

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

    pool.schema()
        .drop_view_if_exists("post_headlines")
        .await
        .expect("drop view");
    pool.schema()
        .truncate_restart_identity("posts")
        .await
        .expect("truncate");
    pool.schema()
        .rename("posts", "articles")
        .await
        .expect("rename");
    assert!(pool.schema().has_table("articles").await.expect("articles"));
}

async fn verify_fk_guard_and_plan(pool: &LibsqlPoolProvider) {
    let plan = SchemaBuilder::new()
        .create_table("parents", |t| {
            t.id();
        })
        .create_table("children", |t| {
            t.id();
            t.foreign_id("parent_id").constrained();
        })
        .build();
    plan.execute_on_pool(pool).await.expect("plan up");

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
        .expect("out-of-order fk insert succeeds");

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
        .expect_err("dangling fk must fail");
    assert_eq!(fk_err.kind(), ErrorKind::Constraint);

    let down = plan.to_down_plan().expect("down plan");
    down.execute_on_pool(pool).await.expect("plan down");
    assert!(
        !pool
            .schema()
            .has_table("children")
            .await
            .expect("children gone")
    );
}

#[tokio::test]
#[ignore = "requires Docker and pinned libsql-server image"]
async fn libsql_schema_builder_live_contract() {
    let container = start_sqld();
    assert_no_published_ports(&container);
    let proxy_port = loopback_proxy(bridge_address(&container)).await;
    let pool = connect(proxy_port).await;

    verify_create_seed_and_introspect(&pool).await;
    verify_alter_rebuild_and_views(&pool).await;
    verify_fk_guard_and_plan(&pool).await;

    pool.close();
    drop(container);
}
