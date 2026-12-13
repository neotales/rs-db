//! Historical alpha identities must remain usable after schema compiler fixes.
use neotales_dbapi::query::{Select, SelectItem, TableRef, prelude::col};
use neotales_migration::schema::{SchemaDialect, SchemaMigration};
use neotales_migration::{Applied, Error, Migration, Migrations, PersistedHistory};
use rusqlite::{Connection, params};

fn query() -> Select {
    Select::new()
        .select_item(SelectItem::Expr {
            expr: col("id"),
            alias: None,
        })
        .from(TableRef::new("source").unwrap())
}

fn read_history(db: &Connection) -> PersistedHistory {
    let mut statement = db
        .prepare("SELECT version, checksum FROM history ORDER BY version")
        .unwrap();
    let applied = statement
        .query_map([], |row| {
            Ok(Applied {
                version: u64::try_from(row.get::<_, i64>(0)?).unwrap(),
                checksum: row.get(1)?,
            })
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    PersistedHistory {
        applied,
        binding_fingerprint: "app-v1".into(),
        barrier: None,
    }
}

// The original SQL and checksums were captured at b4e45fd. The adjacent-view
// case was derived from that revision's compiler, script joiner, reverse order,
// and checksum framing. Do not regenerate these with the current compiler.
fn check_upgrade(
    version: u64,
    name: &str,
    up: &str,
    down: &str,
    checksum: &str,
    regenerated: Migration,
) {
    let historical = Migration::new(version, name, up, Some(down.to_owned())).unwrap();
    assert_eq!(historical.checksum(), checksum);
    assert!(historical.is_reversible());
    assert_ne!(
        Migration::new(version, name, up, None).unwrap().checksum(),
        checksum
    );

    // Seed identity only: the historical SQL belongs to MSSQL or PostgreSQL.
    let mut db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE history (version INTEGER PRIMARY KEY, checksum TEXT NOT NULL);")
        .unwrap();
    db.execute(
        "INSERT INTO history (version, checksum) VALUES (?1, ?2)",
        params![i64::try_from(version).unwrap(), checksum],
    )
    .unwrap();
    let ledger = read_history(&db);
    let table = format!("appended_v{}", version + 1);
    let next = Migration::new(
        version + 1,
        "appended",
        format!("CREATE TABLE {table} (id INTEGER);"),
        None,
    )
    .unwrap();
    let drifted = Migrations::new(vec![regenerated, next.clone()]).unwrap();
    assert!(matches!(
        drifted.validate_persisted(&ledger),
        Err(Error::Modified)
    ));

    // Upgrade recipe: retain the exact historical definition, append new versions.
    let suite = Migrations::new(vec![historical, next.clone()]).unwrap();
    let state = suite.validate_persisted(&ledger).unwrap();
    let pending = suite.plan_up(&state, "app-v1").unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].version, next.version());
    assert_eq!(pending[0].sql, next.up());
    // Execute the planned SQL and record its identity atomically.
    let transaction = db.transaction().unwrap();
    transaction.execute_batch(&pending[0].sql).unwrap();
    transaction
        .execute(
            "INSERT INTO history (version, checksum) VALUES (?1, ?2)",
            params![i64::try_from(next.version()).unwrap(), next.checksum()],
        )
        .unwrap();
    transaction.commit().unwrap();
    let exists: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1)",
            [&table],
            |row| row.get(0),
        )
        .unwrap();
    assert!(exists);
    let ledger = read_history(&db);
    assert_eq!(
        ledger.applied,
        vec![
            Applied {
                version,
                checksum: checksum.into(),
            },
            Applied {
                version: next.version(),
                checksum: next.checksum().into(),
            },
        ]
    );
    let state = suite.validate_persisted(&ledger).unwrap();
    assert!(suite.plan_up(&state, "app-v1").unwrap().is_empty());
}

#[test]
fn single_mssql_view() {
    let new = SchemaMigration::new(1, "single", |b| b.create_view("head", query()))
        .compile(SchemaDialect::Mssql)
        .unwrap();
    check_upgrade(
        1,
        "single",
        "create view [head] as SELECT [id] FROM [source];",
        "drop view if exists [head];",
        "eb7d3cb1df990ae869750e69a61494a52b86c27ee5d223cea90eb4e5c3e43c42",
        new,
    );
}

#[test]
fn neighboring_mssql_views() {
    let new = SchemaMigration::new(2, "neighbors", |b| {
        b.create("source", |t| {
            t.integer("id");
        })
        .create_view("head", query())
        .create_view("second", query())
        .create("tail", |t| {
            t.integer("id");
        })
    })
    .compile(SchemaDialect::Mssql)
    .unwrap();
    check_upgrade(
        2,
        "neighbors",
        "create table [source] ([id] int not null);\ncreate view [head] as SELECT [id] FROM [source];\ncreate view [second] as SELECT [id] FROM [source];\ncreate table [tail] ([id] int not null);",
        "drop table if exists [tail];\ndrop view if exists [second];\ndrop view if exists [head];\ndrop table if exists [source];",
        "655882726579e642b83af16b91825267b2ca3cce016997f7ad591a41200d301e",
        new,
    );
}

#[test]
fn guarded_index_alter() {
    let new = SchemaMigration::new(3, "guarded_index", |b| {
        b.table("items", |t| {
            t.index("id").name("items_idx").if_not_exists();
        })
    })
    .compile(SchemaDialect::Postgres)
    .unwrap();
    check_upgrade(
        3,
        "guarded_index",
        "create index if not exists \"items_idx\" on \"items\" (\"id\");",
        "drop index \"items_idx\";",
        "768b3cbf1e661c3a02526ab87e726e5ad1a98f0c5862455c2da9fc86fa4ac9b2",
        new,
    );
}

#[test]
fn anonymous_added_primary_key() {
    let new = SchemaMigration::new(4, "anonymous_pk", |b| {
        b.table("items", |t| {
            t.primary("id");
        })
    })
    .compile(SchemaDialect::Mssql)
    .unwrap();
    check_upgrade(
        4,
        "anonymous_pk",
        "alter table [items] add primary key ([id]);",
        "alter table [items] drop constraint [items_pk];",
        "ca2daccaee4102dfe894afecd1aa38bd0a129c69a843ee8362c3680e00e58600",
        new,
    );
}

#[test]
fn postgres_table_rename() {
    let new = SchemaMigration::new(5, "rename", |b| b.rename("items", "renamed"))
        .compile(SchemaDialect::Postgres)
        .unwrap();
    check_upgrade(
        5,
        "rename",
        "alter table \"items\" rename to \"renamed\";\nalter index if exists \"items_pkey\" rename to \"renamed_pkey\";",
        "alter table \"renamed\" rename to \"items\";\nalter index if exists \"renamed_pkey\" rename to \"items_pkey\";",
        "807ca7fadedfbdaf93696cf6688b1e47bfc221676447adc69c0c5c2f7d969f5a",
        new,
    );
}
