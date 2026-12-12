//! Live SQLite CHECK helper behavior, kept downstream of the driver-free planner.

use neotales_dbapi::{Pool, QueryOptions, query::prelude::col};
use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};
use neotales_migration::{
    Dialect,
    schema::{
        SchemaMigration,
        check::{self, Length, Storage},
    },
};

#[tokio::test]
async fn sqlite_check_helpers_measure_utf8_bytes_and_allow_explicit_nulls() {
    let migration = SchemaMigration::new(1, "checks", |builder| {
        builder.create("checked", |table| {
            table.indexed_string("text", 20).nullable();
            table.binary("payload");
            table.check(
                "text_bytes",
                check::nullable_byte_len("text", Storage::Text, Length::Exact(2)),
            );
            table.check(
                "payload_bytes",
                check::byte_len("payload", Storage::Binary, Length::Exact(2)),
            );
            table.check("not_zero", col("payload").ne(check::zero_bytes(2)));
        })
    })
    .compile(Dialect::Sqlite)
    .unwrap();
    // A constraint error discards the provider session, so every case owns its fixture.
    for (sql, valid) in [
        ("INSERT INTO checked VALUES ('é', X'00ff')", true),
        ("INSERT INTO checked VALUES (NULL, X'ff00')", true),
        ("INSERT INTO checked VALUES ('€', X'00ff')", false),
        ("INSERT INTO checked VALUES ('a', X'00ff')", false),
        ("INSERT INTO checked VALUES ('ab', X'00')", false),
        ("INSERT INTO checked VALUES ('ab', X'0000')", false),
    ] {
        let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
            .await
            .unwrap();
        let mut session = pool.acquire_async().await.unwrap();
        session
            .execute_trusted_script_async(migration.up(), QueryOptions::new())
            .await
            .unwrap();
        let result = session.execute_async(sql, QueryOptions::new()).await;
        if valid {
            result.unwrap();
        } else {
            assert_eq!(
                result.unwrap_err().kind(),
                neotales_dbapi::ErrorKind::Constraint
            );
        }
    }
}
