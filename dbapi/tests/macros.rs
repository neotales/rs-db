//! Integration tests for `#[derive(FromRow)]`, `#[derive(Table)]`, `sql!`, and [`TypedCol`].
#![cfg(feature = "macros")]

use neotales_dbapi::{
    DbError, Dialect, ErrorKind, FromRow, InvalidArgumentReason, Parameter, Row, Table, Value,
    query::{ColumnValue, Query, TypedCol, prelude::*},
    sql,
};

#[derive(Debug, PartialEq, FromRow)]
struct AuditMeta {
    created_by: String,
    #[db(default)]
    retries: i64,
}

#[derive(Debug, PartialEq, FromRow)]
struct AccountRow {
    #[db(rename = "account_id")]
    id: i64,
    email: String,
    #[db(try_from = "i64")]
    tier: u32,
    #[db(default)]
    nickname: String,
    #[db(flatten)]
    audit: AuditMeta,
}

#[derive(Debug, PartialEq, FromRow)]
struct PairRow(i64, #[db(default)] String);

#[derive(Debug, PartialEq, FromRow)]
#[db(crate = "neotales_dbapi")]
struct ReExportedCratePath {
    id: i64,
}

#[derive(Table)]
#[db(table = "users", schema = "public")]
#[allow(dead_code)]
struct User {
    #[db(primary_key)]
    id: i64,
    #[db(rename = "full_name")]
    name: String,
    nick: Option<String>,
    score: i32,
    #[db(skip)]
    cached_label: String,
}

#[test]
fn derive_from_row_supports_attributes_flatten_and_tuple_structs() {
    let row = Row::new(vec![
        ("account_id".to_owned(), Value::I64(7)),
        (
            "email".to_owned(),
            Value::Text("ada@example.com".to_owned()),
        ),
        ("tier".to_owned(), Value::I64(3)),
        ("created_by".to_owned(), Value::Text("system".to_owned())),
    ])
    .expect("valid row");

    let decoded = AccountRow::from_row(&row).expect("decode account");
    assert_eq!(
        decoded,
        AccountRow {
            id: 7,
            email: "ada@example.com".to_owned(),
            tier: 3,
            nickname: String::new(),
            audit: AuditMeta {
                created_by: "system".to_owned(),
                retries: 0,
            },
        }
    );

    // try_from failure must map to ErrorKind::Decode (negative i64 into u32)
    let bad_tier = Row::new(vec![
        ("account_id".to_owned(), Value::I64(7)),
        (
            "email".to_owned(),
            Value::Text("ada@example.com".to_owned()),
        ),
        ("tier".to_owned(), Value::I64(-1)),
        ("created_by".to_owned(), Value::Text("system".to_owned())),
    ])
    .expect("valid row");
    assert_eq!(
        AccountRow::from_row(&bad_tier).unwrap_err().kind(),
        ErrorKind::Decode
    );

    // WrongType on a #[db(default)] field must NOT silently default
    let wrong_default = Row::new(vec![
        ("account_id".to_owned(), Value::I64(7)),
        (
            "email".to_owned(),
            Value::Text("ada@example.com".to_owned()),
        ),
        ("tier".to_owned(), Value::I64(1)),
        ("created_by".to_owned(), Value::Text("system".to_owned())),
        ("nickname".to_owned(), Value::I64(123)),
    ])
    .expect("valid row");
    assert_eq!(
        AccountRow::from_row(&wrong_default).unwrap_err().kind(),
        ErrorKind::WrongType
    );

    // Tuple struct positional decoding + default when column missing
    let tuple_row = Row::new(vec![("a".to_owned(), Value::I64(99))]).expect("row");
    assert_eq!(
        PairRow::from_row(&tuple_row).expect("pair"),
        PairRow(99, String::new())
    );

    let reexp = Row::new(vec![("id".to_owned(), Value::I64(5))]).expect("row");
    assert_eq!(
        ReExportedCratePath::from_row(&reexp).unwrap(),
        ReExportedCratePath { id: 5 }
    );
}

#[test]
fn derive_table_and_typed_col_build_checked_queries() {
    assert_eq!(User::TABLE, "users");
    assert_eq!(User::SCHEMA, Some("public"));
    assert_eq!(User::columns(), &["id", "full_name", "nick", "score"]);
    assert_eq!(User::primary_key(), Some("id"));
    assert_eq!(User::name.column_name(), "full_name");
    assert_eq!(User::name.table_name(), "users");

    let q = Select::from_table(User::table())
        .select((User::id, User::name, User::nick))
        .where_expr(
            User::id.eq(42)
                & (User::name.like("A%") | User::nick.eq(Some("ada_l")))
                & User::nick.is_not_null()
                & User::score.gte(10_i32)
                & User::id.in_list([1_i64, 2_i64]),
        )
        .order_by(User::score.desc())
        .order_by(User::name.asc());

    let pg = q.render(Dialect::Postgres).expect("render pg");
    assert_eq!(
        pg.sql(),
        r#"SELECT "id", "full_name", "nick" FROM "public"."users" WHERE (("id" = $1) AND (("full_name" LIKE $2) OR ("nick" = $3)) AND ("nick" IS NOT NULL) AND ("score" >= $4) AND ("id" IN ($5, $6))) ORDER BY "score" DESC, "full_name" ASC"#
    );
    assert_eq!(
        pg.parameters(),
        &[
            Parameter::i64(42),
            Parameter::text("A%"),
            Parameter::text("ada_l"),
            Parameter::i64(10),
            Parameter::i64(1),
            Parameter::i64(2),
        ]
    );

    let upd = Update::table(User::table())
        .set(User::nick, None::<&str>)
        .where_expr(User::id.eq(1));
    let sqlite_upd = upd.render(Dialect::Sqlite).expect("sqlite upd");
    assert_eq!(
        sqlite_upd.sql(),
        r#"UPDATE "public"."users" SET "nick" = ? WHERE ("id" = ?)"#
    );

    // Explicitly verify ColumnValue trait for TypedCol join helpers
    let joined = Select::from_table(User::table())
        .select((User::id.qualified(), User::id.of("u")))
        .where_expr(Expr::col(User::id.qualified()).eq(7_i64));
    assert!(
        joined
            .render(Dialect::Postgres)
            .unwrap()
            .sql()
            .contains(r#""users"."id", "u"."id""#)
    );
    let check: fn(i32) -> Expr = |v| {
        let _: Expr = <i32 as ColumnValue<i64>>::into_column_value_expr(v);
        TypedCol::<i64>::new("t", "c").eq(v)
    };
    let _ = check(7);
}

#[test]
fn sql_macro_interpolates_scalars_lists_and_rejects_unsafe_inputs() {
    let ids = [10_i64, 20_i64, 30_i64];
    let role = "admin-secret-value";
    let q =
        sql!("SELECT id, '{{literal}}' AS tag FROM users WHERE role = {role} AND id IN ({...ids})");
    let debug = format!("{q:?}");
    assert!(!debug.contains("admin-secret-value"));

    let pg = q.render(Dialect::Postgres).expect("render pg");
    assert_eq!(
        pg.sql(),
        "SELECT id, '{literal}' AS tag FROM users WHERE role = $1 AND id IN ($2, $3, $4)"
    );
    assert_eq!(
        pg.parameters(),
        &[
            Parameter::text("admin-secret-value"),
            Parameter::i64(10),
            Parameter::i64(20),
            Parameter::i64(30),
        ]
    );

    let sqlite = q.render(Dialect::Sqlite).expect("render sqlite");
    assert_eq!(
        sqlite.sql(),
        "SELECT id, '{literal}' AS tag FROM users WHERE role = ? AND id IN (?, ?, ?)"
    );

    let mssql = q.render(Dialect::Mssql).expect("render mssql");
    assert_eq!(
        mssql.sql(),
        "SELECT id, '{literal}' AS tag FROM users WHERE role = @P1 AND id IN (@P2, @P3, @P4)"
    );

    // Empty list splat fails closed with EmptyListParameter
    let empty: Vec<i64> = Vec::new();
    let empty_q = sql!("SELECT id FROM users WHERE id IN {...empty}");
    let err = empty_q.render(Dialect::Postgres).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidArgument);
    assert_eq!(
        err.reason(),
        Some(InvalidArgumentReason::EmptyListParameter)
    );

    // Unmatched manual placeholders or multi-statement smuggling in template fail closed
    let smuggled_placeholder = sql!("SELECT id FROM users WHERE name = {role} AND active = ?");
    assert_eq!(
        smuggled_placeholder
            .render(Dialect::Sqlite)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );

    let multi_stmt = sql!("SELECT 1; DROP TABLE users");
    assert_eq!(
        multi_stmt.render(Dialect::Postgres).unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );

    // `sql!(crate = path, "...")` parses the Rust keyword `crate` properly.
    let via_crate = sql!(
        crate = neotales_dbapi,
        "SELECT id FROM users WHERE role = {role}"
    );
    let pg_crate = via_crate
        .render(Dialect::Postgres)
        .expect("render pg via crate");
    assert_eq!(pg_crate.sql(), "SELECT id FROM users WHERE role = $1");

    // Adjacent placeholders separated by `||` compile cleanly without `?||?` ambiguity.
    let first = "a";
    let second = "b";
    let concat_q = sql!("SELECT {first}||{second}");
    assert_eq!(
        concat_q.render(Dialect::Postgres).expect("pg").sql(),
        "SELECT $1||$2"
    );
    assert_eq!(
        concat_q.render(Dialect::Sqlite).expect("sqlite").sql(),
        "SELECT ?||?"
    );
    assert_eq!(
        concat_q.render(Dialect::MySql).expect("mysql").sql(),
        "SELECT ?||?"
    );

    // Interpolation inside an unclosed single-quoted literal cannot shift subsequent placeholders.
    let quoted_trap = sql!("SELECT '{first}' WHERE id = {second}");
    assert_eq!(
        quoted_trap.render(Dialect::Postgres).unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        quoted_trap.render(Dialect::Sqlite).unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );

    // Huge list splats fail closed cleanly in `SqlSegment::from_list`.
    let huge_list = SqlSegment::from_list(0_i64..66_000_i64);
    let huge_q = SqlQuery::from_segments(vec![
        SqlSegment::Text("SELECT id FROM users WHERE id IN ("),
        huge_list,
        SqlSegment::Text(")"),
    ]);
    let huge_err = huge_q.render(Dialect::Postgres).unwrap_err();
    assert_eq!(huge_err.kind(), ErrorKind::InvalidArgument);
    assert_eq!(
        huge_err.reason(),
        Some(InvalidArgumentReason::TooManyParameters)
    );

    let _: Result<_, DbError> = Ok::<_, DbError>(pg);
}

#[test]
fn decode_all_uses_schema_cached_ordinals_and_handles_schema_switches() {
    use std::sync::Arc;

    let schema_a: Arc<[Arc<str>]> = Arc::from([Arc::from("retries"), Arc::from("created_by")]);
    let r1 = Row::from_shared(
        Arc::clone(&schema_a),
        vec![Value::I64(2), Value::Text("alice".to_owned())],
    )
    .unwrap();
    let r2 = Row::from_shared(
        Arc::clone(&schema_a),
        vec![Value::I64(5), Value::Text("bob".to_owned())],
    )
    .unwrap();
    // Different schema allocation, different column order, and missing optional column.
    let schema_b: Arc<[Arc<str>]> = Arc::from([Arc::from("created_by")]);
    let r3 = Row::from_shared(schema_b, vec![Value::Text("carol".to_owned())]).unwrap();

    let decoded = Row::decode_all::<AuditMeta>(&[r1, r2, r3]).unwrap();
    assert_eq!(
        decoded,
        vec![
            AuditMeta {
                created_by: "alice".to_owned(),
                retries: 2,
            },
            AuditMeta {
                created_by: "bob".to_owned(),
                retries: 5,
            },
            AuditMeta {
                created_by: "carol".to_owned(),
                retries: 0,
            },
        ]
    );
}

#[test]
fn derive_to_row_supports_rename_skip_skip_if_none_and_combined_derives() {
    use neotales_dbapi::query::Insert;
    use neotales_dbapi::{FromRow, Table, ToRow};

    #[derive(Debug, Clone, PartialEq, FromRow, Table, ToRow)]
    #[db(table = "articles")]
    struct Article {
        #[db(primary_key, skip_if_none)]
        id: Option<i64>,
        #[db(rename = "headline")]
        title: String,
        #[db(skip_if_none)]
        subtitle: Option<String>,
        summary: Option<String>,
        #[db(skip, default)]
        cached_len: i64,
    }

    let draft = Article {
        id: None,
        title: "Obsidian".to_owned(),
        subtitle: None,
        summary: None,
        cached_len: 99,
    };
    let rendered_draft = Insert::into(Article::TABLE)
        .row(draft.to_named_row())
        .render(Dialect::Postgres)
        .unwrap();
    assert_eq!(
        rendered_draft.sql(),
        "INSERT INTO \"articles\" (\"headline\", \"summary\") VALUES ($1, $2)"
    );
    assert_eq!(
        rendered_draft.parameters()[1],
        Parameter::new(
            neotales_dbapi::DbType::Text,
            Value::Null(neotales_dbapi::DbType::Text)
        )
        .unwrap()
    );

    let full = Article {
        id: Some(7),
        title: "Obsidian".to_owned(),
        subtitle: Some("Forge".to_owned()),
        summary: Some("Note".to_owned()),
        cached_len: 42,
    };
    let rendered_full = Insert::into(Article::TABLE)
        .row(full.to_named_row())
        .returning_all()
        .render(Dialect::Mssql)
        .unwrap();
    assert_eq!(
        rendered_full.sql(),
        "INSERT INTO [articles] ([id], [headline], [subtitle], [summary]) OUTPUT INSERTED.* VALUES (@P1, @P2, @P3, @P4)"
    );
    assert_eq!(Article::primary_key(), Some("id"));
}
