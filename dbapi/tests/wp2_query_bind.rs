//! Public regression canaries for adoption issues 0001 through 0007.

use neotales_dbapi::{
    DbType, Dialect, ErrorKind, Parameter, Value,
    bind::{Params, compile},
    query::{ColumnRef, SelectItem, prelude::*},
};

#[test]
fn issue_0001_postgres_positional_is_not_jsonb_rewriting() {
    let parameters = [Parameter::i64(7)];
    for sql in [
        "SELECT ?",
        "SELECT ?::bigint",
        "SELECT pg_advisory_xact_lock(?)",
    ] {
        assert_eq!(
            compile(sql, &Params::Positional(&parameters), Dialect::Postgres)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
    }
    let compiled = compile(
        "SELECT 1::bigint FROM (SELECT pg_catalog.pg_advisory_xact_lock(?1)) AS l",
        &Params::Indexed(&parameters),
        Dialect::Postgres,
    )
    .unwrap();
    assert!(
        compiled
            .sql()
            .contains("pg_catalog.pg_advisory_xact_lock($1)")
    );
    let compiled = compile(
        "SELECT data ?| array['a'], data ?& array['b'], ?1::bigint",
        &Params::Indexed(&parameters),
        Dialect::Postgres,
    )
    .unwrap();
    assert_eq!(
        compiled.sql(),
        "SELECT data ?| array['a'], data ?& array['b'], $1::bigint"
    );
    assert_eq!(
        Select::new()
            .select(Expr::raw("?::bigint", vec![Value::I64(7)]))
            .render(Dialect::Postgres)
            .unwrap()
            .sql(),
        "SELECT ($1::bigint)"
    );
}

#[test]
fn issue_0002_mssql_local_names_do_not_consume_binds() {
    let empty = [];
    for params in [Params::Indexed(&empty), Params::Positional(&empty)] {
        for sql in [
            "SELECT @r",
            "SELECT @Resource, @LockMode, @LockOwner, @LockTimeout",
            "SELECT x<@name",
            "SELECT @@ROWCOUNT, '@P1', [@name] /* @P99 */",
        ] {
            assert_eq!(compile(sql, &params, Dialect::Mssql).unwrap().sql(), sql);
        }
    }
    let parameters = [Parameter::i64(7)];
    assert_eq!(
        compile(
            "SELECT @r, @P1",
            &Params::Indexed(&parameters),
            Dialect::Mssql
        )
        .unwrap()
        .sql(),
        "SELECT @r, @P1"
    );
    assert_eq!(
        compile(
            "EXEC sp_getapplock @Resource = ?, @LockMode = 'Exclusive'",
            &Params::Positional(&parameters),
            Dialect::Mssql
        )
        .unwrap()
        .sql(),
        "EXEC sp_getapplock @Resource = @P1, @LockMode = 'Exclusive'"
    );
    for sql in [
        "SELECT @P1",
        "SELECT @p1",
        "SELECT @1",
        "SELECT @P0",
        "SELECT @P1suffix",
        "SELECT @P999999999999999999999999999999999999999",
    ] {
        assert!(
            compile(sql, &Params::Positional(&parameters), Dialect::Mssql).is_err(),
            "{sql}"
        );
    }
    for sql in [
        "SELECT @0",
        "SELECT @P0",
        "SELECT @P1suffix",
        "SELECT @1x",
        "SELECT @999999999999999999999999999999999999999",
    ] {
        assert!(
            compile(sql, &Params::Indexed(&parameters), Dialect::Mssql).is_err(),
            "{sql}"
        );
    }
    assert!(
        compile(
            "SELECT @r",
            &Params::Named(&std::collections::BTreeMap::new()),
            Dialect::Mssql
        )
        .is_err()
    );
    assert!(compile("SELECT @r", &Params::Indexed(&parameters), Dialect::Mssql).is_err());
}

#[test]
fn issue_0003_batches_still_require_provider_owned_native_boundary() {
    for sql in [
        "SELECT 1; SELECT 2",
        "DECLARE @r INT; EXEC @r = sp_getapplock @Resource = 'resource'; SELECT @r",
    ] {
        assert!(compile(sql, &Params::Indexed(&[]), Dialect::Mssql).is_err());
    }
    assert_eq!(
        compile("SELECT 1; -- ok", &Params::Indexed(&[]), Dialect::Mssql)
            .unwrap()
            .sql(),
        "SELECT 1; -- ok"
    );
}

#[test]
fn issue_0004_update_output_is_not_mysql_returning() {
    let update = Update::table("vault")
        .set("seq", col("seq") + 1_i64)
        .where_eq("id", 7_i64)
        .returning(vec![
            SelectItem::Expr {
                expr: col("seq"),
                alias: Some(ident!("next")),
            },
            SelectItem::Star,
        ]);
    assert_eq!(
        update.render(Dialect::Mssql).unwrap().sql(),
        "UPDATE [vault] SET [seq] = ([seq] + @P1) OUTPUT INSERTED.[seq] AS [next], INSERTED.* WHERE ([id] = @P2)"
    );
    for dialect in [Dialect::MySql, Dialect::MariaDb] {
        assert_eq!(
            update.render(dialect).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    }
    for projection in [qcol("vault", "seq"), col("seq") + 1_i64] {
        assert_eq!(
            Update::table("vault")
                .set("seq", 1_i64)
                .where_eq("id", 7_i64)
                .returning(projection)
                .render(Dialect::Mssql)
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
    }
    assert!(
        Update::table("vault")
            .set("seq", 1_i64)
            .returning_all()
            .render(Dialect::Mssql)
            .is_err()
    );
    assert!(
        Insert::into("vault")
            .set("id", 1_i64)
            .returning("id")
            .render(Dialect::Mssql)
            .unwrap()
            .sql()
            .contains("OUTPUT INSERTED.[id]")
    );
}

#[test]
fn issue_0005_guarded_conflict_and_null_safe_operators() {
    let insert = Insert::into("slot")
        .columns(["id", "hash"])
        .values((1_i64, "new"))
        .on_conflict(["id"])
        .do_update_excluded_where(["hash"], col("hash").is_not_distinct_from(val("old")))
        .returning_all();
    for dialect in [
        Dialect::Postgres,
        Dialect::Sqlite,
        Dialect::LibSql,
        Dialect::D1,
    ] {
        let built = insert.render(dialect).unwrap();
        assert!(built.sql().contains(" DO UPDATE SET "));
        assert!(
            built
                .sql()
                .contains(" WHERE (\"hash\" IS NOT DISTINCT FROM ")
        );
        assert!(built.sql().ends_with(") RETURNING *"));
        assert_eq!(built.parameters().len(), 3);
    }
    for dialect in [Dialect::MySql, Dialect::MariaDb] {
        assert_eq!(
            insert.render(dialect).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            Select::new()
                .select(col("x").is_distinct_from(val(2_i64)))
                .render(dialect)
                .unwrap()
                .sql(),
            "SELECT (NOT (`x` <=> ?))"
        );
        assert_eq!(
            Select::new()
                .select(col("x").is_not_distinct_from(val(2_i64)))
                .render(dialect)
                .unwrap()
                .sql(),
            "SELECT (`x` <=> ?)"
        );
    }
    assert_eq!(
        Select::new()
            .select(col("x").is_distinct_from(null()))
            .render(Dialect::Mssql)
            .unwrap()
            .sql(),
        "SELECT ([x] IS DISTINCT FROM NULL)"
    );
    assert_eq!(
        Select::new()
            .select(col("x").is_distinct_from(null()))
            .render(Dialect::ClickHouse)
            .unwrap_err()
            .kind(),
        ErrorKind::Unsupported
    );
    assert!(
        Insert::into("t")
            .set("id", 1_i64)
            .on_conflict([] as [&str; 0])
            .do_update_where([("id", val(2_i64))], col("id").eq(1_i64))
            .render(Dialect::Postgres)
            .is_err()
    );
}

fn merge_insert() -> Insert {
    Insert::into(TableRef::with_schema("dbo", "items").unwrap())
        .columns(["tenant", "id", "value"])
        .values((1_i64, 2_i64, "value"))
}

#[test]
fn default_values_rejects_explicit_writes_in_both_orders() {
    use neotales_dbapi::{DbError, InvalidArgumentReason};
    let default = Insert::into("entries").default_values();
    let row = || row! { id: 1_i64 };
    for insert in [
        default.clone().set("id", 1_i64),
        Insert::into("entries").set("id", 1_i64).default_values(),
        default.clone().row(row()),
        Insert::into("entries").row(row()).default_values(),
        default.clone().rows([row()]),
        Insert::into("entries").rows([row()]).default_values(),
        default.clone().rows([]),
        Insert::into("entries").rows([]).default_values(),
        default.clone().columns(["id"]),
        Insert::into("entries").columns(["id"]).default_values(),
        default.clone().values([1_i64]),
        Insert::into("entries").values([1_i64]).default_values(),
        default.clone().values_many([] as [[i64; 1]; 0]),
        Insert::into("entries")
            .values_many([] as [[i64; 1]; 0])
            .default_values(),
    ] {
        for dialect in [
            Dialect::Sqlite,
            Dialect::LibSql,
            Dialect::D1,
            Dialect::Postgres,
            Dialect::MySql,
            Dialect::MariaDb,
            Dialect::Mssql,
            Dialect::ClickHouse,
        ] {
            assert_eq!(
                insert.render(dialect).unwrap_err(),
                DbError::invalid(InvalidArgumentReason::InsertArityMismatch),
            );
        }
    }
    assert_eq!(
        default
            .clone()
            .default_values()
            .render(Dialect::Sqlite)
            .unwrap(),
        default.render(Dialect::Sqlite).unwrap(),
    );
}

#[test]
fn issue_0006_targeted_merge_retains_key_and_guard() {
    let insert = merge_insert()
        .on_conflict(["tenant", "id"])
        .do_update_where([("value", excluded("value"))], col("revoked_at").is_null())
        .returning("id");
    assert_eq!(
        insert.render(Dialect::Mssql).unwrap().sql(),
        "MERGE INTO [dbo].[items] WITH (HOLDLOCK) AS [t] USING (VALUES (@P1, @P2, @P3)) AS [s] ([tenant], [id], [value]) ON [t].[tenant] = [s].[tenant] AND [t].[id] = [s].[id] WHEN MATCHED AND ([t].[revoked_at] IS NULL) THEN UPDATE SET [value] = [s].[value] WHEN NOT MATCHED BY TARGET THEN INSERT ([tenant], [id], [value]) VALUES ([s].[tenant], [s].[id], [s].[value]) OUTPUT INSERTED.[id];"
    );
    let built = merge_insert()
        .on_conflict(["id"])
        .do_update_where([("value", val("assignment"))], col("value").eq("guard"))
        .render(Dialect::Mssql)
        .unwrap();
    assert!(built.sql().contains("[t].[value] = @P4"));
    assert!(built.sql().contains("[value] = @P5"));
    assert_eq!(built.parameters().len(), 5);
    let nothing = merge_insert()
        .on_conflict(["id"])
        .do_nothing()
        .render(Dialect::Mssql)
        .unwrap();
    assert!(!nothing.sql().contains("WHEN MATCHED"));
    assert!(nothing.sql().ends_with(';'));
    for bad in [
        merge_insert().on_conflict(["missing"]).do_nothing(),
        merge_insert().on_conflict(["id", "id"]).do_nothing(),
        Insert::into("t")
            .columns(["id", "id"])
            .values((1_i64, 2_i64))
            .on_conflict(["id"])
            .do_nothing(),
        Insert::into("t")
            .set("id", Expr::typed_null(DbType::I64))
            .on_conflict(["id"])
            .do_nothing(),
        Insert::into("t")
            .set("id", null())
            .on_conflict(["id"])
            .do_nothing(),
        merge_insert()
            .on_conflict(["id"])
            .do_update([("value", excluded("missing"))]),
        merge_insert()
            .on_conflict(["id"])
            .do_update([("value", val(1_i64)), ("value", val(2_i64))]),
        merge_insert()
            .on_conflict(["id"])
            .do_update([] as [(&str, Expr); 0]),
    ] {
        assert_eq!(
            bad.render(Dialect::Mssql).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
    }
    for bad in [
        Insert::into(tbl("t").as_("alias"))
            .set("id", 1_i64)
            .on_conflict(["id"])
            .do_nothing(),
        merge_insert()
            .values((3_i64, 4_i64, "bulk"))
            .on_conflict(["id"])
            .do_nothing(),
        merge_insert().on_conflict([] as [&str; 0]).do_nothing(),
        merge_insert()
            .on_conflict(["id"])
            .do_update([("value", qcol("other", "value"))]),
        merge_insert()
            .on_conflict(["id"])
            .do_update([("value", Expr::raw("?", vec![Value::I64(1)]))]),
        merge_insert()
            .on_conflict(["id"])
            .do_update([("value", Expr::subquery(Select::new().select("value")))]),
        merge_insert()
            .on_conflict(["id"])
            .do_update_where([("value", val("v"))], Expr::And(vec![])),
        merge_insert()
            .on_conflict(["id"])
            .do_update_where([("value", val("v"))], val(true)),
        merge_insert()
            .on_conflict(["id"])
            .do_update([("value", col("id").eq(1_i64))]),
    ] {
        assert_eq!(
            bad.render(Dialect::Mssql).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    }
}

#[test]
fn issue_0007_casts_and_select_only_index_hints() {
    for (dialect, text, bigint) in [
        (Dialect::Postgres, "TEXT", "BIGINT"),
        (Dialect::Sqlite, "TEXT", "INTEGER"),
        (Dialect::LibSql, "TEXT", "INTEGER"),
        (Dialect::D1, "TEXT", "INTEGER"),
        (Dialect::MySql, "CHAR", "SIGNED"),
        (Dialect::MariaDb, "CHAR", "SIGNED"),
        (Dialect::Mssql, "NVARCHAR(MAX)", "BIGINT"),
    ] {
        let built = Select::new()
            .select(vec![
                val(1_i64).cast(CastType::Text),
                val(2_i64).cast(CastType::BigInt),
            ])
            .render(dialect)
            .unwrap();
        assert!(built.sql().contains(&format!(" AS {text})")));
        assert!(built.sql().ends_with(&format!(" AS {bigint})")));
        assert_eq!(built.parameters().len(), 2);
    }
    assert!(
        Select::new()
            .select(val(1_i64).cast(CastType::Text))
            .render(Dialect::ClickHouse)
            .is_err()
    );
    let table = tbl("items").as_("i").indexed_by("items_idx");
    for dialect in [Dialect::Sqlite, Dialect::LibSql, Dialect::D1] {
        assert_eq!(
            Select::from_table(table.clone())
                .select("id")
                .render(dialect)
                .unwrap()
                .sql(),
            "SELECT \"id\" FROM \"items\" AS \"i\" INDEXED BY \"items_idx\""
        );
        assert!(
            Select::from_table("other")
                .select("id")
                .inner_join(table.clone(), col("id").eq(1_i64))
                .render(dialect)
                .unwrap()
                .sql()
                .contains("JOIN \"items\" AS \"i\" INDEXED BY")
        );
    }
    for dialect in [
        Dialect::Postgres,
        Dialect::MySql,
        Dialect::MariaDb,
        Dialect::Mssql,
        Dialect::ClickHouse,
    ] {
        assert_eq!(
            Select::from_table(table.clone())
                .select("id")
                .render(dialect)
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
    }
    assert!(
        Update::table(tbl("items").indexed_by("idx"))
            .set("id", 1_i64)
            .unfiltered()
            .render(Dialect::Sqlite)
            .is_err()
    );
    assert!(
        Delete::from(tbl("items").indexed_by("idx"))
            .unfiltered()
            .render(Dialect::Sqlite)
            .is_err()
    );
    assert!(
        Insert::into(tbl("items").indexed_by("idx"))
            .set("id", 1_i64)
            .render(Dialect::Sqlite)
            .is_err()
    );
    let invalid = tbl("items").indexed_by("").indexed_by("valid");
    assert_eq!(
        Select::from_table(invalid)
            .select("id")
            .render(Dialect::Sqlite)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
}

#[test]
fn cast_depth_drop_and_debug_are_bounded_and_redacted() {
    let mut expression = Expr::col(ColumnRef::new("id").unwrap());
    for _ in 0..10_000 {
        expression = expression.cast(CastType::BigInt);
    }
    assert!(
        Select::new()
            .select(expression)
            .render(Dialect::Postgres)
            .is_err()
    );
    assert!(!format!("{:?}", val("secret").cast(CastType::Text)).contains("secret"));
}

#[test]
fn hinted_tables_reject_ddl_without_silent_hint_loss() {
    use neotales_dbapi::schema::SchemaBuilder;
    let table = tbl("items").indexed_by("idx").as_("i");
    assert_eq!(
        Select::from_table(&table)
            .select(table.col("id"))
            .render(Dialect::Sqlite)
            .unwrap()
            .sql(),
        "SELECT \"i\".\"id\" FROM \"items\" AS \"i\" INDEXED BY \"idx\""
    );
    assert!(tbl("items").indexed_by("idx").alias("i").is_ok());
    let plan = SchemaBuilder::new()
        .create(table.clone(), |t| {
            t.id();
        })
        .build();
    for dialect in [
        Dialect::Sqlite,
        Dialect::LibSql,
        Dialect::D1,
        Dialect::Postgres,
        Dialect::Mssql,
    ] {
        assert_eq!(
            plan.to_script(dialect).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            SchemaBuilder::new()
                .drop(&table)
                .build()
                .to_script(dialect)
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            SchemaBuilder::new()
                .create_index(&table, ["id"])
                .build()
                .to_script(dialect)
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
    }
    assert_eq!(
        SchemaBuilder::new()
            .create_view("hinted_view", Select::from_table(&table).select("id"))
            .build()
            .to_script(Dialect::Sqlite)
            .unwrap_err()
            .kind(),
        ErrorKind::Unsupported
    );
    let invalid = tbl("items")
        .indexed_by("idx")
        .as_("")
        .indexed_by("other")
        .as_("valid");
    assert_eq!(
        Select::from_table(invalid)
            .select("id")
            .render(Dialect::Sqlite)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
}
