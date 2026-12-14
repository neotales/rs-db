//! Ordered script bytes and validation invariants for the ordinary allocation fast paths.
use neotales_dbapi::query::prelude::col;
use neotales_dbapi::schema::{DialectSql, SchemaBuilder, SchemaCompileOptions};
use neotales_dbapi::{Dialect, ErrorKind};

#[test]
fn unnamed_and_named_primary_keys_keep_script_identity() {
    let unnamed = SchemaBuilder::new()
        .create("items", |t| {
            t.integer("key");
            t.primary("key");
        })
        .raw("select 1  ")
        .build();
    assert_eq!(
        unnamed.to_script(Dialect::Postgres).unwrap(),
        "create table \"items\" (\"key\" integer not null, primary key (\"key\"));\nselect 1;"
    );
    let named = SchemaBuilder::new()
        .create("items", |t| {
            t.integer("key");
            t.primary("key").name("items_pk");
        })
        .build();
    assert!(
        named.to_sql(Dialect::Postgres).unwrap()[0]
            .contains("constraint \"items_pk\" primary key (\"key\")")
    );
}

#[test]
fn script_framing_retains_terminators_and_neighbor_error_indexes() {
    let plan = SchemaBuilder::new()
        .raw("select 1 -- ordinary")
        .dialect_sql(DialectSql::new().sqlite("select 2 -- trusted"))
        .build();
    assert_eq!(
        plan.to_script(Dialect::Sqlite).unwrap(),
        "select 1 -- ordinary\n;\nselect 2 -- trusted\n;"
    );
    for framed in [false, true] {
        let mut builder = SchemaBuilder::new().raw("select 1");
        if framed {
            builder = builder.dialect_sql(DialectSql::new().sqlite("select 2"));
        }
        let expected = if framed { 2 } else { 1 };
        let plan = builder.create("", |_| {}).build();
        let (index, error) = plan
            .compile_script_indexed(Dialect::Sqlite, &SchemaCompileOptions::default())
            .unwrap_err();
        assert_eq!(index, expected);
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    }
    let (index, _) = SchemaBuilder::new()
        .dialect_sql(DialectSql::new().sqlite("select 1"))
        .raw("select 'unterminated")
        .build()
        .compile_script_indexed(Dialect::Sqlite, &SchemaCompileOptions::default())
        .unwrap_err();
    assert_eq!(index, 1);
}

#[test]
fn lazy_check_duplicate_tracking_preserves_case_and_transitions() {
    for dialect in [Dialect::Postgres, Dialect::Sqlite] {
        assert!(
            SchemaBuilder::new()
                .create("items", |t| {
                    t.integer("id");
                    t.check("Positive", col("id").gt(0));
                })
                .build()
                .to_sql(dialect)
                .is_ok()
        );
        assert_eq!(
            SchemaBuilder::new()
                .create("items", |t| {
                    t.integer("id");
                    t.check("Positive", col("id").gt(0));
                    t.check("positive", col("id").gt(1));
                })
                .build()
                .to_sql(dialect)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
    }
    let allowed = SchemaBuilder::new()
        .table("items", |t| {
            t.drop_check("Positive");
            t.add_check("positive", col("id").gt(0));
        })
        .build();
    assert_eq!(allowed.to_sql(Dialect::Postgres).unwrap().len(), 2);
    let repeated = SchemaBuilder::new()
        .table("items", |t| {
            t.drop_check("Positive");
            t.add_check("positive", col("id").gt(0));
            t.drop_check("POSITIVE");
        })
        .build();
    assert_eq!(
        repeated.to_sql(Dialect::Postgres).unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
}
