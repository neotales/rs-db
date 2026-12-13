//! Regression coverage for single-unit native SQL preflight.
use neotales_dbapi::Dialect;
use neotales_dbapi::schema::{DialectSql, SchemaBuilder, SchemaCompileOptions};

#[test]
fn single_native_unit_is_preflighted_before_preview_or_sql() {
    for bad in ["-- only a comment", "SELECT 'unterminated"] {
        let plan = SchemaBuilder::new()
            .dialect_sql(DialectSql::new().sqlite(bad))
            .build();
        assert!(plan.to_sql(Dialect::Sqlite).is_err());
        let preview = plan
            .preview(Dialect::Sqlite, &SchemaCompileOptions::default())
            .unwrap();
        assert!(format!("{preview:?}").contains("Invalid"));
    }
}
