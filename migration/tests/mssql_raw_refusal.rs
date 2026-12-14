//! MSSQL raw SQL must not gain batch authority through migration compilation.
use neotales_dbapi::ErrorKind;
use neotales_migration::SchemaMigrationError;
use neotales_migration::schema::*;

#[test]
fn raw_is_rejected_before_migration_script_generation() {
    let plan = SchemaBuilder::new()
        .create_table("items", |t| {
            t.integer("id");
        })
        .raw("CREATE TABLE x (id int) DROP TABLE y")
        .build();
    let migration = SchemaMigration::from_plan(9, "raw", plan).irreversible();
    assert!(matches!(
        migration.compile_detailed(SchemaDialect::Mssql, &SchemaCompileOptions::default()),
        Err(SchemaMigrationError::Compile {
            version: 9,
            op_index: 1,
            cause: ErrorKind::InvalidArgument,
            ..
        })
    ));
    let explicit = SchemaBuilder::new()
        .dialect_sql(DialectSql::new().mssql("CREATE TABLE x (id int)"))
        .build();
    assert!(
        SchemaMigration::from_plan(10, "explicit", explicit)
            .irreversible()
            .compile(SchemaDialect::Mssql)
            .is_ok()
    );
}
