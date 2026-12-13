//! Exercise the actual backend gate with compiled definitions, without a connection.
use super::{Error, Operation};
use neotales_migration::Migrations;
use neotales_migration::schema::*;

#[test]
fn compiled_multi_unit_migrations_are_rejected_in_both_directions_before_work() {
    for bad_up in [true, false] {
        for opaque in [true, false] {
            let branch = move |bad: bool| {
                if !bad {
                    DialectBranch::from("DROP TABLE a")
                } else if opaque {
                    DialectBranch::script("CREATE TABLE a (n Int64) ENGINE=Memory; DROP TABLE a")
                } else {
                    DialectBranch::statements([
                        "CREATE TABLE a (n Int64) ENGINE=Memory",
                        "DROP TABLE a",
                    ])
                }
            };
            let definition = SchemaMigration::for_dialect(1, "multi", move |driver, b| {
                assert!(driver.is_clickhouse());
                Ok(b.dialect_sql(DialectSql::new().clickhouse(branch(bad_up))))
            })
            .with_down_for_dialect(move |_, b| {
                Ok(b.dialect_sql(DialectSql::new().clickhouse(branch(!bad_up))))
            })
            .compile(SchemaDialect::ClickHouse)
            .unwrap();
            let migrations = Migrations::new(vec![definition]).unwrap();
            // Both public runner directions validate the entire definition before work.
            // This assertion does not call the provider validator directly.
            for operation in [Operation::Up(&migrations), Operation::Down(&migrations, 1)] {
                assert!(matches!(
                    operation.validate(),
                    Err(Error::InvalidDefinitions)
                ));
            }
        }
    }
    let valid = SchemaMigration::for_dialect(1, "single", |_, b| {
        Ok(b.dialect_sql(DialectSql::new().clickhouse("CREATE TABLE a (n Int64) ENGINE=Memory")))
    })
    .with_down_for_dialect(|_, b| Ok(b.drop("a")))
    .compile(SchemaDialect::ClickHouse)
    .unwrap();
    let valid = Migrations::new(vec![valid]).unwrap();
    assert!(Operation::Up(&valid).validate().is_ok());
    assert!(Operation::Down(&valid, 1).validate().is_ok());
}
