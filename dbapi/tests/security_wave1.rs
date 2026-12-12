//! Literal-DDL and portable scanner boundary regressions.
use neotales_dbapi::{
    Dialect,
    query::{Expr, Select, SelectItem},
    schema::prelude::*,
};

#[test]
fn schema_raw_fragments_are_validated_in_every_literal_context() {
    for raw in ["1; SELECT 2", "1\0", "'unclosed", "(1", "1 /*", "1 -- tail"] {
        let valid = raw == "1 -- tail";
        let expression = Expr::raw(raw, vec![]);
        let check = CreateTable::new("t", |t| {
            t.integer("x");
            t.check("c", expression.clone());
        });
        let default = CreateTable::new("t", |t| {
            t.integer("x").default(expression.clone());
        });
        let generated = CreateTable::new("t", |t| {
            t.integer("x").stored_as(expression.clone());
        });
        let index = CreateIndex::new("t", ["x"]).where_expr(expression.clone());
        let view = CreateView::new(
            "v",
            Select::new().select_item(SelectItem::Expr {
                expr: expression,
                alias: None,
            }),
        );
        for result in [
            check.to_sql(Dialect::Postgres),
            default.to_sql(Dialect::Postgres),
            generated.to_sql(Dialect::Postgres),
            index.to_sql(Dialect::Postgres),
            view.to_sql(Dialect::Postgres),
        ] {
            if valid {
                assert!(result.unwrap().join(" ").contains("-- tail\n)"));
            } else {
                assert!(result.is_err(), "{raw:?}");
            }
        }
    }
}
