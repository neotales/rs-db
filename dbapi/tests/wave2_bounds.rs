//! Public codec, binding, expression and DDL budget regressions.
use neotales_dbapi::{
    Dialect, ErrorKind, Parameter, Value,
    bind::{Params, compile},
    query::{Expr, prelude::*},
    schema::prelude::*,
    wire::decode_pg_numeric_binary_bounded,
};
use std::{cell::Cell, collections::BTreeMap};

#[test]
fn numeric_exact_character_budgets() {
    for (groups, weight, sign, scale, expected) in [
        (vec![7u16], 0i16, 0u16, 0u16, "7"),
        (vec![12, 3000], 0, 0x4000, 2, "-12.30"),
        (vec![7, 12, 3456], 2, 0, 0, "700123456"),
        (vec![1], 2, 0, 0, "100000000"),
    ] {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&u16::try_from(groups.len()).unwrap().to_be_bytes());
        bytes.extend_from_slice(&weight.to_be_bytes());
        bytes.extend_from_slice(&sign.to_be_bytes());
        bytes.extend_from_slice(&scale.to_be_bytes());
        for group in groups {
            bytes.extend_from_slice(&group.to_be_bytes());
        }
        assert_eq!(
            decode_pg_numeric_binary_bounded(&bytes, expected.len()).unwrap(),
            expected
        );
        assert_eq!(
            decode_pg_numeric_binary_bounded(&bytes, expected.len() - 1)
                .unwrap_err()
                .kind(),
            ErrorKind::Overflow
        );
    }
    assert_eq!(
        decode_pg_numeric_binary_bounded(&[0, 1, 0, 0, 0, 0, 0, 0, 0x27, 0x10], 4)
            .unwrap_err()
            .kind(),
        ErrorKind::Decode
    );
}

#[test]
fn bounded_expression_lists_stop_at_first_excess() {
    for negated in [false, true] {
        let consumed = Cell::new(0);
        let values = (0..).map(|n| {
            consumed.set(consumed.get() + 1);
            val(n)
        });
        let result = if negated {
            col("id").try_not_in_list_bounded(values, 3)
        } else {
            col("id").try_in_list_bounded(values, 3)
        };
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidArgument);
        assert_eq!(consumed.get(), 4);
    }
    assert!(col("id").try_in_list_bounded([val(1), val(2)], 2).is_ok());
    assert!(
        col("id")
            .try_not_in_list_bounded([] as [Expr; 0], 0)
            .is_ok()
    );
}

#[test]
fn d1_physical_slots_and_fragment_offsets() {
    for count in [100, 101] {
        let sql = format!("SELECT {}", vec!["?"; count].join(", "));
        let params = vec![Parameter::i64(1); count];
        let result = compile(&sql, &Params::Positional(&params), Dialect::D1);
        if count == 100 {
            assert_eq!(result.unwrap().parameters().len(), 100);
        } else {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidArgument);
        }
        let query = Select::new().select([val(0), Expr::raw(&sql, vec![Value::I64(1); count])]);
        assert_eq!(
            query.render(Dialect::D1).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
    }
    let raw = format!("COALESCE({})", vec!["?"; 99].join(", "));
    assert_eq!(
        Select::new()
            .select([val(0), Expr::raw(raw, vec![Value::I64(1); 99])])
            .render(Dialect::D1)
            .unwrap()
            .parameters()
            .len(),
        100
    );
    let named = BTreeMap::from([("v".into(), Parameter::i64(1))]);
    let indexed = [Parameter::i64(1)];
    for dialect in [Dialect::Postgres, Dialect::Mssql, Dialect::D1] {
        let repeated = format!("SELECT {}", vec!["@v"; 101].join(", "));
        let result = compile(&repeated, &Params::Named(&named), dialect);
        let repeated = format!("SELECT {}", vec!["?1"; 101].join(", "));
        let result2 = compile(&repeated, &Params::Indexed(&indexed), dialect);
        assert_eq!(result.unwrap().parameters().len(), 1);
        assert_eq!(result2.unwrap().parameters().len(), 1);
    }
}

#[test]
fn d1_segment_lists_enforce_new_physical_slot_limit() {
    use neotales_dbapi::query::{SqlQuery, SqlSegment};
    for count in [100, 101] {
        let query = SqlQuery::from_segments(vec![
            SqlSegment::Text("SELECT "),
            SqlSegment::from_list(vec![1_i64; count]),
        ]);
        let result = query.render(Dialect::D1);
        if count == 100 {
            assert_eq!(result.unwrap().parameters().len(), 100);
        } else {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidArgument);
        }
    }
}

#[test]
fn wide_merge_preserves_original_order() {
    let names = (0..300).map(|n| format!("c{n}")).collect::<Vec<_>>();
    let mut row = NamedRow::new();
    for name in &names {
        row = row.set(name.as_str(), 1);
    }
    let query = Insert::into("wide")
        .row(row)
        .on_conflict(["c0", "c299"])
        .do_update_excluded(["c299", "c1"]);
    let built = query.render(Dialect::Mssql).unwrap();
    assert_eq!(built.parameters().len(), 300);
    let columns = names
        .iter()
        .map(|n| format!("[{n}]"))
        .collect::<Vec<_>>()
        .join(", ");
    assert!(built.sql().contains(&format!("AS [s] ({columns})")));
    assert!(
        built
            .sql()
            .contains("UPDATE SET [c299] = [s].[c299], [c1] = [s].[c1]")
    );
}

#[test]
fn create_table_definition_append_is_byte_exact_in_both_branches() {
    let table = CreateTable::new("items", |t| {
        t.integer("id");
        t.string("name");
    });
    let sql = table.to_sql(Dialect::Postgres).unwrap();
    assert_eq!(
        sql,
        vec!["create table \"items\" (\"id\" integer not null, \"name\" varchar(255) not null)"]
    );
    let table = CreateTable::new("items", |t| {
        t.if_not_exists();
        t.integer("id");
        t.string("name");
    });
    assert_eq!(
        table.to_sql(Dialect::Mssql).unwrap(),
        vec![
            "if object_id('[items]', N'U') is null create table [items] ([id] int not null, [name] nvarchar(255) not null)"
        ]
    );
}
