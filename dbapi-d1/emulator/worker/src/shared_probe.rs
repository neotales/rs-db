//! Safe, small real-binding probe, reusable by the manually approved hosted harness.
//! No doubles, ModelQuery/Send bridge, retries, or unbounded reads.
use super::{check, error, iparam, text};
use neotales_dbapi::{
    Dialect, ErrorKind, FromRow, QueryOptions, TxOptions,
    local::{Pool, PoolQueryExt},
    model::Model,
    paging::{PageSize, multi::PageBudget},
    query::{Query, Select, col},
    schema::SchemaBuilder,
};
use neotales_dbapi_d1::{D1BatchStatement, D1Pool, paging::D1ReadOnlyReplaySafe};
use wasm_bindgen::JsValue;

#[neotales_dbapi::model(table = "probe_people")]
struct Person {
    id: i64,
    name: String,
    #[hidden]
    secret: String,
}

// The real lane expects 1. Only the local negative harness supplies 2, proving
// that an incorrect ordered change count cannot emit a success marker.
pub(super) async fn run(pool: &D1Pool, expected_last_change: u64) -> Result<String, JsValue> {
    let plan = SchemaBuilder::new()
        .create("probe_people", |t| {
            t.id();
            t.string("name");
            t.string("secret");
        })
        .create_index("probe_people", ["name"])
        .build();
    let sql = plan.to_sql(Dialect::D1).map_err(error)?;
    check(sql.len() == 2, "schema statement count")?;
    let mut ddl = 0;
    for statement in &sql {
        pool.execute_uncertain_async(statement, &[])
            .await
            .map_err(error)?;
        ddl += 1;
    }
    let mut statements = Vec::new();
    for (id, name) in [(1, "Ada"), (2, "Grace")] {
        statements.push(
            D1BatchStatement::new(
                "INSERT INTO probe_people (id, name, secret) VALUES (?, ?, ?)",
                vec![
                    iparam(id).map_err(error)?,
                    text(name).map_err(error)?,
                    text("hidden").map_err(error)?,
                ],
            )
            .map_err(error)?,
        );
    }
    let changes = pool
        .batch_uncertain_async(statements)
        .await
        .map_err(error)?;
    check(
        changes == [1, expected_last_change],
        "schema/model ordered batch changes",
    )?;
    let pager = pool.pager(
        "SELECT id, name, secret FROM probe_people ORDER BY id LIMIT 2",
        D1ReadOnlyReplaySafe::assert(),
        PageSize::try_from(2).map_err(error)?,
        PageBudget::new(2, 4096, 1).map_err(error)?,
    );
    let rows = pager.fetch_page_async(&[]).await.map_err(error)?;
    check(rows.len() == 2, "schema/model page count")?;
    let people = Person::from_rows(&rows).map_err(error)?;
    check(
        people[0].id == 1
            && people[0].name == "Ada"
            && people[1].id == 2
            && people[1].name == "Grace",
        "schema/model decoded order",
    )?;
    for person in &people {
        let visible = person.visible_attributes();
        check(
            visible.len() == 2 && visible.iter().all(|(name, _)| *name != "secret"),
            "hidden model attribute exposed",
        )?;
        check(
            person.secret == "hidden",
            "hidden attribute must still decode",
        )?;
    }
    let typed = Select::new()
        .from("probe_people")
        .select(col("id"))
        .filter(Person::name.eq("Ada"))
        .render(Dialect::D1)
        .map_err(error)?;
    check(
        typed.sql().contains("\"name\" = ?"),
        "typed model AST rendering",
    )?;

    // Every operation below must fail before a prepare/batch. The JS caller
    // verifies exact total dispatch counters across the whole probe.
    let rebuild = SchemaBuilder::new()
        .table("probe_people", |t| {
            t.string("name").length(64).change();
        })
        .build();
    check(
        rebuild.to_sql(Dialect::D1).unwrap_err().kind() == ErrorKind::Unsupported,
        "D1 rebuild accepted",
    )?;
    check(
        pool.schema()
            .create("forbidden", |t| {
                t.id();
            })
            .await
            .unwrap_err()
            .kind()
            == ErrorKind::Unsupported,
        "D1 live schema accepted",
    )?;
    check(
        pool.transaction(TxOptions::default(), async |_| Ok(()))
            .await
            .unwrap_err()
            .kind()
            == ErrorKind::Unsupported,
        "D1 transaction accepted",
    )?;
    check(
        pool.fetch_all_async("SELECT id FROM probe_people LIMIT 2", QueryOptions::new())
            .await
            .unwrap_err()
            .kind()
            == ErrorKind::Unsupported,
        "D1 trait fetch accepted",
    )?;
    let down = plan
        .to_down_plan()
        .ok_or_else(|| JsValue::from_str("missing down plan"))?
        .to_sql(Dialect::D1)
        .map_err(error)?;
    let mut downs = 0;
    for statement in &down {
        pool.execute_uncertain_async(statement, &[])
            .await
            .map_err(error)?;
        downs += 1;
    }
    check(downs == 2, "schema/model down statement count")?;
    Ok(format!(
        "schema-model:ddl={ddl},batch={},pager=1,models={},rejections=4,down={downs}",
        changes.len(),
        people.len()
    ))
}
