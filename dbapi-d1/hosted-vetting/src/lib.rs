//! Only the small safe Tier 1 probe is shared; no emulator doubles are shipped.
#![forbid(unsafe_code)]

use neotales_dbapi::{DbError, DbType, Parameter, Value};
use neotales_dbapi_d1::D1Pool;
use wasm_bindgen::{JsCast, prelude::*};

#[path = "../../emulator/worker/src/shared_probe.rs"]
mod shared_probe;

fn error(_: impl std::fmt::Debug) -> JsValue {
    JsValue::from_str("probe")
}
fn check(ok: bool, _: &str) -> Result<(), JsValue> {
    if ok {
        Ok(())
    } else {
        Err(JsValue::from_str("assertion"))
    }
}
fn iparam(value: i64) -> Result<Parameter, DbError> {
    Parameter::new(DbType::I64, Value::I64(value))
}
fn text(value: &str) -> Result<Parameter, DbError> {
    Parameter::new(DbType::Text, Value::Text(value.into()))
}

/// Called by index.js BEFORE it reads env.DB. Secret is deployed atomically with code.
#[wasm_bindgen]
pub fn authorize(
    method: &str,
    supplied: &str,
    expected: &str,
    run: &str,
    expected_run: &str,
    sha: &str,
    expected_sha: &str,
    expires: f64,
    now: f64,
) -> bool {
    // Constant-work comparison for the fixed 32-byte hex invocation secret.
    let mut diff = supplied.len() ^ expected.len();
    for i in 0..64 {
        diff |= usize::from(
            supplied.as_bytes().get(i).copied().unwrap_or(0)
                ^ expected.as_bytes().get(i).copied().unwrap_or(0),
        );
    }
    method == "POST"
        && expected.len() == 64
        && diff == 0
        && !run.is_empty()
        && run == expected_run
        && sha.len() == 40
        && sha == expected_sha
        && expires.is_finite()
        && now.is_finite()
        && expires > now
        && expires - now <= 3600.0
}

#[wasm_bindgen]
pub async fn hosted_probe(binding: JsValue, run: &str, cleanup: bool) -> Result<(), JsValue> {
    // Cleanup is authorized only after a terminal response, never after a lost
    // response or timeout: this claim is not a cancellation fence for live work.
    let pool = D1Pool::new(binding.unchecked_into());
    ownership_and_claim(&pool, run, cleanup).await?;
    pool.execute_uncertain_async("DROP TABLE IF EXISTS probe_people", &[])
        .await
        .map_err(error)?;
    if !cleanup {
        shared_probe::run(&pool, 1).await?;
        values(&pool).await?;
    }
    use neotales_dbapi::paging::{PageSize, multi::PageBudget};
    use neotales_dbapi_d1::paging::D1ReadOnlyReplaySafe;
    let absent = pool
        .pager(
            "SELECT name FROM sqlite_schema WHERE type='table' AND name='probe_people' LIMIT 2",
            D1ReadOnlyReplaySafe::assert(),
            PageSize::try_from(2).map_err(error)?,
            PageBudget::new(4, 8192, 2).map_err(error)?,
        )
        .fetch_page_async(&[])
        .await
        .map_err(error)?;
    // The real binding supplies an empty header. D1Pager rejects a missing header.
    check(absent.is_empty(), "cleanup")
}

async fn ownership_and_claim(pool: &D1Pool, run: &str, cleanup: bool) -> Result<(), JsValue> {
    use neotales_dbapi::paging::{PageSize, multi::PageBudget};
    use neotales_dbapi_d1::paging::D1ReadOnlyReplaySafe;
    let rows = pool
        .pager(
            "SELECT scratch FROM rs_db_vet_sentinel WHERE scratch='rs-db-exclusive' LIMIT 2",
            D1ReadOnlyReplaySafe::assert(),
            PageSize::try_from(2).map_err(error)?,
            PageBudget::new(4, 8192, 2).map_err(error)?,
        )
        .fetch_page_async(&[])
        .await
        .map_err(error)?;
    check(rows.len() == 1, "ownership")?;
    check(
        rows[0].read::<String>("scratch").map_err(error)? == "rs-db-exclusive",
        "ownership",
    )?;
    let statement = if cleanup {
        "UPDATE rs_db_vet_sentinel SET cleaned=1 WHERE scratch='rs-db-exclusive' AND run=? AND cleaned=0"
    } else {
        "UPDATE rs_db_vet_sentinel SET run=? WHERE scratch='rs-db-exclusive' AND run IS NULL"
    };
    let changed = pool
        .execute_uncertain_async(statement, &[text(run).map_err(error)?])
        .await
        .map_err(error)?;
    check(changed == 1, "one-use claim")
}

async fn values(pool: &D1Pool) -> Result<(), JsValue> {
    // A fixed, bounded real binding read checks safe integer, BLOB, NULL and empty
    // result headers without importing numeric stress tests or their fixtures.
    use neotales_dbapi::{
        Value,
        paging::{PageSize, multi::PageBudget},
    };
    use neotales_dbapi_d1::paging::D1ReadOnlyReplaySafe;
    let pager = pool.pager(
        "SELECT 9007199254740991 AS n, x'0102' AS b, NULL AS z",
        D1ReadOnlyReplaySafe::assert(),
        PageSize::try_from(2).map_err(error)?,
        PageBudget::new(4, 8192, 2).map_err(error)?,
    );
    let rows = pager.fetch_page_async(&[]).await.map_err(error)?;
    check(rows.len() == 1, "row budget")?;
    check(
        rows[0].read::<i64>("n").map_err(error)? == 9007199254740991,
        "safe integer",
    )?;
    check(
        rows[0].read::<Vec<u8>>("b").map_err(error)? == [1, 2],
        "blob",
    )?;
    check(
        matches!(rows[0].value_ref("z").map_err(error)?, Value::Null(_)),
        "null",
    )?;
    Ok(())
}
