//! Manual-only hosted evidence. Offline tests below never connect.
#![forbid(unsafe_code)]

use neotales_dbapi::{prelude::*, schema::SchemaBuilder};
use neotales_dbapi_libsql::{LibsqlConfig, LibsqlPoolProvider};
use std::{
    fmt::Write,
    future::Future,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const FIXTURE: &str = "rs_db_vet_fixture";
type Result<T> = std::result::Result<T, &'static str>;

fn host(value: &str) -> Result<String> {
    if !(value.starts_with("libsql://") || value.starts_with("https://"))
        || value.bytes().any(|b| b.is_ascii_whitespace())
    {
        return Err("endpoint");
    }
    let url = url::Url::parse(value).map_err(|_| "endpoint")?;
    let host = url.host_str().ok_or("endpoint")?;
    let prefix = host.strip_suffix(".turso.io").ok_or("endpoint")?;
    if prefix.is_empty()
        || !prefix
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.port().is_some_and(|p| p != 443)
        || !matches!(url.path(), "" | "/")
        || value.contains('@')
    {
        return Err("endpoint");
    }
    Ok(host.into())
}

fn authorize(get: impl Fn(&str) -> Option<String>, now: u64) -> Result<(String, String, bool)> {
    if get("VET_CONFIRM").as_deref() != Some("VET-FREE-SCRATCH") {
        return Err("confirmation");
    }
    let endpoint = get("TURSO_DATABASE_URL").ok_or("scope")?;
    let hostname = host(&endpoint)?;
    let token = get("TURSO_AUTH_TOKEN")
        .filter(|s| !s.is_empty())
        .ok_or("scope")?;
    let approval: serde_json::Value =
        serde_json::from_str(&get("VET_APPROVAL").ok_or("approval")?).map_err(|_| "approval")?;
    let sha = get("LIVE_CLOUD_SHA").ok_or("approval")?;
    let run = get("LIVE_CLOUD_RUN").ok_or("approval")?;
    let hash = ring::digest::digest(
        &ring::digest::SHA256,
        format!("turso\n{hostname}").as_bytes(),
    );
    let identity = hash
        .as_ref()
        .iter()
        .fold(String::new(), |mut output, byte| {
            write!(output, "{byte:02x}").expect("string formatting");
            output
        });
    let issued = approval["issued"].as_u64().ok_or("approval")?;
    let expires = approval["expires"].as_u64().ok_or("approval")?;
    if approval["target"] != "turso"
        || approval["sha"] != sha
        || approval["run"] != run
        || approval["identity"] != identity
        || issued > now
        || expires <= now
        || expires <= issued
        || expires - issued > 3600
        || approval["free"] != true
        || approval["overages"] != false
        || approval["headroom"] != true
        || approval["scratchExclusive"] != true
        || approval["leaseExclusive"] != true
        || approval["unresolved"] != false
    {
        return Err("approval");
    }
    let cleanup = match get("LIVE_CLOUD_PHASE").as_deref() {
        Some("run") => false,
        Some("cleanup") => true,
        _ => return Err("phase"),
    };
    Ok((endpoint, token, cleanup))
}

struct Budget {
    used: usize,
    start: Instant,
    phase_limit: usize,
}
impl Budget {
    fn charge(&mut self, count: usize, cleanup: bool) -> Result<()> {
        if count == 0
            || self.used + count > if cleanup { 24 } else { 18 }
            || self.used + count > self.phase_limit
            || self.start.elapsed() >= Duration::from_secs(90)
        {
            return Err("budget");
        }
        self.used += count;
        Ok(())
    }
}
fn options() -> QueryOptions {
    QueryOptions::new().row_limit(RowLimit::new(4, 8192).expect("constant row budget"))
}
fn safe<T>(r: std::result::Result<T, DbError>) -> Result<T> {
    r.map_err(|error| {
        if error.is_outcome_unknown() {
            "outcome-unknown"
        } else {
            "provider"
        }
    })
}

async fn call<T>(future: impl Future<Output = std::result::Result<T, DbError>>) -> Result<T> {
    safe(
        tokio::time::timeout(Duration::from_secs(5), future)
            .await
            .map_err(|_| "deadline")?,
    )
}
async fn sql<T>(
    budget: &mut Budget,
    cleanup: bool,
    future: impl Future<Output = std::result::Result<T, DbError>>,
) -> Result<T> {
    budget.charge(1, cleanup)?; // Charge BEFORE polling the operation, including transaction controls.
    call(future).await
}
async fn fixture(session: &mut dyn Session, budget: &mut Budget) -> Result<()> {
    let plan = SchemaBuilder::new()
        .create(FIXTURE, |t| {
            t.id();
            t.string("payload").length(64);
        })
        .build();
    let statements = safe(plan.to_sql(Dialect::Sqlite))?;
    if statements.len() != 1 {
        return Err("schema-budget");
    }
    sql(
        budget,
        false,
        session.execute_async(&statements[0], QueryOptions::new()),
    )
    .await?;
    for id in [1, 2] {
        sql(
            budget,
            false,
            session
                .insert_into(FIXTURE)
                .set("id", id)
                .set("payload", "synthetic")
                .execute(),
        )
        .await?;
    }
    let values: Vec<(String,)> = sql(
        budget,
        false,
        session
            .from(FIXTURE)
            .select("payload")
            .order_by(col("id"))
            .row_limit(RowLimit::new(4, 8192).expect("constant bound"))
            .all_as(),
    )
    .await?;
    if values != [("synthetic".into(),), ("synthetic".into(),)] {
        return Err("assertion");
    }
    // A cancelled/dropped driver transaction may dispatch a best-effort ROLLBACK.
    // Precharge it; release this reservation only after a confirmed terminal.
    budget.charge(1, false)?;
    let mut tx = sql(budget, false, session.begin_async(TxOptions::default())).await?;
    sql(
        budget,
        false,
        tx.update(FIXTURE)
            .set("payload", "rolled-back")
            .where_eq("id", 1)
            .execute(),
    )
    .await?;
    sql(budget, false, tx.rollback_async()).await?;
    budget.used -= 1;
    let row = sql(
        budget,
        false,
        session.fetch_one_async(
            "SELECT payload FROM rs_db_vet_fixture WHERE id=1",
            options(),
        ),
    )
    .await?;
    if safe(row.read::<String>("payload"))? != "synthetic" {
        return Err("rollback");
    }
    budget.charge(1, false)?;
    let mut tx = sql(budget, false, session.begin_async(TxOptions::default())).await?;
    sql(
        budget,
        false,
        tx.update(FIXTURE)
            .set("payload", "committed")
            .where_eq("id", 2)
            .execute(),
    )
    .await?;
    sql(budget, false, tx.commit_async()).await?;
    budget.used -= 1;
    Ok(())
}
async fn smoke(endpoint: String, token: String, cleanup: bool) -> Result<usize> {
    let mut budget = Budget {
        used: 0,
        start: Instant::now(),
        phase_limit: if cleanup { 6 } else { 18 },
    };
    let pool = sql(
        &mut budget,
        cleanup,
        LibsqlPoolProvider::connect(
            LibsqlConfig::remote(endpoint, token)
                .max_connections(1)
                .acquire_timeout(Duration::from_secs(5)),
        ),
    )
    .await?; // connect dispatches SELECT 1.
    let mut session = call(pool.acquire_async()).await?;
    let sentinel = sql(
        &mut budget,
        cleanup,
        session.fetch_one_async(
            "SELECT scratch FROM rs_db_vet_sentinel WHERE scratch = 'rs-db-exclusive' LIMIT 2",
            options(),
        ),
    )
    .await?;
    if safe(sentinel.read::<String>("scratch"))? != "rs-db-exclusive" {
        return Err("ownership");
    }
    sql(
        &mut budget,
        cleanup,
        session.execute_async(
            "DROP TABLE IF EXISTS rs_db_vet_fixture",
            QueryOptions::new(),
        ),
    )
    .await?;
    if !cleanup {
        fixture(session.as_mut(), &mut budget).await?;
        drop(session);
        session = call(pool.acquire_async()).await?;
        let row = sql(
            &mut budget,
            false,
            session.fetch_one_async(
                "SELECT payload FROM rs_db_vet_fixture WHERE id=2",
                options(),
            ),
        )
        .await?;
        if safe(row.read::<String>("payload"))? != "committed" {
            return Err("commit");
        }
        sql(
            &mut budget,
            true,
            session.execute_async("DROP TABLE rs_db_vet_fixture", QueryOptions::new()),
        )
        .await?;
    }
    let row = sql(&mut budget, true, session.fetch_one_async(
        "SELECT count(*) AS n FROM sqlite_schema WHERE type='table' AND name='rs_db_vet_fixture'", options()
    )).await?;
    if safe(row.read::<i64>("n"))? != 0 {
        return Err("cleanup");
    }
    Ok(budget.used)
}

#[tokio::test]
#[ignore = "requires separately approved free scratch environment"]
async fn turso_cloud_smoke() {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    let (endpoint, token, cleanup) =
        authorize(|key| std::env::var(key).ok(), now).expect("authorization refused");
    // All provider errors collapse to static categories; never print provider diagnostics.
    match tokio::time::timeout(Duration::from_secs(90), smoke(endpoint, token, cleanup)).await {
        Ok(Ok(count)) => {
            println!("{{\"stage\":\"complete\",\"statements\":{count},\"cleanup\":\"complete\"}}");
        }
        _ => panic!("hosted probe failed; reconcile without replay"),
    }
}

#[test]
fn url_allowlist() {
    assert!(host("libsql://fixture.turso.io").is_ok());
    assert!(host("https://fixture.turso.io:443").is_ok());
    for value in [
        "http://fixture.turso.io",
        "https://localhost",
        "https://fixture.turso.io:8443",
        "https://a@fixture.turso.io",
        "https://fixture.turso.io?q=x",
        "https://fixture.turso.io/#x",
        "https://fixture.turso.io/path",
        "https://fixture.turso.io.evil.invalid",
        "https://fixture.turso.io@evil.invalid",
    ] {
        assert!(host(value).is_err());
    }
}
#[test]
fn budget_reserves_cleanup() {
    let mut b = Budget {
        used: 0,
        start: Instant::now(),
        phase_limit: 24,
    };
    b.charge(18, false).unwrap();
    assert!(b.charge(1, false).is_err());
    b.charge(6, true).unwrap();
    assert!(b.charge(1, true).is_err());
    let mut expired = Budget {
        used: 0,
        start: Instant::now().checked_sub(Duration::from_secs(91)).unwrap(),
        phase_limit: 24,
    };
    assert!(expired.charge(1, true).is_err());
    assert!("synthetic".len() <= 64);
}
#[test]
fn missing_authority_never_connects() {
    assert!(authorize(|_| None, 1).is_err());
    assert!(
        authorize(
            |k| (k == "VET_CONFIRM").then(|| "VET-FREE-SCRATCH".into()),
            1
        )
        .is_err()
    );
    assert!(
        authorize(
            |k| Some(
                match k {
                    "VET_CONFIRM" => "VET-FREE-SCRATCH",
                    "TURSO_DATABASE_URL" => "libsql://fixture.turso.io",
                    "TURSO_AUTH_TOKEN" => "synthetic",
                    _ => "",
                }
                .into()
            ),
            1
        )
        .is_err()
    );
}

#[test]
fn approval_binds_identity_and_refuses_paid_or_stale_runs() {
    let hash = ring::digest::digest(&ring::digest::SHA256, b"turso\nfixture.turso.io");
    let identity = hash
        .as_ref()
        .iter()
        .fold(String::new(), |mut output, byte| {
            write!(output, "{byte:02x}").unwrap();
            output
        });
    let approval = serde_json::json!({
        "target": "turso", "sha": "synthetic-sha", "run": "synthetic-run",
        "identity": identity, "issued": 900, "expires": 1200,
        "free": true, "overages": false, "headroom": true,
        "scratchExclusive": true, "leaseExclusive": true, "unresolved": false
    });
    let check = |record: &serde_json::Value| {
        authorize(
            |key| {
                Some(match key {
                    "VET_CONFIRM" => "VET-FREE-SCRATCH".into(),
                    "TURSO_DATABASE_URL" => "libsql://fixture.turso.io".into(),
                    "TURSO_AUTH_TOKEN" => "synthetic".into(),
                    "LIVE_CLOUD_SHA" => "synthetic-sha".into(),
                    "LIVE_CLOUD_RUN" => "synthetic-run".into(),
                    "LIVE_CLOUD_PHASE" => "run".into(),
                    "VET_APPROVAL" => record.to_string(),
                    _ => return None,
                })
            },
            1000,
        )
    };
    assert!(check(&approval).is_ok());
    for (key, value) in [
        ("free", serde_json::json!(false)),
        ("overages", serde_json::json!(true)),
        ("headroom", serde_json::json!(false)),
        ("expires", serde_json::json!(999)),
        ("expires", serde_json::json!(5000)),
        ("identity", serde_json::json!("wrong")),
        ("run", serde_json::json!("other")),
        ("sha", serde_json::json!("other")),
        ("scratchExclusive", serde_json::json!(false)),
        ("unresolved", serde_json::json!(true)),
    ] {
        let mut edited = approval.clone();
        edited[key] = value;
        assert!(check(&edited).is_err());
    }
}

#[tokio::test]
async fn exhausted_budget_refuses_before_polling() {
    let mut b = Budget {
        used: 18,
        start: Instant::now(),
        phase_limit: 18,
    };
    let dispatched = std::cell::Cell::new(false);
    let result = sql(&mut b, false, async {
        dispatched.set(true);
        Ok(())
    })
    .await;
    assert!(result.is_err());
    assert!(!dispatched.get());
    assert_eq!(b.used, 18);
}
