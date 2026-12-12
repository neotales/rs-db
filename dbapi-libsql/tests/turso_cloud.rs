//! Manual-only hosted evidence. Offline tests below never connect.
#![forbid(unsafe_code)]

use neotales_dbapi::{prelude::*, schema::SchemaBuilder};
use neotales_dbapi_libsql::{LibsqlConfig, LibsqlPoolProvider};
use std::{
    fmt::Write,
    future::Future,
    io::IsTerminal,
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

fn manual_context(get: &impl Fn(&str) -> Option<String>, terminal: bool) -> Result<()> {
    if get("GITHUB_ACTIONS").is_some() || get("CI").is_some() {
        if get("GITHUB_ACTIONS").as_deref() != Some("true")
            || get("GITHUB_EVENT_NAME").as_deref() != Some("workflow_dispatch")
            || get("GITHUB_REF").as_deref() != Some("refs/heads/dev")
            || get("GITHUB_RUN_ATTEMPT").as_deref() != Some("1")
            || get("GITHUB_RUN_ID") != get("LIVE_CLOUD_RUN")
            || get("GITHUB_ACTOR").is_none_or(|actor| actor.is_empty() || actor.ends_with("[bot]"))
            || get("GITHUB_ACTOR") != get("GITHUB_TRIGGERING_ACTOR")
        {
            return Err("manual-context");
        }
    } else if !terminal {
        return Err("operator-terminal");
    }
    Ok(())
}

fn journal_ownership(get: &impl Fn(&str) -> Option<String>, cleanup: bool) -> Result<bool> {
    let Some(path) = get("LIVE_CLOUD_JOURNAL") else {
        if get("LIVE_CLOUD_LOCK").is_some() {
            return Err("journal");
        }
        return Ok(false);
    };
    let path = std::path::Path::new(&path);
    let parent = path.parent().ok_or("journal")?;
    let lock = get("LIVE_CLOUD_LOCK").ok_or("journal")?;
    if path.file_name().and_then(|s| s.to_str()) != Some("journal.json")
        || std::path::Path::new(&lock) != parent.join("phase.lock")
        || !std::fs::symlink_metadata(&lock)
            .map_err(|_| "journal")?
            .is_file()
    {
        return Err("journal");
    }
    let bytes = std::fs::read(path).map_err(|_| "journal")?;
    let j: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| "journal")?;
    if j["target"] != "turso"
        || j["sha"].as_str() != get("LIVE_CLOUD_SHA").as_deref()
        || j["run"].as_str() != get("LIVE_CLOUD_RUN").as_deref()
        || j["resourceOwned"] != true
        || j["cleanupAttempted"] != cleanup
        || (!cleanup && j["state"] != "intent")
        || j["cleanup"] == "complete"
    {
        return Err("journal");
    }
    Ok(true)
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

async fn claim(
    session: &mut dyn Session,
    budget: &mut Budget,
    run: &str,
    sha: &str,
    cleanup: bool,
) -> Result<()> {
    let statement = if cleanup {
        "UPDATE rs_db_vet_claims SET cleaned=1 WHERE run=?1 AND sha=?2 AND cleaned=0"
    } else {
        "INSERT INTO rs_db_vet_claims (run, sha, cleaned) VALUES (?1, ?2, 0)"
    };
    let count = sql(
        budget,
        cleanup,
        session.sql(statement).bind(run).bind(sha).execute(),
    )
    .await?;
    if count != 1 {
        return Err("run-ownership");
    }
    Ok(())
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
async fn smoke(
    endpoint: String,
    token: String,
    cleanup: bool,
    run: &str,
    sha: &str,
) -> Result<usize> {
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
    claim(session.as_mut(), &mut budget, run, sha, cleanup).await?;
    if cleanup {
        sql(
            &mut budget,
            cleanup,
            session.execute_async(
                "DROP TABLE IF EXISTS rs_db_vet_fixture",
                QueryOptions::new(),
            ),
        )
        .await?;
    }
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
    let get = |key: &str| std::env::var(key).ok();
    let launched = journal_ownership(&get, cleanup).expect("journal ownership refused");
    manual_context(&get, std::io::stdin().is_terminal() || launched)
        .expect("manual context refused");
    let run = get("LIVE_CLOUD_RUN").expect("run");
    let sha = get("LIVE_CLOUD_SHA").expect("sha");
    // All provider errors collapse to static categories; never print provider diagnostics.
    match tokio::time::timeout(
        Duration::from_secs(90),
        smoke(endpoint, token, cleanup, &run, &sha),
    )
    .await
    {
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
fn manual_context_refuses_automatic_ci_and_retries() {
    let approved = [
        ("GITHUB_ACTIONS", "true"),
        ("CI", "true"),
        ("GITHUB_EVENT_NAME", "workflow_dispatch"),
        ("GITHUB_REF", "refs/heads/dev"),
        ("GITHUB_RUN_ATTEMPT", "1"),
        ("GITHUB_ACTOR", "reviewer"),
        ("GITHUB_TRIGGERING_ACTOR", "reviewer"),
        ("GITHUB_RUN_ID", "synthetic-run"),
        ("LIVE_CLOUD_RUN", "synthetic-run"),
    ];
    let get = |key: &str| {
        approved
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| (*v).to_owned())
    };
    assert!(manual_context(&get, false).is_ok());
    for (key, value) in [
        ("GITHUB_EVENT_NAME", "push"),
        ("GITHUB_EVENT_NAME", "pull_request"),
        ("GITHUB_EVENT_NAME", "schedule"),
        ("GITHUB_EVENT_NAME", "workflow_run"),
        ("GITHUB_REF", "refs/heads/main"),
        ("GITHUB_RUN_ATTEMPT", "2"),
        ("GITHUB_ACTIONS", "false"),
        ("GITHUB_ACTOR", "automation[bot]"),
        ("GITHUB_TRIGGERING_ACTOR", "other"),
        ("GITHUB_RUN_ID", "other"),
    ] {
        assert!(
            manual_context(
                &|k| if k == key { Some(value.into()) } else { get(k) },
                true
            )
            .is_err()
        );
    }
    assert!(manual_context(&|k| (k == "CI").then(|| "true".into()), true).is_err());
    assert!(manual_context(&|_| None, false).is_err());
    assert!(manual_context(&|_| None, true).is_ok());
}

#[test]
fn launcher_journal_must_own_the_exact_run_phase_and_lock() {
    let directory = tempfile::tempdir().unwrap();
    let journal = directory.path().join("journal.json");
    let lock = directory.path().join("phase.lock");
    let record = serde_json::json!({
        "target": "turso", "sha": "synthetic-sha", "run": "synthetic-run",
        "state": "intent", "resourceOwned": true, "cleanupAttempted": false, "cleanup": "pending"
    });
    let get = |key: &str| match key {
        "LIVE_CLOUD_JOURNAL" => Some(journal.to_str().unwrap().into()),
        "LIVE_CLOUD_LOCK" => Some(lock.to_str().unwrap().into()),
        "LIVE_CLOUD_SHA" => Some("synthetic-sha".into()),
        "LIVE_CLOUD_RUN" => Some("synthetic-run".into()),
        _ => None,
    };
    std::fs::write(&journal, record.to_string()).unwrap();
    assert!(journal_ownership(&get, false).is_err());
    std::fs::write(&lock, "").unwrap();
    assert_eq!(journal_ownership(&get, false), Ok(true));
    assert!(journal_ownership(&get, true).is_err());
    for (key, value) in [
        ("run", serde_json::json!("other")),
        ("sha", serde_json::json!("other")),
        ("target", serde_json::json!("d1")),
        ("resourceOwned", serde_json::json!(false)),
        ("state", serde_json::json!("complete")),
        ("cleanup", serde_json::json!("complete")),
    ] {
        let mut edited = record.clone();
        edited[key] = value;
        std::fs::write(&journal, edited.to_string()).unwrap();
        assert!(journal_ownership(&get, false).is_err());
    }
}

#[tokio::test]
async fn direct_run_id_replay_is_rejected_at_database_boundary() {
    use neotales_dbapi_sqlite::{SqliteConfig, SqlitePoolProvider};
    let pool = SqlitePoolProvider::connect(SqliteConfig::new(":memory:").max_connections(1))
        .await
        .unwrap();
    pool.execute_async("CREATE TABLE rs_db_vet_claims (run TEXT PRIMARY KEY, sha TEXT NOT NULL, cleaned INTEGER NOT NULL)", QueryOptions::new()).await.unwrap();
    let mut session = pool.acquire_async().await.unwrap();
    let mut budget = Budget {
        used: 0,
        start: Instant::now(),
        phase_limit: 24,
    };
    claim(
        session.as_mut(),
        &mut budget,
        "synthetic-run",
        "synthetic-sha",
        false,
    )
    .await
    .unwrap();
    assert!(
        claim(
            session.as_mut(),
            &mut budget,
            "synthetic-run",
            "synthetic-sha",
            false
        )
        .await
        .is_err()
    );
    assert!(
        claim(
            session.as_mut(),
            &mut budget,
            "synthetic-run",
            "other-sha",
            true
        )
        .await
        .is_err()
    );
    claim(
        session.as_mut(),
        &mut budget,
        "synthetic-run",
        "synthetic-sha",
        true,
    )
    .await
    .unwrap();
    assert!(
        claim(
            session.as_mut(),
            &mut budget,
            "synthetic-run",
            "synthetic-sha",
            true
        )
        .await
        .is_err()
    );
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
