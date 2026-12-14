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
        || value
            .bytes()
            .any(|b| !(b.is_ascii_lowercase() || b.is_ascii_digit() || b":/.-".contains(&b)))
    {
        return Err("endpoint");
    }
    let url = url::Url::parse(value).map_err(|_| "endpoint")?;
    let host = url.host_str().ok_or("endpoint")?;
    // URL parsing normalizes dot paths and some ports; authorize the original
    // spelling too, matching the launcher's root-only, optional :443 grammar.
    let authority = value
        .strip_prefix("libsql://")
        .or_else(|| value.strip_prefix("https://"))
        .ok_or("endpoint")?;
    let authority = authority.strip_suffix('/').unwrap_or(authority);
    if authority.strip_suffix(":443").unwrap_or(authority) != host {
        return Err("endpoint");
    }
    let prefix = host.strip_suffix(".turso.io").ok_or("endpoint")?;
    let labels: Vec<_> = prefix.split('.').collect();
    if !(1..=2).contains(&labels.len())
        || !labels.iter().all(|label| {
            (1..=63).contains(&label.len())
                && label.as_bytes()[0].is_ascii_alphanumeric()
                && label.as_bytes()[label.len() - 1].is_ascii_alphanumeric()
                && label
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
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

fn manual_context(
    get: &impl Fn(&str) -> Option<String>,
    terminal: bool,
    launched: bool,
) -> Result<()> {
    if get("GITHUB_ACTIONS").is_some() || get("CI").is_some() {
        if get("GITHUB_ACTIONS").as_deref() != Some("true")
            || get("GITHUB_EVENT_NAME").as_deref() != Some("workflow_dispatch")
            || get("GITHUB_REF").as_deref() != Some("refs/heads/dev")
            || get("GITHUB_RUN_ATTEMPT").as_deref() != Some("1")
            || get("GITHUB_RUN_ID") != get("LIVE_CLOUD_RUN")
            || get("GITHUB_ACTOR").is_none_or(|actor| actor.is_empty() || actor.ends_with("[bot]"))
            || get("GITHUB_ACTOR") != get("GITHUB_TRIGGERING_ACTOR")
            || !launched
            || get("GITHUB_SHA").is_none()
            || get("GITHUB_SHA") != get("LIVE_CLOUD_SHA")
        {
            return Err("manual-context");
        }
    } else if !terminal && !launched {
        return Err("operator-terminal");
    }
    Ok(())
}

fn journal_ownership(get: &impl Fn(&str) -> Option<String>, cleanup: bool) -> Result<bool> {
    #[cfg(unix)]
    {
        let parent_pid = std::os::unix::process::parent_id();
        journal_ownership_at(
            get,
            cleanup,
            &std::env::current_exe().map_err(|_| "journal")?,
            parent_pid,
        )?;
        launcher_parent(parent_pid)?;
        Ok(true)
    }
    #[cfg(not(unix))]
    {
        let _ = (get, cleanup);
        Err("launcher-platform")
    }
}

// Same-UID accidental-invocation guard, NOT authentication of a local operator.
#[cfg(target_os = "linux")]
fn launcher_parent(parent_pid: u32) -> Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let launcher = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../eng/live-cloud.vts")
        .canonicalize()
        .map_err(|_| "launcher-identity")?;
    let proc = std::path::Path::new("/proc").join(parent_pid.to_string());
    let cmdline = std::fs::read(proc.join("cmdline")).map_err(|_| "launcher-identity")?;
    let cwd = std::fs::read_link(proc.join("cwd")).map_err(|_| "launcher-identity")?;
    if !cmdline.split(|b| *b == 0).skip(1).any(|arg| {
        !arg.is_empty()
            && cwd
                .join(std::ffi::OsStr::from_bytes(arg))
                .canonicalize()
                .is_ok_and(|path| path == launcher)
    }) {
        return Err("launcher-identity");
    }
    Ok(())
}

#[cfg(all(unix, not(target_os = "linux")))]
fn launcher_parent(_: u32) -> Result<()> {
    Err("launcher-platform")
}

fn sha256(bytes: &[u8]) -> String {
    ring::digest::digest(&ring::digest::SHA256, bytes)
        .as_ref()
        .iter()
        .fold(String::new(), |mut output, byte| {
            write!(output, "{byte:02x}").expect("string formatting");
            output
        })
}

// Private branching boundary, exercised offline without connecting or DB replay.
#[cfg(unix)]
fn journal_ownership_at(
    get: &impl Fn(&str) -> Option<String>,
    cleanup: bool,
    executable: &std::path::Path,
    parent_pid: u32,
) -> Result<bool> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let path = get("LIVE_CLOUD_JOURNAL").ok_or("journal")?;
    let path = std::path::Path::new(&path);
    let parent = path.parent().ok_or("journal")?;
    let lock = get("LIVE_CLOUD_LOCK").ok_or("journal")?;
    let directory = std::fs::symlink_metadata(parent).map_err(|_| "journal")?;
    let executable = std::fs::canonicalize(executable).map_err(|_| "journal")?;
    if path.file_name().and_then(|s| s.to_str()) != Some("journal.json")
        || std::path::Path::new(&lock) != parent.join("phase.lock")
        || !parent.is_absolute()
        || std::fs::canonicalize(parent).map_err(|_| "journal")? != parent
        || !directory.is_dir()
        || directory.permissions().mode() & 0o077 != 0
        || executable != parent.join("stage/turso_cloud")
    {
        return Err("journal");
    }
    let manifest_path = parent.join("manifest.json");
    for file in [path, std::path::Path::new(&lock), manifest_path.as_path()] {
        let metadata = std::fs::symlink_metadata(file).map_err(|_| "journal")?;
        if !metadata.is_file()
            || metadata.permissions().mode() & 0o777 != 0o600
            || metadata.uid() != directory.uid()
        {
            return Err("journal");
        }
    }
    if std::fs::metadata(&executable).map_err(|_| "journal")?.uid() != directory.uid() {
        return Err("journal");
    }
    let stage = std::fs::symlink_metadata(parent.join("stage")).map_err(|_| "journal")?;
    if !stage.is_dir() || stage.permissions().mode() & 0o077 != 0 || stage.uid() != directory.uid()
    {
        return Err("journal");
    }
    let manifest_bytes = std::fs::read(manifest_path).map_err(|_| "journal")?;
    let manifest: serde_json::Value =
        serde_json::from_slice(&manifest_bytes).map_err(|_| "journal")?;
    let handoff: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&lock).map_err(|_| "journal")?)
            .map_err(|_| "journal")?;
    let token = get("LIVE_CLOUD_HANDOFF_TOKEN").ok_or("journal")?;
    let phase = if cleanup { "cleanup" } else { "run" };
    if token.len() != 64
        || !token.bytes().all(|b| b.is_ascii_hexdigit())
        || handoff["nonce"] != token
        || parent_pid == 0
        || handoff["launcher_pid"].as_u64() != Some(u64::from(parent_pid))
        || handoff["phase"] != phase
        || get("LIVE_CLOUD_PHASE").as_deref() != Some(phase)
        || handoff["run_id"].as_str() != get("LIVE_CLOUD_RUN").as_deref()
        || handoff["revision"].as_str() != get("LIVE_CLOUD_SHA").as_deref()
        || handoff["manifest_digest"] != sha256(&manifest_bytes)
        || manifest["sha"] != handoff["revision"]
        || manifest["run"] != handoff["run_id"]
        || manifest["target"] != "turso"
        || manifest["hashes"]["turso_cloud"]
            != sha256(&std::fs::read(executable).map_err(|_| "journal")?)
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
    // Runner-provided scope is independent of the local handoff files. It is
    // authoritative only inside protected Actions, not against a same-UID caller.
    if get("GITHUB_ACTIONS").as_deref() == Some("true")
        && (get("GITHUB_RUN_ID").is_none()
            || approval["run_id"].as_str() != get("GITHUB_RUN_ID").as_deref()
            || get("GITHUB_RUN_ID").as_deref() != Some(run.as_str())
            || get("GITHUB_SHA").is_none()
            || approval["sha"].as_str() != get("GITHUB_SHA").as_deref())
    {
        return Err("approval-actions");
    }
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
    manual_context(&get, std::io::stdin().is_terminal(), launched).expect("manual context refused");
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
    assert!(host("libsql://demo-org.aws-us-east-1.turso.io").is_ok());
    assert!(host("https://demo-org.turso.io").is_ok());
    assert!(host("libsql://a.region-1.turso.io:443/").is_ok());
    assert!(host(&format!("https://{}.turso.io", "a".repeat(63))).is_ok());
    assert!(host(&format!("https://{}.turso.io", "a".repeat(64))).is_err());
    assert!(host("libsql://fixture.turso.io").is_ok());
    assert!(host("https://fixture.turso.io:443").is_ok());
    for value in [
        "libsql://a.b.c.turso.io",
        "libsql://demo..turso.io",
        "libsql://-bad.aws-us-east-1.turso.io",
        "libsql://bad-.turso.io",
        "https://Demo.turso.io",
        "libsql://demo.AWS-us-east-1.turso.io",
        "http://fixture.turso.io",
        "https://localhost",
        "https://fixture.turso.io:8443",
        "https://a@fixture.turso.io",
        "https://fixture.turso.io?q=x",
        "https://fixture.turso.io/#x",
        "https://fixture.turso.io/path",
        "https://fixture.turso.io/.",
        "https://fixture.turso.io:0443",
        "libsql://a.bad-.turso.io",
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
        ("GITHUB_SHA", "synthetic-sha"),
        ("LIVE_CLOUD_SHA", "synthetic-sha"),
    ];
    let get = |key: &str| {
        approved
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| (*v).to_owned())
    };
    assert!(manual_context(&get, false, true).is_ok());
    assert!(manual_context(&get, true, false).is_err());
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
        ("GITHUB_SHA", "other"),
    ] {
        assert!(
            manual_context(
                &|k| if k == key { Some(value.into()) } else { get(k) },
                true,
                true
            )
            .is_err()
        );
    }
    assert!(manual_context(&|k| (k == "CI").then(|| "true".into()), true, true).is_err());
    assert!(manual_context(&|_| None, false, false).is_err());
    assert!(manual_context(&|_| None, true, false).is_ok());
}

#[cfg(unix)]
struct LauncherFixture {
    directory: tempfile::TempDir,
    journal: std::path::PathBuf,
    lock: std::path::PathBuf,
    executable: std::path::PathBuf,
    record: serde_json::Value,
    handoff: serde_json::Value,
}

#[cfg(unix)]
fn private_write(path: &std::path::Path, text: &str) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::write(path, text).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
}

#[cfg(unix)]
fn launcher_fixture() -> LauncherFixture {
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir().unwrap();
    std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let journal = directory.path().join("journal.json");
    let lock = directory.path().join("phase.lock");
    let executable = directory.path().join("stage/turso_cloud");
    std::fs::create_dir(executable.parent().unwrap()).unwrap();
    std::fs::set_permissions(
        executable.parent().unwrap(),
        std::fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    std::fs::write(&executable, b"offline-binary").unwrap();
    let manifest_path = directory.path().join("manifest.json");
    let manifest = serde_json::json!({
        "target": "turso", "sha": "synthetic-sha", "run": "synthetic-run",
        "hashes": { "turso_cloud": sha256(b"offline-binary") }
    })
    .to_string();
    let nonce = "a".repeat(64);
    let handoff = serde_json::json!({
        "nonce": nonce, "launcher_pid": std::os::unix::process::parent_id(),
        "phase": "run", "run_id": "synthetic-run", "revision": "synthetic-sha",
        "manifest_digest": sha256(manifest.as_bytes())
    });
    private_write(&manifest_path, &manifest);
    let record = serde_json::json!({
        "target": "turso", "sha": "synthetic-sha", "run": "synthetic-run",
        "state": "intent", "resourceOwned": true, "cleanupAttempted": false, "cleanup": "pending"
    });
    LauncherFixture {
        directory,
        journal,
        lock,
        executable,
        record,
        handoff,
    }
}

#[cfg(unix)]
impl LauncherFixture {
    #[cfg(target_os = "linux")]
    fn subprocess(
        &self,
        executable: &std::path::Path,
        approval: &serde_json::Value,
    ) -> std::process::Command {
        let mut command = std::process::Command::new(executable);
        command.env_clear().args([
            "--ignored",
            "--exact",
            "turso_cloud_smoke",
            "--test-threads=1",
            "--nocapture",
        ]);
        for key in [
            "LIVE_CLOUD_JOURNAL",
            "LIVE_CLOUD_LOCK",
            "LIVE_CLOUD_SHA",
            "LIVE_CLOUD_RUN",
            "LIVE_CLOUD_PHASE",
            "LIVE_CLOUD_HANDOFF_TOKEN",
            "GITHUB_ACTIONS",
            "CI",
            "GITHUB_EVENT_NAME",
            "GITHUB_REF",
            "GITHUB_RUN_ATTEMPT",
            "GITHUB_ACTOR",
            "GITHUB_TRIGGERING_ACTOR",
            "GITHUB_RUN_ID",
            "GITHUB_SHA",
        ] {
            command.env(key, self.get(key).unwrap());
        }
        command.env("CARGO_BUILD_JOBS", "2");
        if let Some(tmpdir) = std::env::var_os("TMPDIR") {
            command.env("TMPDIR", tmpdir);
        }
        command
            .env("VET_CONFIRM", "VET-FREE-SCRATCH")
            .env("TURSO_DATABASE_URL", "libsql://fixture.turso.io")
            .env("TURSO_AUTH_TOKEN", "synthetic")
            .env("VET_APPROVAL", approval.to_string());
        command
    }

    fn get(&self, key: &str) -> Option<String> {
        match key {
            "LIVE_CLOUD_JOURNAL" => Some(self.journal.to_str().unwrap().into()),
            "LIVE_CLOUD_LOCK" => Some(self.lock.to_str().unwrap().into()),
            "LIVE_CLOUD_SHA" | "GITHUB_SHA" => Some("synthetic-sha".into()),
            "LIVE_CLOUD_RUN" | "GITHUB_RUN_ID" => Some("synthetic-run".into()),
            "LIVE_CLOUD_PHASE" => Some("run".into()),
            "LIVE_CLOUD_HANDOFF_TOKEN" => Some("a".repeat(64)),
            "GITHUB_ACTIONS" | "CI" => Some("true".into()),
            "GITHUB_EVENT_NAME" => Some("workflow_dispatch".into()),
            "GITHUB_REF" => Some("refs/heads/dev".into()),
            "GITHUB_RUN_ATTEMPT" => Some("1".into()),
            "GITHUB_ACTOR" | "GITHUB_TRIGGERING_ACTOR" => Some("reviewer".into()),
            _ => None,
        }
    }

    fn check(&self, get: &impl Fn(&str) -> Option<String>, cleanup: bool) -> Result<()> {
        let launched = journal_ownership_at(
            get,
            cleanup,
            &self.executable,
            std::os::unix::process::parent_id(),
        )?;
        manual_context(get, false, launched)
    }
}

#[test]
#[cfg(unix)]
fn launcher_journal_must_own_the_exact_run_phase_and_lock() {
    let fixture = launcher_fixture();
    let LauncherFixture {
        journal,
        lock,
        executable: _,
        record,
        handoff,
        ..
    } = &fixture;
    let get = |key: &str| fixture.get(key);
    let check = |get: &dyn Fn(&str) -> Option<String>, cleanup| {
        let get = |key: &str| get(key);
        fixture.check(&get, cleanup)
    };
    private_write(journal, &record.to_string());
    assert!(check(&get, false).is_err());
    private_write(lock, "");
    assert!(check(&get, false).is_err(), "empty lock is not ownership");
    private_write(lock, &handoff.to_string());
    assert!(check(&get, false).is_ok());
    assert!(check(&get, true).is_err());
    for (key, value) in [
        ("nonce", serde_json::json!("b".repeat(64))),
        ("launcher_pid", serde_json::json!(0)),
        ("launcher_pid", serde_json::json!(std::process::id())),
        ("phase", serde_json::json!("cleanup")),
        ("run_id", serde_json::json!("stale-run")),
        ("revision", serde_json::json!("stale-sha")),
        ("manifest_digest", serde_json::json!("stale-manifest")),
    ] {
        let mut edited = handoff.clone();
        edited[key] = value;
        private_write(lock, &edited.to_string());
        assert!(check(&get, false).is_err(), "{key}");
    }
    private_write(lock, &handoff.to_string());
    for key in [
        "LIVE_CLOUD_HANDOFF_TOKEN",
        "GITHUB_SHA",
        "LIVE_CLOUD_LOCK",
        "LIVE_CLOUD_JOURNAL",
    ] {
        assert!(
            check(&|k| if k == key { None } else { get(k) }, false).is_err(),
            "{key}"
        );
        assert!(
            check(
                &|k| if k == key {
                    Some("mismatched".into())
                } else {
                    get(k)
                },
                false
            )
            .is_err(),
            "{key}"
        );
    }
    assert!(
        journal_ownership_at(&get, false, journal, std::os::unix::process::parent_id()).is_err()
    );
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
        private_write(journal, &edited.to_string());
        assert!(check(&get, false).is_err());
    }
    private_write(journal, &record.to_string());
    std::fs::remove_file(journal).unwrap();
    assert!(check(&get, false).is_err());
}

#[test]
#[cfg(unix)]
fn launcher_cleanup_handoff_and_private_staging_are_verified() {
    use std::os::unix::fs::PermissionsExt;
    let fixture = launcher_fixture();
    let LauncherFixture {
        journal,
        lock,
        executable,
        record,
        handoff,
        ..
    } = &fixture;
    let get = |key: &str| fixture.get(key);
    let check = |get: &dyn Fn(&str) -> Option<String>, cleanup| {
        let get = |key: &str| get(key);
        fixture.check(&get, cleanup)
    };
    let mut cleanup_record = record.clone();
    cleanup_record["cleanupAttempted"] = serde_json::json!(true);
    let mut cleanup_handoff = handoff.clone();
    cleanup_handoff["phase"] = serde_json::json!("cleanup");
    private_write(journal, &cleanup_record.to_string());
    private_write(lock, &cleanup_handoff.to_string());
    assert!(
        check(
            &|k| if k == "LIVE_CLOUD_PHASE" {
                Some("cleanup".into())
            } else {
                get(k)
            },
            true
        )
        .is_ok()
    );
    private_write(lock, &handoff.to_string());
    private_write(journal, &record.to_string());
    std::fs::write(executable, b"modified").unwrap();
    assert!(check(&get, false).is_err());
    std::fs::write(executable, b"offline-binary").unwrap();
    std::fs::set_permissions(lock, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(check(&get, false).is_err());
    private_write(lock, &handoff.to_string());
    std::fs::set_permissions(
        fixture.directory.path(),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    assert!(check(&get, false).is_err());
}

#[test]
#[cfg(target_os = "linux")]
fn actual_compiled_subprocess_refuses_before_provider_connection() {
    use std::os::unix::fs::PermissionsExt;
    let fixture = launcher_fixture();
    let current = std::env::current_exe().unwrap();
    std::fs::copy(&current, &fixture.executable).unwrap();
    std::fs::set_permissions(&fixture.executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let manifest_path = fixture.directory.path().join("manifest.json");
    let manifest = serde_json::json!({
        "target": "turso", "sha": "synthetic-sha", "run": "synthetic-run",
        "hashes": { "turso_cloud": sha256(&std::fs::read(&current).unwrap()) }
    });
    private_write(&manifest_path, &manifest.to_string());
    let mut handoff = fixture.handoff.clone();
    handoff["launcher_pid"] = serde_json::json!(std::process::id());
    handoff["manifest_digest"] = serde_json::json!(sha256(manifest.to_string().as_bytes()));
    private_write(&fixture.journal, &fixture.record.to_string());
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let approval = serde_json::json!({
        "target": "turso", "sha": "synthetic-sha", "run": "synthetic-run",
        "run_id": "synthetic-run", "identity": sha256(b"turso\nfixture.turso.io"),
        "issued": now, "expires": now + 600, "free": true, "overages": false,
        "headroom": true, "scratchExclusive": true, "leaseExclusive": true, "unresolved": false
    });
    for case in [
        "no-handoff",
        "wrong-run",
        "wrong-sha",
        "empty-lock",
        "direct",
        "wrong-digest",
    ] {
        private_write(&fixture.lock, &handoff.to_string());
        private_write(&manifest_path, &manifest.to_string());
        let mut command = fixture.subprocess(
            if case == "no-handoff" {
                &current
            } else {
                &fixture.executable
            },
            &approval,
        );
        match case {
            "no-handoff" => {
                command.env_remove("LIVE_CLOUD_JOURNAL");
            }
            "wrong-run" => {
                command.env("GITHUB_RUN_ID", "other");
            }
            "wrong-sha" => {
                command.env("GITHUB_SHA", "other");
            }
            "empty-lock" => private_write(&fixture.lock, ""),
            "wrong-digest" => {
                let mut changed = manifest.clone();
                changed["hashes"]["turso_cloud"] = serde_json::json!("0".repeat(64));
                private_write(&manifest_path, &changed.to_string());
                let mut changed_handoff = handoff.clone();
                changed_handoff["manifest_digest"] =
                    serde_json::json!(sha256(changed.to_string().as_bytes()));
                private_write(&fixture.lock, &changed_handoff.to_string());
            }
            _ => {}
        }
        let output = command.output().unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!output.status.success(), "{case}");
        // Assert the actual pre-provider refusal, not merely a nonzero exit
        // (which could also mean a provider connection was attempted and failed).
        let refusal = if matches!(case, "wrong-run" | "wrong-sha") {
            "authorization refused: \"approval-actions\""
        } else if case == "direct" {
            "journal ownership refused: \"launcher-identity\""
        } else {
            "journal ownership refused: \"journal\""
        };
        assert!(
            text.contains(refusal),
            "{case}: missing pre-provider refusal"
        );
        assert!(!text.contains("hosted probe failed"), "{case}");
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

#[test]
fn actions_authorization_uses_runner_scope_not_just_handoff_scope() {
    let now = 1000;
    let approval = serde_json::json!({
        "target": "turso", "sha": "synthetic-sha", "run": "synthetic-run",
        "run_id": "synthetic-run", "identity": sha256(b"turso\nfixture.turso.io"),
        "issued": 900, "expires": 1200, "free": true, "overages": false,
        "headroom": true, "scratchExclusive": true, "leaseExclusive": true, "unresolved": false
    });
    let get = |key: &str| {
        Some(
            match key {
                "VET_CONFIRM" => "VET-FREE-SCRATCH",
                "TURSO_DATABASE_URL" => "libsql://fixture.turso.io",
                "TURSO_AUTH_TOKEN" => "synthetic",
                "GITHUB_ACTIONS" => "true",
                "LIVE_CLOUD_SHA" | "GITHUB_SHA" => "synthetic-sha",
                "LIVE_CLOUD_RUN" | "GITHUB_RUN_ID" => "synthetic-run",
                "LIVE_CLOUD_PHASE" => "run",
                _ => return None,
            }
            .to_owned(),
        )
    };
    let check = |record: &serde_json::Value, key: &str, value: Option<&str>| {
        authorize(
            |k| {
                if k == "VET_APPROVAL" {
                    Some(record.to_string())
                } else if k == key {
                    value.map(str::to_owned)
                } else {
                    get(k)
                }
            },
            now,
        )
    };
    assert!(check(&approval, "", None).is_ok());
    for key in ["GITHUB_RUN_ID", "GITHUB_SHA"] {
        for value in [None, Some("other")] {
            assert_eq!(check(&approval, key, value), Err("approval-actions"));
        }
    }
    for key in ["run_id", "sha"] {
        let mut missing = approval.clone();
        missing.as_object_mut().unwrap().remove(key);
        assert_eq!(check(&missing, "", None), Err("approval-actions"));
        let mut changed = approval.clone();
        changed[key] = serde_json::json!("other");
        assert_eq!(check(&changed, "", None), Err("approval-actions"));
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
