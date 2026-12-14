# Manual hosted cloud vetting

**Status: not vetted.** Offline tests establish refusal and build behavior, not
hosted compatibility. Hosted evidence is collected only by a separately approved
human-run probe before a release or on demand. It never gates publishing.

## Two independent tiers

| Tier | Execution | What it proves |
| --- | --- | --- |
| 1: automated, $0 | Isolated Docker D1 Miniflare/workerd; digest-pinned Docker sqld with Ed25519 JWT, local TLS proxy and live models | Real local binding and protocol execution without cloud credentials |
| 2: manual, $0 free tiers only | Existing dedicated D1 scratch DB and Turso scratch DB | Hosted TLS, permissions, binding and service compatibility at one reviewed revision |

Tier 1 stays mandatory on every branch and PR. It does not select the hosted
Turso test. Tier 2 has only `workflow_dispatch`; it has no push, PR, schedule,
release linkage, bot dispatch, retries, caches or uploaded artifacts.

Pricing baseline reviewed for this design: **2026-12-12**, not an assertion
about an operator's account. Recheck [D1 pricing][d1], [D1 limits][limits],
[Workers Free][workers], [Turso pricing][turso] and [usage/overages][usage] before
each approval:

- Workers Free: 5M D1 rows read/day, 100k written/day, 5 GB total, 10 DBs,
  50 queries/invocation; exhausted daily quota hard-fails. Also respect Workers
  request and CPU limits. No paid Workers plan.
- Turso Free (also called Starter in help): $0, no card required, 100 DBs,
  5 GB, 500M reads/month, 10M writes/month. **Verify overages disabled**, rather
  than trusting the plan name.

Returned-row limits do not bound rows scanned or billed. DDL, index maintenance
and rolled-back writes can count. Unknown metrics are not zero.

## Approval owner and prerequisites

1. A non-self reviewer owns an exclusive scratch lease across Actions **and
   laptops**. Reserve at most one run/vendor/day; block overlaps and unresolved
   runs. Verify at least 10,000 free reads, 1,000 writes and 10 MB unused storage.
   Aim below 1,000 scanned rows and 100 billed writes including cleanup.
2. Verify a hard non-billable plan, disabled overages, dedicated otherwise-empty
   scratch DB, sentinel identity, and no unknown objects under reserved names.
   Reconcile outstanding operations before permitting pre-drop.
3. Use a clean `dev` SHA, Rust 1.100.0, VaelJS alpha.13 or alpha.15,
   Linux owner-only storage and the default repository `target`. D1 also needs
   Node 22.17.1, npm and wasm-bindgen-cli 0.2.130. Dependencies/builds are prepared
   **before** injecting secrets.
4. Protect Environments `rs-db-vet-turso` and `rs-db-vet-d1`: required non-self
   reviewers, `dev` only, no bypass. If unavailable, disable hosted Actions and
   use a reviewed terminal run; never substitute repository-level secrets.
   `workflow_dispatch` API calls can be issued by a user token, so dispatch and
   actor checks do not prove a human clicked. Protected Environments with required
   non-self reviewers are the human authorization boundary. Actions live mode
   must stay disabled if those protections cannot be verified.
5. Standard free public-repository runners or already-provisioned unmetered
   runners only. Disable paid Actions spending. No larger runners or paid caches.
6. `system-admin` provisions scoped, temporary credentials through Environment
   secrets or protected process injection. Never put values in argv, shell
   history, `.env`, source, outputs or artifacts. No tracing or provider log dumps.

Environment **names only**:

| Target | Scoped secrets | Nonsecret controls |
| --- | --- | --- |
| Turso | `TURSO_DATABASE_URL`, `TURSO_AUTH_TOKEN` (database-scoped) | `VET_CONFIRM`, `VET_APPROVAL` |
| D1 | `CLOUDFLARE_API_TOKEN`, `CLOUDFLARE_ACCOUNT_ID`, `D1_DATABASE_ID` | `VET_CONFIRM`, `VET_APPROVAL`, `VET_WORKERS_SUBDOMAIN` |
| Both | none shared | `CARGO_BUILD_JOBS`, `TMPDIR`; Actions supplies its standard event/ref/SHA/run/attempt keys |

The D1 token must permit only the approved account's ephemeral Worker deployment,
script read/delete and the necessary existing scratch binding. If that isolation
cannot be provided, do not run. No global key or management token for billing
discovery. Wrangler is locked, locally installed during preparation; no `npx`.
Its invocation-only `INVOCATION_SECRET` is generated per run and atomically
deployed, then the temporary secret file is immediately removed.
Before the authenticated POST, the launcher polls unauthenticated GETs for up to
30 seconds (at most 15 attempts). Only a JSON `403` with `stage: "refused"`
establishes edge routing and WASM readiness; this path never accesses D1.
If readiness fails, `smoke=not_started` permits `db_cleanup=complete` without SQL,
but the deployed Worker must still be removed. Non-JSON POST responses remain
`worker-outcome-unknown`, with only phase, revision and HTTP status logged.

## Permanent sentinel setup

An operator creates this once in each **approved otherwise-empty scratch DB**,
outside the harness. No DB is created by a probe:

```sql
CREATE TABLE rs_db_vet_sentinel (
  scratch TEXT PRIMARY KEY CHECK (scratch = 'rs-db-exclusive'),
  run TEXT,
  cleaned INTEGER NOT NULL DEFAULT 0 CHECK (cleaned IN (0, 1))
);
INSERT INTO rs_db_vet_sentinel (scratch) VALUES ('rs-db-exclusive');
-- Turso only: permanent one-use claims, never cleared to permit replay.
CREATE TABLE rs_db_vet_claims (
  run TEXT PRIMARY KEY,
  sha TEXT NOT NULL,
  cleaned INTEGER NOT NULL DEFAULT 0 CHECK (cleaned IN (0, 1))
);
```

Turso reserves `rs_db_vet_fixture` plus its permanent claims table. D1's shared safe probe reserves
`probe_people` and its generated name index. The D1 run marker is an atomic
conditional update of the sentinel; it is never reset by a probe. The approval
issuer may reset `run` to NULL and `cleaned` to 0 **only after** inspecting and
signing off the previous run. Never clear a marker to make a retry work.

Turso atomically inserts each run ID into `rs_db_vet_claims` before fixture
mutation. A duplicate run fails at this database-side one-use gate. Cleanup
requires the matching run and revision and claims `cleaned` once. Launcher
invocations must also match the private staged executable, manifest and journal.
Each child verifies its own executable's SHA-256 against `manifest.json`,
a fresh phase-lock nonce, the direct parent PID, and matching run, phase,
revision and manifest digest. On Linux the parent's `/proc/<ppid>/cmdline`
must also reference this repository's `eng/live-cloud.vts` (resolved canonically,
relative to the parent's cwd where needed). The launcher
removes the handoff immediately after the child exits. Direct invocations without
this handoff are refused, including from a terminal. Actions additionally
requires approval `run_id` and `sha` to match runner-provided `GITHUB_RUN_ID`
and `GITHUB_SHA`, as well as the manifest's run and revision.

### Trust boundary: authorization versus local guardrails

The external controls are the protected GitHub Environment with a required
non-self reviewer withholding a short-lived, database-scoped `TURSO_AUTH_TOKEN`
until approval; the database-side atomic one-use `rs_db_vet_claims` gate; and
the independently verified free-only, non-billable account plan with overages
disabled. These respectively control credential release, reject harness replay
across runners/laptops, and bound spending outside the local process.
Actions runner scope is meaningful within that protected workflow. These
protections must be verified before enabling hosted mode; this offline suite
does not verify Environment settings, credential scope or the account plan.

The local `phase.lock`, nonce, `manifest.json`, file permissions, executable hash
and parent-process checks are **same-UID defense in depth against accidental
invocation and CI misuse**, not a cryptographic privilege boundary. An operator
or compromised process running as the same OS user can forge files/environment,
imitate command-line arguments or change the launcher. Local files and environment
cannot prove independent human authorization against that operator. A holder of
sufficient database privileges can also alter the claims table; it is a replay
gate for the approved harness, not protection against stolen database credentials.
Keep credentials short-lived, never clear claims to retry, and revoke access after
reconciliation. A reviewed local terminal run relies on independent operator
approval and protected credential injection, not on a self-authenticating handoff.

Offline Rust tests execute the actual compiled ignored test and check specific
pre-provider refusal diagnostics for absent/forged handoffs, wrong Actions scope,
changed executable digests and a non-launcher parent. The launcher test runs the
unmodified launcher in an isolated clean repository with the actual staged
binary: the copied script's identity intentionally differs from the binary's
source repository, so the child refuses before provider access and the launcher
records quarantine and removes its locks. These are refusal tests, not evidence
of a successful hosted connection or authorization against a malicious same-UID user.

## Prepare, approve, run, cleanup

Set `CARGO_BUILD_JOBS=2` and an owned project `TMPDIR`. Keep Cargo output in the
repository's root `target` (also for the detached Worker). With **none of the
five cloud secret keys present, even empty**:

```sh
eng/live-turso-cloud.sh prepare
eng/live-d1-hosted.sh prepare
```

Each creates an owner-only `target/live-cloud-<target>` directory with a
nonsecret `manifest.json`: exact git SHA, run ID (Actions) or local random nonce,
and staged file hashes. Preparation fails rather than reuse an existing run
directory. The Turso artifact's exact ignored test list is checked; D1 gets a
locked release WASM/glue/CLI bundle and dry deployment.

The reviewer provisions a separate structured `VET_APPROVAL` for each run:

```text
target: turso | d1
sha: full reviewed git SHA
run: exact manifest run ID/nonce
run_id: Turso Actions only: exact GITHUB_RUN_ID (also equal to run)
issued: Unix seconds
expires: Unix seconds, later than now and no more than 3600 after issued
identity: lowercase SHA-256 digest of the canonical identity below
free: true
overages: false
headroom: true
scratchExclusive: true
leaseExclusive: true
unresolved: false
```

Encode that record as one JSON object, not this explanatory format. This is a
trusted human attestation, **not** a billing discovery API. The issuer independently
resolves and hashes the approved identity. Runtime compares it with parsed inputs:

- Turso: UTF-8 `turso`, newline, exact lowercase host; no trailing newline.
  Only one or two lowercase DNS labels under `turso.io` (including AWS-region
  hosts such as `demo-org.aws-us-east-1.turso.io`), `libsql://` or `https://`, default TLS
  port, root path, no userinfo/query/fragment. Native verified TLS only.
- D1: UTF-8 `d1`, newline, account ID, newline, DB UUID, newline, approved
  workers.dev subdomain label; no trailing newline.

In Actions use the known pending run ID and event SHA when setting the protected
Environment variable **before** reviewer approval. Never approve a rerun
(`GITHUB_RUN_ATTEMPT` must be 1). Locally inspect the manifest and use a real
operator terminal. Inject just one approved environment at a time, then:

```sh
VET_CONFIRM=VET-FREE-SCRATCH eng/live-turso-cloud.sh run
VET_CONFIRM=VET-FREE-SCRATCH eng/live-turso-cloud.sh cleanup
# Switch to the independently approved D1 scope.
VET_CONFIRM=VET-FREE-SCRATCH eng/live-d1-hosted.sh run
VET_CONFIRM=VET-FREE-SCRATCH eng/live-d1-hosted.sh cleanup
```

Alternatively manually dispatch **Live cloud vetting** on `dev`, select `turso`,
`d1` or `both`, and type `VET-FREE-SCRATCH`. The two protected jobs have separate
secrets and approvals. Neither receives the other's scope.

## Enforced budgets

| Limit | Turso | D1 |
| --- | --- | --- |
| Application SQL, including probes/transactions/inspection | 24 total; 18 smoke ceiling + 6 cleanup reserve | 16 total; 12 smoke + 4 cleanup reserve |
| Normal smoke | 17 statements, including drop/absence check | 12 statements, including each batch member |
| Data | 2 synthetic rows, payload ≤64 bytes | 2 synthetic rows, payload ≤64 bytes |
| Returned data | RowLimit ≤4 rows / 8 KiB | PageSize 2; PageBudget ≤4 rows / 8 KiB / 2 pages |
| Retries | 0 | 0 |
| Deadline | 90s including cleanup; outer smoke cutoff 70s | bounded deployment and 10s HTTP calls; expiry ≤1h |
| Invocation | one exact prebuilt ignored test; cleanup-only if needed | ≤2 authenticated POSTs: smoke and, only if needed, cleanup |

Turso uses one sequential lease at a time, checks the permanent sentinel and
claims the run. Normal smoke creates its reserved fixture through a tiny SchemaPlan, inserts two rows,
performs typed bounded selection, verifies rollback, commits and reads on a fresh
session, drops and independently checks absence. Only cleanup pre-drops the
reserved fixture after claiming cleanup ownership. Connection `SELECT 1`,
BEGIN/COMMIT/ROLLBACK are charged before dispatch. Protocol close is not SQL.
No Docker fallback, faults, negative auth or savepoint stress runs against cloud.

D1 authenticates method, invocation secret, run, expiry and build SHA **before**
binding access. It atomically claims the sentinel, shares the Tier 1 schema/model
probe and checks safe integer/BLOB/NULL plus an empty header. Each batch member
is charged. Outputs contain only revision, stage flags, counters and available
`meta.rows_read`/`rows_written`; raw reads lack billing metadata.

## Evidence, failures and stranded resources

Check structured output against the approved short revision, exact statement
counts and `cleanup=complete`. Check both dashboards for actual usage and free
headroom after the run. Record unavailable metadata as unknown. A successful
local build is not a hosted pass. Use distinct results: **local pass**, **hosted
pass**, **hosted failed**, **not vetted**.

Intent is journaled before mutations. `run` never replays an existing journal.
Cleanup does nothing without a journal, does not create resources, and is
attempted at most once after an interrupted run. Normal failures use a finally
cleanup; Actions `always()` is only a backstop. Primary failure is retained even
if teardown succeeds. A failed teardown fails the run.

On timeout, unknown write/commit, cancellation, failed cleanup or quota anomaly:

D1 smoke timeout, lost response or generic `quarantine` does not establish
database settlement, even after the Worker handler unwinds. SQL cleanup requires
explicit positive settlement evidence bound to the same run and revision; never
race an uncertain write with SQL cleanup. The launcher removes the ephemeral script
separately and records `worker_cleanup=removed` and
`db_cleanup=unverified_quarantined`, never `cleanup=complete`. Script removal
is not a database cancellation fence. Independent operator reconciliation must
establish termination and inspect reserved fixtures before releasing the lease.
Before any mutation, stdout records a redacted intent summary with run ID,
target, revision, Worker name or sentinel, and stage. Preserve that log if the
runner dies; journals are replaced atomically but the runner disk is ephemeral.

1. Quarantine the run and lease. Do not rerun smoke, clear the marker, delete the
   journal, or issue another approval against that DB.
2. With the recorded identity, independently inspect the sentinel and only the
   reserved fixture names. Do not enumerate/drop an account. A response lost
   after dispatch says nothing about whether it took effect.
3. Under a fresh cleanup-only human approval, reconcile the known fixture. D1
   invocation secrets are not retained across process death: the backstop removes
   the owned script but deliberately reports DB reconciliation required.
   An interrupted cleanup attempt is never automatically repeated.
4. Delete only the journal-derived `rs-db-vet-` Worker script and verify absence.
   The script-only DELETE/GET API is used; **do not use `wrangler delete`**, which
   can delete associated resources. Never delete the bound DB.
5. Revoke temporary access, clear approval, sign off usage/absence, then archive
   the nonsecret manifest/journal privately and remove the local run directory.
   Only now can the issuer release the lease and reset the D1 marker.

A runner kill bypasses traps. No cron janitor or automatic reconciliation exists.
The operator must inspect both vendor state and the journal before releasing a
lease. Do not upload private configs, raw provider output, headers, SQL or rows.

Reviewer record (nonsecret):

```text
date:
reviewer:
target:
revision:
run:
free-plan-and-disabled-overages-verified:
exclusive-lease-and-headroom-verified:
result: local pass | hosted pass | hosted failed | not vetted
statement-count:
dashboard-usage-delta: known counts | unknown
fixture-absent:
worker-absent: yes | not applicable
cleanup:
temporary-access-revoked:
evidence-expires:
```

## Free-tier fallback is mandatory

If a vendor drops its free tier, changes pricing, enables overages, or cannot be
proved non-billable: **disable that Environment/live mode, keep Tier 1 and report
“not vetted.”** Never auto-upgrade, create a trial or move hosted runs into
CI/CD. A paid exception requires a separate explicit human spending decision;
this workflow does not implement one.

[d1]: https://developers.cloudflare.com/d1/platform/pricing/
[limits]: https://developers.cloudflare.com/d1/platform/limits/
[workers]: https://developers.cloudflare.com/workers/platform/limits/
[turso]: https://turso.tech/pricing
[usage]: https://docs.turso.tech/help/usage-and-billing
