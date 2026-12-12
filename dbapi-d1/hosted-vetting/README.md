# Manual D1 scratch Worker

Detached, unpublished WASM package. It is **not** an automated hosted test or a
workspace member. See [the operator runbook](../../docs/live-cloud-testing.md).
No hosted evidence has been collected by the offline checks.

`src/lib.rs` includes the **same file** as the Tier 1 Worker:
`../emulator/worker/src/shared_probe.rs`. The JS boundary authenticates through
Rust before looking up `env.DB`; it meters actual dispatches, including every
statement inside a batch. The shared probe renders schema, exercises uncertain
writes and typed bounded reads, and runs its down plan. Only synthetic values
are used. No emulator doubles ship in the Worker.

The permanent operator-created sentinel has one row. Claiming its nullable `run`
field is atomic; an already-claimed run cannot replay the smoke. `cleaned` gates
one additional cleanup invocation. Neither marker is reset by the Worker.
The approval issuer resets them only after independent reconciliation.

Limits: 12 smoke statements plus 4 reserved cleanup statements, two rows,
payloads below 64 bytes, page size 2, at most 4 rows / 8 KiB / 2 pages, two
authenticated invocations. `raw()` does not expose billing metadata; missing
usage is reported as unknown, never zero. The shared probe uses tighter read
bounds where possible.

Wrangler is pinned in `package-lock.json`. Preparation runs a dry deployment;
live deployment uses the prebuilt bundle and atomically supplies the invocation
secret via `--secrets-file`. Previews, metrics and observability are disabled.
No routes, cron triggers, DB creation or automatic retries are permitted.
Cleanup deletes only the recorded Worker script via the documented script-only
API, **never** `wrangler delete`, and checks that the script is absent. The bound
database is never deleted.

Offline checks:

```sh
export CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR="$PWD/target"
# Set TMPDIR to an owned project scratch directory before running.
cargo check --locked --manifest-path dbapi-d1/hosted-vetting/Cargo.toml --target wasm32-unknown-unknown
cargo build --locked --release --manifest-path dbapi-d1/hosted-vetting/Cargo.toml --target wasm32-unknown-unknown
mkdir -p target/live-cloud-offline/glue
wasm-bindgen --target web --out-dir target/live-cloud-offline/glue target/wasm32-unknown-unknown/release/d1_hosted_vetting.wasm
cp dbapi-d1/hosted-vetting/index.js target/live-cloud-offline/index.js
D1_HOSTED_OFFLINE_STAGE="$PWD/target/live-cloud-offline" node --test dbapi-d1/hosted-vetting/offline.test.mjs
```

These local binding checks use the existing emulator's locked Miniflare install
and deny Worker egress. They never deploy or use a hosted identity.
