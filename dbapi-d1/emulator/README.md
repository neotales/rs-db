# Local D1 binding suite (not hosted conformance)

This builds Rust Wasm and exercises the actual local Miniflare D1 binding through the
explicit uncertain write API. It checks positional values, float and large-integer rejection,
SQLite storage classes and arithmetic, rollback, and that all DBAPI pool operations fail before
dispatch. A successful real batch checks both safe integer endpoints, their returned changes and
stored values; rejected positive and negative out-of-range batch values must not dispatch or write
an earlier statement. A deterministic binding double tests dropping before poll, dropping after dispatch,
rejected promises, reacquisition, clones and batches. The double demonstrates that uncertain
operations may continue or be followed by more operations; it does not prove cancellation or
binding isolation. The separate D1-specific uncertain API has no DBAPI session guarantee.

The paging probes exercise the D1-only requery API through instrumented bindings: a keyset
sequence with typed bindings, page/row/byte bounds, an empty page, a placeholder mismatch before
dispatch, a missing table, a rejected promise, a promise that never settles, malformed raw results,
and an actual null cell. The malformed double omits the header, supplies an empty header, returns a
non-array, and supplies an `undefined` cell and an array hole; all are `Decode`. A plain `null` cell
is preserved as a SQL null. An empty `SELECT` is also checked through the real binding: the pinned
binding returns the column header even for zero rows, so it yields an empty page; a result without
that header is only produced by the malformed double. The sequence's final non-empty page is short
and the follow-up request is empty, which ends it; the wrappers assert
that the one fixed SQL is prepared once per page and never rewritten, that no request follows an
error, and that no request follows a dropped stream. The pending probe only demonstrates that
dropping does not dispatch again; it does not prove cancellation, and the promise may still settle
later. Raw decoding checks BLOB bytes, a non-integral float, a safe integer, unsafe-integer
rejection, and positional column order with integer-named aliases. A synthetic raw result supplies
`9007199254740992n`, `9007199254740993n`, an out-of-range BigInt, and non-safe Number literals, so
the JavaScript-aware decoder is exercised in wasm: an in-range BigInt is accepted exactly, an
out-of-range BigInt is rejected, and a Number past the safe boundary is rejected rather than
rounded. The local binding returns a BLOB as a plain JavaScript number array and an infinite `REAL`
as SQL NULL; the decoder handles the former and does not claim to recover the latter. A hosted
binding may represent either differently.

Integral float parameters, including signed zero, are rejected before dispatch. The local D1
binding stored integer parameters as REAL in columns with no affinity; SQL affinity can change
the result. Do not rely on an exact SQL storage class. The binding represents `CAST(1 AS REAL)`
and `CAST(1 AS INTEGER)` as equal JavaScript numbers. `numeric_to_f64` is a fallible explicit
conversion; it cannot recover type or precision lost before Rust sees a number. A green local
run does not establish hosted behavior.

`worker/src/shared_probe.rs` is the small reusable real-binding schema/model probe:
render and execute a table and index using `SchemaPlan::to_sql(Dialect::D1)` and
`execute_uncertain_async`, batch two named records and verify ordered changes, fetch
a bounded fixed SQL page with `D1ReadOnlyReplaySafe::assert()`, decode `#[model]`
records through `FromRow`, and check `visible_attributes` hides only the marked field.
It checks typed AST rendering, executes the down plan, and rejects rebuild, live local
schema, transaction and trait fetch operations before dispatch. This does **not**
claim that D1 supports `pool.model()` execution or DBAPI sessions.

Install dependencies separately, with network access, using `npm ci --ignore-scripts
--no-audit --no-fund` in this directory. The lock pins Miniflare and its transitive packages.
Then, on Linux with Rust 1.100.0 including the
wasm32-unknown-unknown target, and wasm-bindgen-cli 0.2.130:

```sh
mkdir -p /path/to/owned/tmp /path/to/owned/target
D1_ISOLATION_MODE=unshare TMPDIR=/path/to/owned/tmp CARGO_TARGET_DIR=/path/to/owned/target ./run.sh
```

Namespace mode requires working `unshare -Urn` and `ip`; it retains the local locked
`node_modules` installation. Docker mode (used by CI) installs matching Linux npm
dependencies inside the reviewed Node 22.17.1 glibc image during preparation:

```sh
docker pull "$(cat node-image.txt)"
D1_ISOLATION_MODE=docker TMPDIR=/path/to/owned/tmp CARGO_TARGET_DIR=/path/to/owned/target ./run.sh
```

`node-image.txt` pins the OCI index digest resolved from `node:22.17.1-bookworm-slim`.
Execution uses `--pull=never --network none --read-only --cap-drop=ALL`,
`no-new-privileges`, the caller's UID/GID, a read-only staging bind and a bounded
256 MiB temporary filesystem. Only `test.mjs`, locked Linux dependencies and generated
glue are mounted, never the repository or Docker socket. Docker's writable `/tmp`
is container-only; the caller's staging and logs stay under its owned `TMPDIR`.
Preparation may access the dependency registries; the locked Rust build is offline.
No credentials or Cloudflare account are used. With no explicit mode, the launcher
selects namespaces only when available, otherwise Docker, and fails if neither works.
There is no connected fallback or warning-success skip.

Both modes assert loopback-only interfaces, executable workerd, `cf: false`, ephemeral
D1 state and actual successful `dispatchFetch`. Exact success markers include
nonzero real-binding counters (`D1_REAL_BINDING_OK`) and per-probe counts
(`D1_SCHEMA_MODEL_OK`). Missing binding or a deliberately wrong expected change count
must fail without either marker. CI runs these negative harness checks too.
Two GiB free space and caller ownership are checked on both designated filesystems.
The harness removes staging, glue and logs on exit. Miniflare's
[D1 documentation](https://developers.cloudflare.com/workers/testing/miniflare/storage/d1/)
describes the binding setup.
