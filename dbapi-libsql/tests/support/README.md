# Local sqld fixtures

`../live.sh` is the Tier 1 entry point. Set an owned `TMPDIR`; it selects only
`sqld`, `schema_live`, `sqld_secure` and `model_live`, verifies the ignored test
names, and requires actual nonzero passed counts from each target. Hosted tests
must use a separate target and must never be added to this allowlist.

`sqld.rs` owns the digest-pinned container and its disposable internal Docker
network. It uses `--pull never`, publishes no ports, labels ownership, resolves
the bridge address and removes owned resources on drop. The model target also
checks cleanup during unwinding. Each test's Tokio runtime owns the loopback
proxy tasks.

`sqld_secure` generates a fresh Ed25519 identity and short-lived CA/localhost
certificate. The pinned image's `/bin/sqld --help` documents `SQLD_AUTH_JWT_KEY`
as raw URL-safe base64 Ed25519 public verification material. The live test proves
that valid `EdDSA` JWTs with `exp` and `a: rw` work while absent and expired tokens
fail on that same instance. No private signing material reaches Docker.

The rustls loopback proxy proves the production client's trusted TLS path into
real JWT-protected sqld, **not** native sqld TLS or hosted Turso behavior.
Child processes receive only the selected CA via `SSL_CERT_FILE`, with
`SSL_CERT_DIR` removed; ephemeral fixture JWTs travel through stdin. Wrong root
and hostname cases must fail without forwarding to the database. No verifier
bypass, global environment mutation, persisted token or real vendor credential
is involved.

`models.rs` shares a small live schema/model subset with the TLS target. The
model target adds two-parent relation loading, soft-delete scopes, explicit
savepoint rollback after `ModelError::NotFound`, domain transaction rollback,
and committed reads through a fresh session.

The pinned server reports a duplicate key as generic `SQLITE_CONSTRAINT` (19),
not an extended unique subtype. The fork now preserves that definitive code;
the live contract must not demand `WriteOutcomeUnknown` or guess a subtype from
server text. Interrupted/disconnected writes remain conservatively unknown.

All added crypto dependencies are test-only and ring-backed. Check both libSQL
packages' normal/build/dev inverse dependency graphs for AWS-LC absence, and run
`eng/check-no-sqlx.sh` after changing this fixture.
