#!/usr/bin/env bash
# Run the libSQL migration contract against a disposable Docker sqld.
#
# The integration test is `#[ignore]`d so a plain `cargo test` stays fixture-free.
# The container is created and removed by the test, publishes no host port, and is
# pinned by index digest in tests/live.rs. Cleartext is used only through a
# loopback proxy, matching the provider's documented local-only exception.
set -euo pipefail
export CARGO_BUILD_JOBS=2

cd "$(dirname "$0")/../.."

if ! docker info >/dev/null 2>&1; then
  echo "Docker is required for the libSQL migration integration test" >&2
  exit 1
fi

image="ghcr.io/tursodatabase/libsql-server@sha256:6dd3eb276d9d3604e4a48ac4a999a2e267814732d57d7e94c04ba71482333a67"
if ! docker image inspect "$image" >/dev/null 2>&1; then
  echo "The digest-pinned libSQL server image is not present locally: $image" >&2
  exit 1
fi

scratch_root=${TMPDIR:?Set TMPDIR to an owned scratch directory}
mkdir -p -- "$scratch_root"
list_file=$(mktemp "$scratch_root/migration-live.XXXXXX")
trap 'rm -f -- "$list_file"' EXIT
for target in live schema_migrations; do
  case "$target" in
    live) required='sqld_migration_contract lost_commit_response_requires_head_reconciliation cancelled_commit_requires_full_history_reconciliation existing_ledger_triggers_are_not_an_ownership_check compiled_driver_trigger_ledger_and_rollback' ;;
    schema_migrations) required='live_libsql_blueprint_migrations_up_down_and_flatten' ;;
  esac
  cargo test --locked -p neotales-migration-libsql --test "$target" -- --ignored --list >"$list_file"
  for name in $required; do
    grep -Fxq "$name: test" "$list_file" || { echo "Missing required live test: $name" >&2; exit 1; }
  done
  cargo test --locked -p neotales-migration-libsql --test "$target" -- --ignored 2>&1 | tee "$list_file"
  grep -Eq '^test result: ok\. [1-9][0-9]* passed; 0 failed;' "$list_file" ||
    { echo "No actual passed tests in $target" >&2; exit 1; }
  for name in $required; do
    grep -Fxq "test $name ... ok" "$list_file" || { echo "Required live test did not pass: $name" >&2; exit 1; }
  done
done
