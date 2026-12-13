#!/usr/bin/env bash
# Run the SQL Server migration contract against a testcontainers-managed server.
#
# The integration test is `#[ignore]`d so a plain `cargo test` stays
# fixture-free. It starts and removes its own digest-pinned container; this
# script only checks Docker, proves the exact ignored test exists, and selects it.
set -euo pipefail

cd "$(dirname "$0")/../.."

if ! docker info >/dev/null 2>&1; then
  echo "Docker is required for the SQL Server migration integration test" >&2
  exit 1
fi

private_tmp=
if [[ -z "${TMPDIR:-}" ]]; then
  private_tmp=$(mktemp -d "${TMPDIR:-/tmp}/rs-db-live.XXXXXX")
  export TMPDIR="$private_tmp"
fi
scratch_root=$TMPDIR
mkdir -p -- "$scratch_root"
list_file=$(mktemp "$scratch_root/migration-mssql.XXXXXX")
trap 'rm -f -- "$list_file"; if [[ -n "$private_tmp" ]]; then rm -rf -- "$private_tmp"; fi' EXIT

if ! cargo test -p neotales-migration-mssql --test live -- --ignored --list >"$list_file"; then
  echo "cargo test --list failed for the migration live target" >&2
  exit 1
fi
required='mssql_migration_contract compiled_driver_batches_and_ledger'
for name in $required; do
  grep -Fxq "$name: test" "$list_file" ||
    { echo "Missing required live test: $name" >&2; exit 1; }
done

cargo test -p neotales-migration-mssql --all-targets -- --ignored --test-threads=1 2>&1 | tee "$list_file"
for name in $required; do
  grep -Fxq "test $name ... ok" "$list_file" ||
    { echo "Required live test did not pass: $name" >&2; exit 1; }
done
