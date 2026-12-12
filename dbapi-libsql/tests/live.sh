#!/usr/bin/env bash
# Run the remote libSQL/Turso provider contract against a disposable Docker sqld.
#
# The integration test is `#[ignore]`d so a plain `cargo test` stays fixture-free.
# The container is created and removed by the test, publishes no host port, and is
# pinned by index digest in tests/support/sqld.rs. Cleartext is used only through a
# loopback proxy, matching the provider's documented local-only exception.
set -euo pipefail
export CARGO_BUILD_JOBS=2

cd "$(dirname "$0")/../.."

if ! docker info >/dev/null 2>&1; then
  echo "Docker is required for the libSQL provider integration test" >&2
  exit 1
fi

image="ghcr.io/tursodatabase/libsql-server@sha256:6dd3eb276d9d3604e4a48ac4a999a2e267814732d57d7e94c04ba71482333a67"
if ! docker image inspect "$image" >/dev/null 2>&1; then
  echo "The digest-pinned libSQL server image is not present locally: $image" >&2
  exit 1
fi

scratch_root=${TMPDIR:?Set TMPDIR to an owned scratch directory}
mkdir -p -- "$scratch_root"
list_file=$(mktemp "$scratch_root/sqld-live.XXXXXX")
trap 'rm -f -- "$list_file"' EXIT
# Deliberately enumerate targets: future cloud tests must never enter Tier 1.
for target in sqld schema_live sqld_secure model_live; do
  case "$target" in
    sqld) required='sqld_remote_contract sqld_sql_page_source_contract sqld_fetch_bounds_before_materializing_the_whole_result' ;;
    schema_live) required='libsql_schema_builder_live_contract' ;;
    sqld_secure) required='sqld_authenticated_tls_contract' ;;
    model_live) required='sqld_model_live_contract sqld_fixture_cleanup_after_failure' ;;
  esac
  cargo test --locked -p neotales-dbapi-libsql --test "$target" -- --ignored --list >"$list_file"
  for name in $required; do
    grep -Fxq "$name: test" "$list_file" || { echo "Missing required live test: $name" >&2; exit 1; }
  done
  cargo test --locked -p neotales-dbapi-libsql --test "$target" -- --ignored 2>&1 | tee "$list_file"
  grep -Eq '^test result: ok\. [1-9][0-9]* passed; 0 failed;' "$list_file" ||
    { echo "No actual passed tests in $target" >&2; exit 1; }
  for name in $required; do
    grep -Fxq "test $name ... ok" "$list_file" || { echo "Required live test did not pass: $name" >&2; exit 1; }
  done
done
