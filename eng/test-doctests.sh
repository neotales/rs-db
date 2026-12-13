#!/usr/bin/env bash
# --all-targets omits doctests. Check each package independently so an empty
# package cannot borrow another package's examples to pass the gate.
# External-service examples compile with no_run; fixture-free examples execute.
# D1 also compiles on its real wasm target, without dispatching a live request.
set -euo pipefail
cd "$(dirname "$0")/.."

group=${1:-all}
dbapi_packages=(
  neotales-dbapi neotales-dbapi-resilience neotales-dbapi-macros
  neotales-dbapi-tls neotales-mysql-wire neotales-dbapi-d1
  neotales-dbapi-sqlite neotales-dbapi-libsql neotales-dbapi-mysql
  neotales-dbapi-mariadb neotales-dbapi-mssql neotales-dbapi-clickhouse
  neotales-dbapi-postgres neotales-tokio-postgres neotales-klickhouse
  neotales-libsql
)
migration_packages=(
  neotales-migration neotales-migration-sqlite neotales-migration-libsql
  neotales-migration-postgres neotales-migration-mysql
  neotales-migration-mariadb neotales-migration-mssql
  neotales-migration-clickhouse
)
case "$group" in
  dbapi) packages=("${dbapi_packages[@]}") ;;
  migration) packages=("${migration_packages[@]}") ;;
  all) packages=("${dbapi_packages[@]}" "${migration_packages[@]}") ;;
  *) echo "usage: eng/test-doctests.sh [dbapi|migration|all]" >&2; exit 2 ;;
esac

unset NEOTALES_MIGRATION_POSTGRES_LIVE
export RUSTDOCFLAGS='-D warnings'
# Respect the caller's temporary directory, including on CI and Windows Bash.
log_file=$(mktemp)
trap 'rm -f -- "$log_file"' EXIT

check_doctests() {
  local label=$1
  shift
  if ! cargo test --doc --locked "$@" -- --list >"$log_file" 2>&1; then
    cat "$log_file"; return 1
  fi
  local count
  count=$(grep -c ': test$' "$log_file" || true)
  if [[ "$count" -eq 0 ]]; then
    cat "$log_file"
    echo "$label: no doctests found; refusing to report a pass" >&2
    return 1
  fi
  if ! cargo test --doc --locked "$@" >"$log_file" 2>&1; then
    cat "$log_file"; return 1
  fi
  if grep -Eq '[1-9][0-9]* ignored' "$log_file"; then
    cat "$log_file"
    echo "$label: ignored doctest; use no_run for service examples" >&2
    return 1
  fi
  local passed
  passed=$(awk '/^test result: ok[.]/ { total += $4 } END { print total + 0 }' "$log_file")
  if [[ "$passed" -ne "$count" ]]; then
    cat "$log_file"
    echo "$label: listed $count doctests but passed $passed; refusing to report a pass" >&2
    return 1
  fi
  printf '%s: %s doctests passed\n' "$label" "$count"
}

for package in "${packages[@]}"; do
  args=(-p "$package")
  case "$package" in
    neotales-dbapi) args+=(--all-features) ;;
    neotales-migration-clickhouse) args+=(--features experimental-native-migrations) ;;
  esac
  check_doctests "$package" "${args[@]}"
  if [[ "$package" == neotales-dbapi ]]; then
    check_doctests "$package (default features)" -p "$package"
  elif [[ "$package" == neotales-migration-clickhouse ]]; then
    check_doctests "$package (default features)" -p "$package"
  elif [[ "$package" == neotales-dbapi-d1 ]]; then
    # Both README examples are no_run, so the real wasm bodies compile
    # without requiring a Worker binding or a wasm execution runner.
    # Keep standalone_crate on D1 no_run snippets: Rust 2024 otherwise
    # merges them into a harness that rustdoc attempts to execute on wasm.
    check_doctests \
      "$package (wasm compile)" -p "$package" --target wasm32-unknown-unknown
  fi
done

if [[ "$group" == all ]]; then
  CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}" \
    check_doctests 'root README (detached consumer)' \
    --manifest-path eng/readme-doctests/Cargo.toml
fi
