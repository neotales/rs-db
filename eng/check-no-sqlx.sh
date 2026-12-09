#!/usr/bin/env bash
# Verify that zero workspace packages pull SQLx into normal, dev, or build dependency graphs.
set -euo pipefail

cd "$(dirname "$0")/.."

packages=(
  neotales-dbapi
  neotales-dbapi-resilience
  neotales-dbapi-macros
  neotales-dbapi-tls
  neotales-mysql-wire
  neotales-dbapi-clickhouse
  neotales-dbapi-d1
  neotales-dbapi-libsql
  neotales-dbapi-mariadb
  neotales-dbapi-mssql
  neotales-dbapi-mysql
  neotales-dbapi-postgres
  neotales-dbapi-sqlite
  neotales-klickhouse
  neotales-libsql
  neotales-migration
  neotales-migration-clickhouse
  neotales-migration-libsql
  neotales-migration-mariadb
  neotales-migration-mssql
  neotales-migration-mysql
  neotales-migration-postgres
  neotales-migration-sqlite
  neotales-tokio-postgres
)

for package in "${packages[@]}"; do
  tree="$(cargo tree --offline -p "$package" -e normal,dev,build)"
  if grep -Eiq '(^|[[:space:]])sqlx([[:space:]]|-[[:alnum:]_.-]+[[:space:]])' <<<"$tree"; then
    echo "SQLx unexpectedly appears in dependency graph for $package" >&2
    exit 1
  fi
  echo "$package dependency graph (normal/dev/build): SQLx absent"
done
