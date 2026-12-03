#!/usr/bin/env bash
# Verify that the SQLite runtime and migration packages pull zero SQLx into any dependency graph.
set -euo pipefail

cd "$(dirname "$0")/.."

packages=(
  neotales-dbapi-sqlite
  neotales-migration-sqlite
)

for package in "${packages[@]}"; do
  tree="$(cargo tree --offline -p "$package" --no-default-features -e normal,dev,build)"
  if grep -Eiq '(^|[[:space:]])sqlx([[:space:]]|-[[:alnum:]_.-]+[[:space:]])' <<<"$tree"; then
    echo "SQLx unexpectedly appears in the dependency graph for $package" >&2
    exit 1
  fi
  tree_default="$(cargo tree --offline -p "$package" -e normal,dev,build)"
  if grep -Eiq '(^|[[:space:]])sqlx([[:space:]]|-[[:alnum:]_.-]+[[:space:]])' <<<"$tree_default"; then
    echo "SQLx unexpectedly appears in the default dependency graph for $package" >&2
    exit 1
  fi
  echo "$package dependency graphs: SQLx absent"
done

cargo check --offline \
  -p neotales-dbapi-sqlite \
  -p neotales-migration-sqlite \
  --no-default-features \
  --lib
