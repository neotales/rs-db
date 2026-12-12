#!/usr/bin/env bash
# Preparation may download pinned dependencies; execution is always network-isolated.
set -euo pipefail
cd "$(dirname "$0")"
: "${TMPDIR:?Set TMPDIR to an owned, disk-guarded directory}"
: "${CARGO_TARGET_DIR:?Set CARGO_TARGET_DIR to an owned, disk-guarded directory}"
export CARGO_BUILD_JOBS=2
for directory in "$TMPDIR" "$CARGO_TARGET_DIR"; do
  test -d "$directory" && test -O "$directory" && test -w "$directory"
  [[ $(df -Pk "$directory" | awk 'NR==2 {print $4}') -ge 2097152 ]]
done
[[ "$(wasm-bindgen --version)" == 'wasm-bindgen 0.2.130' ]]
image=$(cat node-image.txt)
mode=${D1_ISOLATION_MODE:-}
if [[ -z "$mode" ]]; then
  if unshare -Urn true >/dev/null 2>&1; then mode=unshare; else mode=docker; fi
fi
case "$mode" in unshare|docker) ;; *) echo 'D1_ISOLATION_MODE must be unshare or docker' >&2; exit 1 ;; esac
stage=$(mktemp -d "$TMPDIR/d1-stage.XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT
mkdir "$stage/glue"
cp test.mjs "$stage/test.mjs"
cp package.json package-lock.json "$stage/"
if [[ "$mode" = docker ]]; then
  # Never pull implicitly. The caller/CI explicitly prepares this reviewed digest.
  docker image inspect "$image" >/dev/null
  docker run --rm --pull=never --cap-drop=ALL --security-opt=no-new-privileges \
    --user "$(id -u):$(id -g)" --mount "type=bind,src=$stage,dst=/probe" -w /probe \
    -e HOME=/tmp -e TMPDIR=/tmp "$image" npm ci --ignore-scripts --no-audit --no-fund
else
  test -x node_modules/.bin/workerd
  cp -a node_modules "$stage/"
fi
test -x "$stage/node_modules/.bin/workerd"
rm "$stage/package.json" "$stage/package-lock.json"
# Fetch is preparation, before the isolated runtime. Builds must use the lock offline.
cargo fetch --locked --manifest-path worker/Cargo.toml
cargo +1.100.0 build --locked --offline --manifest-path worker/Cargo.toml --target wasm32-unknown-unknown
wasm-bindgen --target web --out-dir "$stage/glue" "$CARGO_TARGET_DIR/wasm32-unknown-unknown/debug/d1_emulator_worker.wasm"
cp index.js "$stage/glue/"
run_probe() {
  if [[ "$mode" = docker ]]; then
    docker run --rm --pull=never --network none --read-only --cap-drop=ALL \
      --security-opt=no-new-privileges --user "$(id -u):$(id -g)" \
      --tmpfs /tmp:rw,nosuid,nodev,size=256m --mount "type=bind,src=$stage,dst=/probe,readonly" \
      -w /probe -e HOME=/tmp -e TMPDIR=/tmp -e D1_GLUE_DIR=/probe/glue \
      -e D1_ISOLATION_MODE=docker -e D1_NEGATIVE_CASE="${1:-}" "$image" node test.mjs
  else
    # Fresh user/network namespace, only loopback. No connected fallback.
    (cd "$stage"; D1_GLUE_DIR="$stage/glue" D1_ISOLATION_MODE=unshare D1_NEGATIVE_CASE="${1:-}" \
      unshare -Urn sh -c 'ip link set lo up; exec node test.mjs')
  fi
}
log="$stage/result.log"
run_probe 2>&1 | tee "$log"
grep -Fxq 'D1_REAL_BINDING_OK probes=2 prepares=7 batches=1' "$log"
grep -Fxq 'D1_SCHEMA_MODEL_OK ddl=2 batch=2 pager=1 models=2 rejections=4 down=2' "$log"
for negative in wrong-changes missing-binding; do
  if run_probe "$negative" >"$stage/negative.log" 2>&1; then
    echo "Negative D1 harness case unexpectedly passed: $negative" >&2
    exit 1
  fi
  if grep -Eq 'D1_REAL_BINDING_OK|D1_SCHEMA_MODEL_OK' "$stage/negative.log"; then
    echo "Negative D1 harness emitted a success marker" >&2
    exit 1
  fi
  case "$negative" in
    wrong-changes) grep -Fq 'schema/model ordered batch changes' "$stage/negative.log" ;;
    missing-binding) grep -Fq 'D1 binding missing' "$stage/negative.log" ;;
  esac
  echo "D1_NEGATIVE_OK $negative"
done
