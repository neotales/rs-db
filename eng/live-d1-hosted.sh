#!/usr/bin/env bash
set +x
set -euo pipefail
umask 077
[[ $# == 1 ]] || exit 2
case "$1" in prepare|run|cleanup) ;; *) exit 2 ;; esac
export LIVE_CLOUD_TARGET=d1 LIVE_CLOUD_PHASE="$1"
exec vjs "$(dirname -- "$0")/live-cloud.vts"
