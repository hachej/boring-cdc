#!/usr/bin/env bash
set -euo pipefail
ulimit -c 0
export TMPDIR=/var/tmp
cd "$(dirname "$0")/../.."
exec python3 scripts/e2e/article4_clickhouse.py "$@"
