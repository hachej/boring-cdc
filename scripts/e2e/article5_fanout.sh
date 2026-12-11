#!/bin/sh
set -eu
repo=$(CDPATH='' cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$repo"
export TMPDIR=/var/tmp
exec python3 scripts/e2e/article5_fanout.py "$@"
