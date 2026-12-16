#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

if ! command -v promtool >/dev/null 2>&1; then
  echo "obs-check: promtool not installed; promtool rule unit tests not run"
fi

go test -count=1 -v -run '^TestObs' ./internal/metrics/...
