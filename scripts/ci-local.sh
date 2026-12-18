#!/usr/bin/env bash
# Run every pull-request CI stage locally in the same order as .github/workflows/ci.yml.
# The short-simulation stage here uses the in-memory skeleton; CI runs `make sim-db`
# against a PostgreSQL 18 service instead.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root"

echo "== lint and unit =="
make lint
make test

echo "== coverage gate =="
bash scripts/coverage-gate.sh

echo "== integration =="
make itest

echo "== image and smoke =="
make image
make smoke

echo "== short simulation (in-memory skeleton) =="
make sim SEEDS="${SEEDS:-20}"

echo "ci-local: all pull-request stages passed"
