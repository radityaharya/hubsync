#!/usr/bin/env bash
# Run every pull-request CI stage locally in the same order as .github/workflows/ci.yml.
# Spec section 12: "make ci runs every pull-request stage locally in the same order".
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

echo "== short simulation =="
make sim SEEDS="${SEEDS:-20}"

echo "ci-local: all pull-request stages passed"
