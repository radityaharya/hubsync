#!/usr/bin/env bash
# Plain-bash tests for scripts/coverage-gate.sh.
# Spec section 12: line coverage >= 85% on outbox, apply, wire, route, capture.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
gate="$here/coverage-gate.sh"

if [ ! -f "$gate" ]; then
  echo "FAIL: $gate does not exist" >&2
  exit 1
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

pass=0
fail=0

ok() { echo "PASS: $1"; pass=$((pass + 1)); }
bad() { echo "FAIL: $1" >&2; fail=$((fail + 1)); }

# Temp Go module with three fake packages.
mod="$tmp/mod"
mkdir -p "$mod/internal/empty" "$mod/internal/full" "$mod/internal/low"
cat > "$mod/go.mod" <<'EOF'
module example.com/fakemod

go 1.23
EOF

# (a) empty package: no Go files at all.
: > "$mod/internal/empty/.gitkeep"

# (b) fully covered package.
cat > "$mod/internal/full/full.go" <<'EOF'
package full

func Add(a, b int) int {
	return a + b
}
EOF
cat > "$mod/internal/full/full_test.go" <<'EOF'
package full

import "testing"

func TestAdd(t *testing.T) {
	if Add(2, 3) != 5 {
		t.Fatal("bad sum")
	}
}
EOF

# (c) low coverage package.
cat > "$mod/internal/low/low.go" <<'EOF'
package low

func Sign(n int) string {
	if n > 0 {
		return "pos"
	}
	if n < 0 {
		return "neg"
	}
	return "zero"
}
EOF
cat > "$mod/internal/low/low_test.go" <<'EOF'
package low

import "testing"

func TestSignPositive(t *testing.T) {
	if Sign(1) != "pos" {
		t.Fatal("bad sign")
	}
}
EOF

# (a) no Go files in the package: SKIP, exit 0.
set +e
out_a=$(cd "$mod" && bash "$gate" internal/empty 2>&1)
rc_a=$?
set -e
if [ "$rc_a" -eq 0 ] && printf '%s\n' "$out_a" | grep -q "SKIP"; then
  ok "empty package prints SKIP and exits 0"
else
  bad "empty package: rc=$rc_a output=$out_a"
fi

# (b) full coverage: exit 0.
set +e
out_b=$(cd "$mod" && bash "$gate" internal/full 2>&1)
rc_b=$?
set -e
if [ "$rc_b" -eq 0 ]; then
  ok "full coverage package exits 0"
else
  bad "full coverage package: rc=$rc_b output=$out_b"
fi

# (c) low coverage below COVERAGE_MIN=85: non-zero exit.
set +e
out_c=$(cd "$mod" && COVERAGE_MIN=85 bash "$gate" internal/low 2>&1)
rc_c=$?
set -e
if [ "$rc_c" -ne 0 ]; then
  ok "low coverage package fails the gate (exit $rc_c)"
else
  bad "low coverage package unexpectedly passed: output=$out_c"
fi

echo "coverage-gate_test: $pass passed, $fail failed"
[ "$fail" -eq 0 ]
