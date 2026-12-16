#!/usr/bin/env bash
# Build the linux/amd64 and linux/arm64 release binaries into dist/ with
# checksums. VERSION (or the first argument) sets the stamped main.version;
# COMMIT and DATE are exported into the build environment for callers that
# need them.
# Usage: scripts/release.sh [version]
# Env:   VERSION (default: dev), OUT_DIR (default: dist), COMMIT, DATE
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root"

version="${1:-${VERSION:-dev}}"
out_dir="${OUT_DIR:-dist}"
commit="${COMMIT:-$(git rev-parse HEAD 2>/dev/null || echo unknown)}"
date="${DATE:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}"

mkdir -p "$out_dir"

# Embed the web console when the web app is in the tree. SKIP_WEB=1 skips it
# (the binary then serves the built-in "not built" console page).
if [ -d web ] && [ "${SKIP_WEB:-0}" != "1" ]; then
  echo "building the web console"
  scripts/build-web.sh
fi

for arch in amd64 arm64; do
  echo "building linux/$arch version=$version commit=$commit date=$date"
  CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build \
    -trimpath \
    -ldflags "-s -w -X main.version=$version -X main.commit=$commit -X main.date=$date" \
    -o "$out_dir/hubsync_linux_$arch" ./cmd/hubsync
done

(
  cd "$out_dir"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum hubsync_linux_amd64 hubsync_linux_arm64 >SHA256SUMS
  else
    shasum -a 256 hubsync_linux_amd64 hubsync_linux_arm64 >SHA256SUMS
  fi
)
echo "release binaries written to $out_dir"
