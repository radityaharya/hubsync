#!/usr/bin/env bash
# Build the web console and copy the output into internal/console/webui/dist.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

if ! command -v node >/dev/null 2>&1; then
	echo "build-web.sh: node is not installed or not on PATH" >&2
	exit 1
fi
if ! command -v npm >/dev/null 2>&1; then
	echo "build-web.sh: npm is not installed or not on PATH" >&2
	exit 1
fi

if [ ! -d "$root/web" ]; then
	echo "build-web.sh: web/ directory not found at $root/web" >&2
	exit 1
fi

cd "$root/web"
npm ci
npm run build

src="$root/web/dist"
if [ ! -d "$src" ]; then
	echo "build-web.sh: web/dist was not produced by npm run build" >&2
	exit 1
fi

dst="$root/internal/console/webui/dist"
mkdir -p "$dst"

# Replace the dist contents, keeping the tracked .keep placeholder.
find "$dst" -mindepth 1 -maxdepth 1 ! -name .keep -exec rm -rf {} +
cp -a "$src/." "$dst/"
touch "$dst/.keep"
