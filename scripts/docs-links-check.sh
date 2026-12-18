#!/usr/bin/env bash
# Verify relative Markdown links, repo paths mentioned in code spans, and
# `make <target>` references in the top-level docs.
# Usage: scripts/docs-links-check.sh
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root"

mapfile -t files < <(
  printf '%s\n' README.md docs/README.md docs/cli.md CHANGELOG.md
  find docs/runbooks -maxdepth 1 -type f -name '*.md' | sort
  find docs/design -maxdepth 1 -type f -name '*.md' | sort
)

fail=0
link_count=0
path_count=0
make_count=0

is_remote() {
  case "$1" in
    http://* | https://* | mailto:* | "#"*) return 0 ;;
  esac
  return 1
}

for f in "${files[@]}"; do
  if [ ! -f "$f" ]; then
    echo "FAIL missing doc file: $f" >&2
    fail=1
    continue
  fi
  dir=$(dirname "$f")

  # Relative Markdown links: [text](target)
  while IFS=: read -r line raw; do
    [ -n "${raw:-}" ] || continue
    target=${raw#*](}
    target=${target%)}
    if is_remote "$target"; then
      continue
    fi
    target=${target%%#*}
    target=${target%%\?*}
    if [ -z "$target" ]; then
      continue
    fi
    link_count=$((link_count + 1))
    if [ "${target#/}" != "$target" ]; then
      resolved="$root$target"
    else
      resolved="$dir/$target"
    fi
    if [ ! -e "$resolved" ]; then
      echo "FAIL $f:$line relative link target does not exist: $target" >&2
      fail=1
    fi
  done < <(grep -onE '\]\([^)]+\)' "$f" || true)

  # Backticked repo-relative paths (e.g. `deploy/`, `internal/hub`).
  while IFS= read -r token; do
    [ -n "${token:-}" ] || continue
    path_count=$((path_count + 1))
    if [ ! -e "$token" ]; then
      echo "FAIL $f references missing path: $token" >&2
      fail=1
    fi
  done < <(
    grep -oE '`(docs|deploy|scripts|internal|cmd|test|sql|migrations|assets|bin|dist|\.github)/[A-Za-z0-9._/-]*`' "$f" \
      | tr -d '`' | sed 's/[.,;:]$//' | sort -u || true
  )

  # `make <target>` references.
  while IFS= read -r target; do
    [ -n "${target:-}" ] || continue
    make_count=$((make_count + 1))
    if ! grep -qE "^${target}:([^=]|$)" Makefile; then
      echo "FAIL $f references missing make target: $target" >&2
      fail=1
    fi
  done < <(grep -oE '\bmake[[:space:]]+[A-Za-z0-9_-]+' "$f" | awk '{print $2}' | sort -u || true)
done

if [ "$fail" -ne 0 ]; then
  exit 1
fi
echo "docs-links-check: $link_count relative links, $path_count paths, $make_count make targets OK"
