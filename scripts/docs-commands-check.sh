#!/usr/bin/env bash
# Verify every `hubsync <command...>` reference in the docs resolves to a real
# CLI command. Each prefix is checked with `hubsync ... --help`: the command
# must exit 0 and the referenced tokens must resolve through the command's
# actual subcommand tree (Cobra exits 0 for an unknown subcommand with --help,
# so the exit code alone is not enough). Placeholders in angle brackets and
# flags are skipped.
# Usage: scripts/docs-commands-check.sh
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root"

# Operator docs. Frozen design snapshots (docs/spec.md, docs/security.md,
# docs/architecture.md, docs/benchmarks/ and docs/spec.md) are owned
# by other documents and are not checked here.
mapfile -t files < <(
  find docs -type f -name '*.md' \
    ! -path 'docs/spec.md' \
    ! -path 'docs/security.md' \
    ! -path 'docs/architecture.md' \
    ! -path 'docs/benchmarks/*' \
    ! -path 'docs/spec.md*' \
    | sort
  printf '%s\n' README.md deploy/seed/README.md CHANGELOG.md
)

tmp_bin=$(mktemp)
trap 'rm -f "$tmp_bin"' EXIT
CGO_ENABLED=0 go build -trimpath -o "$tmp_bin" ./cmd/hubsync

extract_file() {
  local f=$1
  # Inline code spans such as `hubsync admin batch list --status failed`.
  grep -oE '`hubsync [^`]+`' "$f" 2>/dev/null | sed 's/^`//; s/`$//' || true
  # Fenced code blocks: lines whose first word is hubsync.
  awk '
    /^[[:space:]]*```/ {
      in_block = !in_block
      # A ```text block quotes command output: only "$ hubsync ..." lines in it
      # are commands, a bare "hubsync dev ..." line is output.
      text_block = in_block && ($0 ~ /```text/)
      next
    }
    in_block {
      line = $0
      sub(/^[[:space:]]+/, "", line)
      had_prompt = (line ~ /^\$[[:space:]]+/)
      sub(/^\$[[:space:]]+/, "", line)
      if (text_block && !had_prompt) next
      if (line ~ /^hubsync[[:space:]]/) print line
    }
  ' "$f"
}

prefixes=$(
  for f in "${files[@]}"; do
    [ -f "$f" ] || continue
    extract_file "$f"
  done | awk '
    {
      n = split($0, t, /[[:space:]]+/)
      prefix = ""
      for (i = 2; i <= n; i++) {
        w = t[i]
        # Stop at flags, shell redirection/continuation and placeholders.
        if (w ~ /^-/ || w ~ /^</ || w ~ /^\[/ || w ~ /^>/ || w ~ /^\|/ || w ~ /^\\/ || w == "..." || w == "…") break
        # Positional arguments (ID, BATCH_ID, up|down|status) are not commands.
        if (w !~ /^[a-z][a-z0-9-]*$/) break
        prefix = prefix " " w
      }
      sub(/^ /, "", prefix)
      if (prefix == "") next
      print prefix
    }
  ' | sort -u
)

# available_subcommands prints the subcommand names listed in a help text.
available_subcommands() {
  printf '%s\n' "$1" | awk '
    /^Available Commands:/ { in_cmd = 1; next }
    in_cmd && (/^[[:space:]]*$/ || /^Flags:/ || /^Global Flags:/) { exit }
    in_cmd && /^  [a-z0-9][a-z0-9_-]*[[:space:]]/ { print $1 }
  '
}

fail=0
count=0
while IFS= read -r prefix; do
  [ -n "$prefix" ] || continue
  count=$((count + 1))
  # Prove the full reference accepts --help with exit code 0.
  if ! "$tmp_bin" $prefix --help >/dev/null 2>&1; then
    echo "FAIL unknown hubsync command: hubsync $prefix" >&2
    fail=1
    continue
  fi

  # Walk the subcommand tree so an unknown subcommand with --help (which Cobra
  # prints as the parent help and exits 0) is still rejected.
  cur_out=$("$tmp_bin" --help 2>&1)
  path=""
  rest=$prefix
  ok=1
  while [ -n "$rest" ]; do
    tok=${rest%% *}
    if [ "$rest" = "$tok" ]; then rest=""; else rest=${rest#* }; fi
    if [ -n "$path" ]; then path="$path $tok"; else path="$tok"; fi
    subs=$(available_subcommands "$cur_out")
    if printf '%s\n' "$subs" | grep -qx -- "$tok"; then
      cur_out=$("$tmp_bin" $path --help 2>&1)
      continue
    fi
    # Not a listed subcommand: allowed only as a positional argument of a leaf
    # command (for example `admin batch retry BATCH_ID`).
    if printf '%s\n' "$cur_out" | grep -q '^Available Commands:'; then
      echo "FAIL hubsync $prefix: \"$tok\" is not a subcommand of hubsync ${path% $tok}" >&2
      ok=0
    fi
    break
  done
  [ "$ok" -eq 1 ] || fail=1
done <<<"$prefixes"

if [ "$fail" -ne 0 ]; then
  exit 1
fi
echo "docs-commands-check: $count hubsync command prefixes OK"
