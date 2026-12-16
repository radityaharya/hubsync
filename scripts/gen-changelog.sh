#!/usr/bin/env bash
# Generate CHANGELOG.md from the first-parent git history.
#
# Groups merged task commits (Merge Mx-...), direct Mx-... task commits and
# other first-parent commits under an Unreleased section per milestone.
# Usage: scripts/gen-changelog.sh [git-rev]
# Writes CHANGELOG.md in the repository root.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root"

rev="${1:-HEAD}"
out="CHANGELOG.md"

sections_m0=()
sections_m1=()
sections_m2=()
sections_m3=()
sections_m4=()
sections_other=()

add() {
  local subject="$1"
  local line="$subject"
  # Merge Mx-... commits: keep the subject without the "Merge " prefix.
  line="${line#Merge }"
  case "$subject" in
    "Merge M"[0-4]-*)
      case "$subject" in
        "Merge M0"-*) sections_m0+=("- $line"); return ;;
        "Merge M1"-*) sections_m1+=("- $line"); return ;;
        "Merge M2"-*) sections_m2+=("- $line"); return ;;
        "Merge M3"-*) sections_m3+=("- $line"); return ;;
        "Merge M4"-*) sections_m4+=("- $line"); return ;;
      esac
      ;;
  esac
  case "$subject" in
    M0-*) sections_m0+=("- $line"); return ;;
    M1-*) sections_m1+=("- $line"); return ;;
    M2-*) sections_m2+=("- $line"); return ;;
    M3-*) sections_m3+=("- $line"); return ;;
    M4-*) sections_m4+=("- $line"); return ;;
    "Initial commit") return ;;
  esac
  sections_other+=("- $line")
}

while IFS= read -r subject; do
  [ -n "$subject" ] || continue
  add "$subject"
done < <(git log --first-parent --reverse --format='%s' "$rev")

emit_section() {
  local title="$1"
  shift
  if [ "$#" -eq 0 ]; then
    return
  fi
  printf '### %s\n\n' "$title"
  printf '%s\n' "$@"
  printf '\n'
}

{
  cat <<'EOF'
# Changelog

All notable changes to Hubsync. Generated from git history by `scripts/gen-changelog.sh`; do not edit the Unreleased section by hand.

## Unreleased

EOF
  emit_section "M0 — Foundations and test harness" ${sections_m0[@]+"${sections_m0[@]}"}
  emit_section "M1 — Capture, ordering and spoke-to-hub push" ${sections_m1[@]+"${sections_m1[@]}"}
  emit_section "M2 — Channels, hub-to-spoke, routing and load" ${sections_m2[@]+"${sections_m2[@]}"}
  emit_section "M3 — Relay, conflicts, admission control and failure handling" ${sections_m3[@]+"${sections_m3[@]}"}
  emit_section "M4 — Hardening and release" ${sections_m4[@]+"${sections_m4[@]}"}
  emit_section "Other first-parent commits" ${sections_other[@]+"${sections_other[@]}"}
  cat <<'EOF'
## Known limitations

Open items copied from CHANGELOG.md (each needs human sign-off before release):

- D-021: the agent HTTP client's response-header timeout is 10 minutes instead of the spec's 60 s idle read, kept as headroom for large batches queued behind other spokes on a stocktake night (pending human approval).
- D-022: snapshot load adds the additive `POST /v1/load/begin` and `POST /v1/load/finish` endpoints beyond the spec's `GET /v1/load/{table}`, with `load_ttl` (default 30 min) and `max_concurrent_loads` (default 2) (pending human approval).
- D-023: `POST /v1/ack` is specified to accept `result: "failed"` with an optional truncated `error` for poison hub-to-spoke batches so the hub can mark them `failed` and block the channel (pending human approval).
- F-001: row-mode capture overhead measured 1.9x to 2.9x the bare statement on the shared development host, missing the spec's under-15%-extra target on that host (pending human approval).
- F-002: `hs_txn` has no timestamp column, so peer lag and `admin rewind` currently use `hs_batch.created_at` until the proposed `started_at` column is added (pending human approval).
EOF
} >"$out"

echo "wrote $out"
