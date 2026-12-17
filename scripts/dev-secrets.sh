#!/usr/bin/env bash
# Generates throwaway development secrets in deploy/secrets for the local
# Compose stack and the tests that read them. Nothing here is committed;
# existing files are left alone. Never reuse these values outside local dev.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
dir="$root/deploy/secrets"
mkdir -p "$dir"

for node in store1 store2; do
  f="$dir/$node.token"
  [ -s "$f" ] || { umask 077; openssl rand -hex 32 > "$f"; }
done

if [ ! -s "$dir/tls.crt" ] || [ ! -s "$dir/tls.key" ]; then
  umask 077
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -keyout "$dir/tls.key" -out "$dir/tls.crt" -days 825 -subj "/CN=hub" \
    -addext "subjectAltName=DNS:hub,DNS:lb,DNS:localhost,IP:127.0.0.1"
  chmod 644 "$dir/tls.crt"
fi
