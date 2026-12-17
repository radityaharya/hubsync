#!/usr/bin/env bash
# Shared Postgres container for integration tests.
#
# The server runs with fsync=off, synchronous_commit=off, full_page_writes=off
# for test speed only. Never use these settings in production.
#
# Usage: itest-shared.sh up|down
# Env:   HS_PG_VERSION (default 18), HS_PG_PORT (default 55442)
set -euo pipefail

port="${HS_PG_PORT:-55442}"
name="hubsync-itest-pg-${port}"  # one container per port: parallel workers must never share or remove each other's server
version="${HS_PG_VERSION:-18}"
dsn="postgres://postgres:postgres@127.0.0.1:${port}/postgres?sslmode=disable"

case "${1:-}" in
  up)
    if docker inspect "$name" >/dev/null 2>&1; then
      if [ "$(docker inspect -f '{{.State.Running}}' "$name")" != "true" ]; then
        docker start "$name" >/dev/null
      fi
    else
      # tmpfs for the data directory: the postgres image declares an anonymous
      # volume for it, and one leaked per run (269 in a day). tmpfs also makes the
      # throwaway database faster. HS_PG_TMPFS_SIZE (default 2g, RAM-backed)
      # raises the cap for large runs such as the hub apply benchmark.
      # The image's VOLUME is /var/lib/postgresql from
      # PostgreSQL 18 on and /var/lib/postgresql/data before.
      if [ "${version%%.*}" -ge 18 ] 2>/dev/null; then pgvol=/var/lib/postgresql; else pgvol=/var/lib/postgresql/data; fi
      docker run -d --name "$name" \
        --tmpfs "${pgvol}:rw,size=${HS_PG_TMPFS_SIZE:-2g}" \
        -p "127.0.0.1:${port}:5432" \
        -e POSTGRES_USER=postgres \
        -e POSTGRES_PASSWORD=postgres \
        -e POSTGRES_DB=postgres \
        "postgres:${version}-alpine" \
        -c fsync=off \
        -c synchronous_commit=off \
        -c full_page_writes=off \
        -c max_connections=500 \
        -c shared_buffers=256MB >/dev/null
    fi
    deadline=$((SECONDS + 60))
    # TCP check: the image runs a temporary init server that listens only on the
    # unix socket, so a socket check can succeed before the real server is up.
    until docker exec "$name" pg_isready -h 127.0.0.1 -p 5432 -U postgres -d postgres >/dev/null 2>&1; do
      if [ "$SECONDS" -ge "$deadline" ]; then
        echo "itest-shared: postgres not ready after 60s" >&2
        exit 1
      fi
      sleep 0.2
    done
    echo "$dsn"
    ;;
  down)
    docker rm -f -v "$name" >/dev/null 2>&1 || true
    ;;
  *)
    echo "usage: $0 up|down" >&2
    exit 2
    ;;
esac
