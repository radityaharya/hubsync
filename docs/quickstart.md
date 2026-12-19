# Quick start

Zero to one running hub, one spoke and a visible replicated row using the
checked-in Compose stack in [`deploy/`](../deploy/) and `make`. The stack uses
only the repository's own configs, seed schemas, dev tokens and dev TLS
certificate ([`deploy/secrets/README.md`](../deploy/secrets/README.md)).

## Prerequisites

- Docker Engine with Compose v2, `make`, and `curl`.
- The host ports published by [`deploy/docker-compose.yml`](../deploy/docker-compose.yml)
  must be free: `127.0.0.1:18443` (load balancer), `127.0.0.1:19090` (hub-1
  admin/console), `127.0.0.1:19093` (hub-2 admin/console), `127.0.0.1:19091`
  and `127.0.0.1:19092` (agent admin). Stop any other stack using them first.
- Run all commands from the repository root.

## 1. Build the image

```sh
make image
```

This builds `hubsync:dev` from the [`Dockerfile`](../Dockerfile). The build
works without `web/`; the embedded console then serves its built-in "not built"
page until the web app is built with `make web` (see [Web console](#web-console)).

## 2. Generate dev secrets, start the databases and initialise the nodes

The raw `docker compose` path used in this walkthrough needs two setup steps
that `make up` performs for you (but only for its own Compose invocation):

```sh
make dev-secrets
export HS_DEV_UID=$(id -u)
export HS_DEV_GID=$(id -g)
```

`make dev-secrets` creates the git-ignored dev tokens and self-signed TLS
certificate under `deploy/secrets/`
([`deploy/secrets/README.md`](../deploy/secrets/README.md)). Without them the
hub and agents fail to load their TLS key pair and token files. The Compose
services run as `user: "${HS_DEV_UID:-1000}:${HS_DEV_GID:-1000}"`, while the
generated secrets are owner-only; exporting your host UID and GID lets the
containers read them on hosts whose IDs are not `1000:1000` (skip the exports
if your host user is `1000:1000`, or use `make up` to generate secrets, export
the IDs and start the whole stack in one step). The step-by-step Compose
commands below initialise the databases before starting the hub and agents.

```sh
docker compose -f deploy/docker-compose.yml up -d --wait pg-hub pg-store1
docker compose -f deploy/docker-compose.yml run --rm --no-deps -T hub-1 admin init
docker compose -f deploy/docker-compose.yml run --rm --no-deps -T agent-store1 admin init
```

`admin init` migrates the embedded `hs_*` schema, sets the database-level
`hubsync.node_id`, `hubsync.max_txn_rows` and `hubsync.cross_channel` settings,
writes `hs_meta`, and inserts the node's own `hs_node` row. Run it before any
hub or agent process opens its pool so the `ALTER DATABASE` settings are
visible to it (spec §4, §10). Expected output:

```text
initialised node hub (group hub)
initialised node store1 (group store)
```

The fresh volumes load the demo POS schema and the three hub `product` rows
([`deploy/seed/README.md`](../deploy/seed/README.md)). The hub row is active;
a store row starts `needs_load` and becomes active after its load.

## 3. Start the hub, load balancer and link proxy

```sh
docker compose -f deploy/docker-compose.yml up -d --wait hub-1 hub-2 lb toxiproxy
curl --cacert deploy/secrets/tls.crt -fsS https://127.0.0.1:18443/healthz
curl -fsS http://127.0.0.1:19090/readyz
```

Both `hub-1` and `hub-2` are stateless processes in front of `pg-hub`; `lb`
(HAProxy) balances between them on `https://127.0.0.1:18443`. `store1` reaches
the hub through `toxiproxy` (the link-fault proxy used by the smoke tests), so
start it too. Expect `ok` from both health URLs.

## 4. Register the spoke and apply the sync config

```sh
docker compose -f deploy/docker-compose.yml exec -T hub-1 /hubsync admin node register \
  --node store1 --group store --token-file /etc/hubsync/secrets/store1.token
docker compose -f deploy/docker-compose.yml exec -T hub-1 /hubsync admin plan \
  -f /etc/hubsync/sync.yaml
docker compose -f deploy/docker-compose.yml exec -T hub-1 /hubsync admin apply \
  -f /etc/hubsync/sync.yaml --confirm
docker compose -f deploy/docker-compose.yml exec -T hub-1 /hubsync admin capture install --all
```

- `admin node register` stores only the SHA-256 of the token in
  `hs_node.token_hash` and creates the node as `needs_load` (spec §7).
- `admin plan` validates the file and prints the diff against the hub
  database. `deploy/sync.yaml` adds store-targeting routes, so `admin apply`
  needs `--confirm`; apply writes channels, tables and routes in one
  transaction and bumps `config_version` (spec §6; runbook
  [`sync-config.md`](runbooks/sync-config.md)). `admin apply` also fills
  `hs_table.pk_cols` from the database catalog so capture install and backfill
  work immediately.
- The hub does not run the agent config-sync loop, so install capture triggers
  on the hub explicitly with `admin capture install --all` for tables whose
  changes originate on the hub (`public.product`, `public.price`,
  `public.customer`). Agents install and reconcile their own triggers after
  they fetch `/v1/config` (spec §6; `internal/agent/config.go`).

Expected shape of the apply output:

```text
applied config_version 1 (+26 ~0 -0)
```

## 5. Start the spoke agent and wait for the initial load

```sh
docker compose -f deploy/docker-compose.yml up -d --wait agent-store1
until [ "$(docker compose -f deploy/docker-compose.yml exec -T pg-hub \
  psql -U postgres -tAc "SELECT status FROM hs_node WHERE node_id = 'store1'")" = "active" ]; do
  sleep 2
done
until docker compose -f deploy/docker-compose.yml exec -T agent-store1 \
  /hubsync admin capture verify >/dev/null 2>&1; do
  sleep 2
done
docker compose -f deploy/docker-compose.yml exec -T hub-1 /hubsync admin capture verify
docker compose -f deploy/docker-compose.yml exec -T agent-store1 /hubsync admin capture verify
docker compose -f deploy/docker-compose.yml exec -T pg-store1 psql -U postgres -tAc \
  "SELECT count(*) FROM product"
```

On the first `/hello` the hub answers `reload_required`, sets the node
`loading`, streams hub-to-store tables from one `REPEATABLE READ` snapshot, and
finishes the load with `POST /v1/load/finish`; the hub then sets the node
`active` and creates its cursors with `acked_no = K` (spec §7, §9). Both
`capture verify` commands print `capture ok` and exit 0; the product count
prints `3` (the three seeded hub rows loaded onto the spoke).

## 6. Write a row on the spoke and see it on the hub

Insert a sale on `store1` and wait for it to be captured, pushed and applied on
the hub (one agent poll cycle is 5 s by default):

```sh
docker compose -f deploy/docker-compose.yml exec -T pg-store1 psql -U postgres -c \
  "INSERT INTO sale (site_id, sale_id, status, total) VALUES ('store1', 9001, 'completed', 42.50);"
until [ "$(docker compose -f deploy/docker-compose.yml exec -T pg-hub \
  psql -U postgres -tAc "SELECT count(*) FROM sale WHERE site_id = 'store1' AND sale_id = 9001")" = "1" ]; do
  sleep 1
done
docker compose -f deploy/docker-compose.yml exec -T pg-hub psql -U postgres -c \
  "SELECT site_id, sale_id, status, total FROM sale WHERE site_id = 'store1' AND sale_id = 9001;"
```

Expected result on the hub:

```text
 site_id | sale_id |  status   | total
---------+---------+-----------+-------
 store1  |    9001 | completed | 42.50
(1 row)
```

The reverse direction works the same way: update a hub-owned row such as
`public.product` on `pg-hub` and read it back on `pg-store1` after a poll
cycle. Deletes, updates and statement-mode bulk tables (`public.stocktake_line`,
`public.stock_adjustment`) use the same path.

## Web console

The hub serves the web console under `/console/` on its admin listener. In this
stack `hub-1` is published on loopback as `127.0.0.1:19090`:

- URL: <http://127.0.0.1:19090/console/> (`GET /` on that listener redirects
  to `/console/`; the public `https://127.0.0.1:18443` listener never serves
  the console). `hub-2`'s admin listener is on `127.0.0.1:19093`.
- The console UI assets are built from `web/` with `make web` and embedded in
  the binary. A checkout without `web/` still builds and serves the built-in
  page `Hubsync console is not built. Run scripts/build-web.sh` at `/console/`;
  the JSON API and admin operations still work.

### First-run password

On first start against a database with no `console_admin` row, the hub creates
console user `admin` with a random 20-character password. Only the hub whose
insert wins logs it, once, then never again on restart (and the other hub in
the pair does not log it). It appears in the hub log in two forms:

- a JSON `WARN` line with `"msg":"console: initial credentials generated"`,
  `"username":"admin"` and `"password":"..."`;
- one plain-text line on stderr that survives JSON logging:
  `hubsync console: initial login admin / <password> (change it after first login)`.

Read it from the Compose logs:

```sh
docker compose -f deploy/docker-compose.yml logs hub-1 | \
  grep -E 'console: initial credentials generated|hubsync console: initial login'
```

### Forced password change

Until the generated password is changed, the console API reports
`{"username":"admin","must_change":true,...}` from `GET /console/api/me` and
answers every other endpoint except `POST /console/api/credentials` and
`POST /console/api/logout` with `403 forbidden` and the message
`change the initial password`. Sign in on the first-login screen and choose a
new password of at least 12 characters that is not the username; the new
password is never logged and all other sessions are invalidated (spec §10;
[`docs/security.md`](security.md); runbook [`console.md`](runbooks/console.md)).

### Reset a forgotten password

Run the reset command against the hub database and config (it prints the
username and new password once to stdout, sets `must_change` again, and
invalidates existing sessions; nothing is written to the logs):

```sh
docker compose -f deploy/docker-compose.yml exec -T hub-1 /hubsync admin console reset-password
```

Example output shape:

```text
admin <new-password>
```

## 7. Stop and remove the stack

```sh
docker compose -f deploy/docker-compose.yml down -v
```

`down -v` removes the containers, network and the `pg-hub`/`pg-store1` volumes
(including the demo data). If you used a project name (for example
`-p hsdocs`), pass the same `-p` to `down -v`.

## Next steps

- [Architecture](architecture.md) — how capture, the commit ticket, batches,
  cursors and relay fit together.
- [Troubleshooting](troubleshooting.md) — blocked channels, schema mismatch,
  rejected tokens, clock skew, capture drift, disk pressure, stuck loads and
  port conflicts.
- [Glossary](glossary.md) and [FAQ](faq.md).
- [Add a spoke](runbooks/add-a-spoke.md), [sync config](runbooks/sync-config.md),
  [blocked channel](runbooks/blocked-channel.md), [web console](runbooks/console.md).
