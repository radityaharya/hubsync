# Integration checklist: new schema and spoke fleet

Pre-go-live checklist for putting a schema and a fleet of spokes into
production. Run each command on the hub or on every spoke as noted, with the
`hubsync` role in `database_url` and the deployment's own
`/etc/hubsync/config.yaml` and `/etc/hubsync/sync.yaml`. Expected output is
the success output; any non-zero exit is a stop-and-fix. Background is in
[`docs/integration.md`](../integration.md) and the procedures are in the
runbooks [`schema-migration.md`](schema-migration.md),
[`add-a-spoke.md`](add-a-spoke.md), [`sync-config.md`](sync-config.md),
[`doctor.md`](doctor.md) and [`upgrade.md`](upgrade.md).

| # | Check | Command | Expected output |
| --- | --- | --- | --- |
| 1 | Preflight (hub, then every spoke) | `hubsync doctor --config /etc/hubsync/config.yaml` | First line `node: hub role: hub` (or `node: store-017 role: agent`); every check `[OK  ]` (warnings `[WARN]` exit 1 and fail the systemd unit; `[FAIL]` exit 2); exit `0`. |
| 2 | Local database initialised (once per node) | `hubsync admin init --config /etc/hubsync/config.yaml` | `initialised node hub (group hub)` or `initialised node store-017 (group store)`; exit `0`. |
| 3 | Embedded migrations applied (hub and every spoke) | `hubsync admin migrate up --config /etc/hubsync/config.yaml` | No output, exit `0`. |
| 4 | Migration version equal everywhere (hub and every spoke) | `hubsync admin migrate status --config /etc/hubsync/config.yaml` | One number, the same on every node and equal to the release's embedded version. |
| 5 | Sync config valid (hub) | `hubsync admin plan -f /etc/hubsync/sync.yaml --config /etc/hubsync/config.yaml` | No `error` lines; last line `no changes` and exit `0` after apply (a pending diff lists its changes and `N changes, N need --confirm, N blocked`). |
| 6 | Sync config applied (hub, new schema or change) | `hubsync admin apply -f /etc/hubsync/sync.yaml --config /etc/hubsync/config.yaml --confirm` | `applied config_version N (+A ~M -R)` (or `no changes`); exit `0`. |
| 7 | Every spoke registered (hub, once per spoke) | `hubsync admin node register --node store-017 --group store --token-file /etc/hubsync/store-017.token --config /etc/hubsync/config.yaml` | No output, exit `0`; the token file was supplied with mode `0400`. |
| 8 | Capture installed or regenerated (hub and every spoke) | `hubsync admin capture install --all --config /etc/hubsync/config.yaml` | One `rewrote capture: <table>` line per `hs_table` row, then `capture install: N table(s) rewritten`; exit `0`. |
| 9 | Capture matches catalog (hub and every spoke) | `hubsync admin capture verify --config /etc/hubsync/config.yaml` | `capture ok`, exit `0`. |
| 10 | Ownership and privileges agree (hub and every spoke) | `hubsync admin ownership check --config /etc/hubsync/config.yaml` | Exit `0`; no `write_privilege` or `owner_not_hubsync` lines (`no_route` is informational). |
| 11 | Security privileges and token mode (hub and every spoke) | `hubsync admin security check --config /etc/hubsync/config.yaml` | No output, exit `0` (exit `3` prints issues). |
| 12 | Spoke token file mode (every spoke) | `stat -c '%a' /etc/hubsync/token` | `400`. |
| 13 | Every spoke active (hub) | `psql "$HUB_DSN" -Atc "SELECT count(*) FROM hs_node WHERE node_group = 'store' AND status <> 'active'"` | `0` (each node status `active` after its first `/hello` and snapshot load; see `SELECT node_id, status, last_seen FROM hs_node ORDER BY node_id`). |
| 14 | Spoke-owned rows sent to hub (each spoke, per hub-bound table) | `hubsync admin backfill --table public.sale --config /etc/hubsync/config.yaml` | `backfilled public.sale: N rows in C chunks` (5,000 rows per transaction by default); exit `0`. |
| 15 | Hub and spoke data equal (per table and spoke) | `hubsync admin verify --table public.sale --node store-017 --hub-dsn "$HUB_DSN" --node-dsn "$STORE_DSN"` | Header row, then `public.sale ... 0 OK`; exit `0` (exit `3` prints differing buckets). |
| 16 | Hub health and metrics (hub) | `curl -fsS http://127.0.0.1:9090/readyz` | `ok`. `/metrics` on the same admin listener shows `hubsync_default_partition_rows 0`, one `hubsync_peer_last_seen_timestamp{peer="store-017"}` series per spoke, and no sustained `hubsync_batches_total{...,result="failed"}`. |
| 17 | Console reachable (hub) | `curl -fsS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:9090/console/` | `200`; find the first-run login in the hub journal (`hubsync console: initial login`) and change the password at first login (runbook [`console.md`](console.md)). |

Go-live is blocked until every row passes. Record any exception with the
command, its output and the operator; do not edit `hs_*` tables or delete
batches by hand. For upgrades after go-live, follow
[`upgrade.md`](upgrade.md) (hub first, then agents one at a time); for schema
changes, [`schema-migration.md`](schema-migration.md) (expand first, hub then
spokes, contract last).
