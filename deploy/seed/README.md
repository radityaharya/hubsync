# Demo POS seed

`deploy/seed/` contains the demo POS application schema and the registration
workflow for the Compose stack.

- `schema_hub.sql`: full application schema plus a few demo `product` rows; loaded into `pg-hub`.
- `schema_store.sql`: full application schema without seed rows; loaded into `pg-store1` and `pg-store2`.

Both files are mounted into `/docker-entrypoint-initdb.d/`, so a fresh volume
is seeded automatically by `docker compose -f deploy/docker-compose.yml up -d --wait`.

## Channels, tables and routes

`deploy/sync.yaml` is the declarative source for the demo layout:

| Channel | Priority | Reserved workers | Max rows | Tables | Capture mode |
| --- | --- | --- | --- | --- | --- |
| `catalog` | 10 | 2 | default (20,000) | `public.product`, `public.price` | row (both) |
| `trading` | 20 | 8 | default (20,000) | `public.sale`, `public.sale_line`, `public.payment`, `public.stock_movement` | row (all) |
| `shared` | 30 | 1 | default (20,000) | `public.customer` | row |
| `stocktake` | 90 | 0 | 50,000 | `public.stocktake`, `public.stocktake_line`, `public.stock_adjustment` | row (`stocktake`), statement (`stocktake_line`, `stock_adjustment`) |

Routes:

| Table | From | To | Filter | LWW |
| --- | --- | --- | --- | --- |
| `public.product` | `hub` | `store` | none | no |
| `public.price` | `hub` | `store` | `o.row_data->>'store_id' = :target` | no |
| `public.sale`, `public.sale_line`, `public.payment`, `public.stock_movement` | `store` | `hub` | none | no |
| `public.stocktake`, `public.stocktake_line`, `public.stock_adjustment` | `store` | `hub` | none | no |
| `public.customer` | `store` | `hub` | none | yes |
| `public.customer` | `store` | `store` | none | yes |
| `public.customer` | `hub` | `store` | none | yes |

## Registration workflow

Run the commands inside the Compose containers (for example
`docker compose -f deploy/docker-compose.yml exec -T hub-1 /hubsync admin ...`
from the host, then `hubsync admin ...` inside `hub-1`); the container config
already points at the right database and secret files. Inside `hub-1`,
`deploy/sync.yaml` is mounted read-only at `/etc/hubsync/sync.yaml`; use that
path for `admin plan` and `admin apply` (if you run the CLI directly on the
host instead, use the host path `deploy/sync.yaml` and your own host config).
The Compose file and the sync config are not applied automatically on startup.

1. Initialise every node database once. On the host, run
   `docker compose -f deploy/docker-compose.yml exec -T hub-1 /hubsync admin init`
   for the hub and
   `docker compose -f deploy/docker-compose.yml exec -T agent-store1 /hubsync admin init`
   (and the same for `agent-store2`) for each store. `admin init` sets the
   database-level `hubsync.node_id`, `hubsync.max_txn_rows` (default 500,000)
   and `hubsync.cross_channel` (default `reject`) settings, writes `hs_meta` and
   inserts the node's own `hs_node` row:

   ```sh
   # inside hub-1 (config role hub, node_id hub)
   hubsync admin init
   # inside each store agent container (config role agent, node_id store1 / store2)
   hubsync admin init
   ```

2. Register the spokes and their file-mounted tokens on the hub (inside
   `hub-1`):

   ```sh
   hubsync admin node register --node store1 --group store --token-file /etc/hubsync/secrets/store1.token
   hubsync admin node register --node store2 --group store --token-file /etc/hubsync/secrets/store2.token
   ```

3. Validate and apply the declarative sync config on the hub (inside `hub-1`;
   the file is mounted at `/etc/hubsync/sync.yaml`). Channels, tables and
   routes are written in one transaction; applying the demo file adds
   store-targeting routes, which requires `--confirm`:

   ```sh
   hubsync admin plan -f /etc/hubsync/sync.yaml
   hubsync admin apply -f /etc/hubsync/sync.yaml --confirm
   ```

   `admin channel set`, `admin route set` and `admin channel check` are not
   commands in this binary; `sync.yaml` replaces them.

4. Let agents converge capture triggers. After `apply` bumps
   `config_version`, each agent fetches `/v1/config` and installs or removes
   triggers through the same code as `admin capture install`. To install or
   regenerate manually on a node, use `hubsync admin capture install --all` or
   `hubsync admin capture install --table T`; verify drift with
   `hubsync admin capture verify`.

5. Existing store rows reach the hub through `hubsync admin backfill --table T`;
   `admin plan` prints the exact `hubsync admin backfill --table T --node N`
   commands required for new store-targeting routes. A freshly registered
   spoke loads hub-owned tables through the snapshot load started by its
   first `/hello`.

`admin apply` fills `hs_table.pk_cols` from the database catalog primary
key (in index order) on insert and update, and `admin plan` reports a
`none`-risk informational `pk_cols` change when the stored value differs from
the catalog, so `admin capture install`, agent capture reconciliation and
`admin backfill` work after a fresh apply (covered by
`TestApply_FillsPKColsFromCatalog`,
`TestApply_UpdatesPKColsWhenPKChanges`,
`TestApply_ThenCaptureInstallWorksWithoutManualUpdate` and
`TestApply_ThenBackfillWorks` in `internal/admin/syncapply_integration_test.go`).
The `admin init`, `admin plan` and `admin apply --confirm` steps above were
run successfully on a fresh Compose stack; capture installation and backfill
after `apply` were not run by hand on Compose, only in the integration tests.
