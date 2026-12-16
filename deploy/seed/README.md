# Demo POS seed

`deploy/seed/` contains the demo POS application schema and the intended
registration steps for the Compose stack.

- `schema_hub.sql`: full application schema plus a few demo `product` rows; loaded into `pg-hub`.
- `schema_store.sql`: full application schema without seed rows; loaded into `pg-store1` and `pg-store2`.

Both files are mounted into `/docker-entrypoint-initdb.d/`, so a fresh volume
is seeded automatically by `docker compose -f deploy/docker-compose.yml up -d --wait`.

## Channels, tables and routes

The intended layout is:

| Channel | Priority | Reserved workers | Tables | Capture mode |
| --- | --- | --- | --- | --- |
| `catalog` | 10 | 2 | `public.product`, `public.price` | row (product), statement (price) |
| `trading` | 20 | 8 | `public.sale`, `public.sale_line`, `public.payment`, `public.stock_movement` | row |
| `shared` | 30 | 1 | `public.customer` | row |
| `stocktake` | 90 | 0 | `public.stocktake`, `public.stocktake_line`, `public.stock_adjustment` | row (stocktake), statement (lines, adjustments) |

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

## TODO: registration commands

The `hubsync admin` commands below do not exist yet (they land in M1/M2).
This section documents the intended order; there is deliberately no shell
script that runs it yet.

1. Initialise every node (sets `hubsync.node_id`, `hubsync.max_txn_rows`,
   `hubsync.cross_channel` and installs the `hs_*` schema):

   ```sh
   # on pg-hub
   hubsync admin init --node hub --group hub
   # on pg-store1
   hubsync admin init --node store1 --group store
   # on pg-store2
   hubsync admin init --node store2 --group store
   ```

2. Register the spokes and their tokens on the hub:

   ```sh
   hubsync admin node register --node store1 --group store --token-file /etc/hubsync/secrets/store1.token
   hubsync admin node register --node store2 --group store --token-file /etc/hubsync/secrets/store2.token
   ```

3. Define channels on the hub:

   ```sh
   hubsync admin channel set catalog   --priority 10 --reserved-workers 2
   hubsync admin channel set trading   --priority 20 --reserved-workers 8
   hubsync admin channel set shared    --priority 30 --reserved-workers 1
   hubsync admin channel set stocktake --priority 90 --reserved-workers 0
   ```

4. Register tables and install capture triggers on every node that captures
   the table:

   ```sh
   # hub (catalog and shared routes originate on the hub)
   hubsync admin capture install --table public.product --mode row
   hubsync admin capture install --table public.price --mode statement
   hubsync admin capture install --table public.customer --mode row
   # each store
   hubsync admin capture install --table public.product --mode row
   hubsync admin capture install --table public.price --mode statement
   hubsync admin capture install --table public.sale --mode row
   hubsync admin capture install --table public.sale_line --mode row
   hubsync admin capture install --table public.payment --mode row
   hubsync admin capture install --table public.stock_movement --mode row
   hubsync admin capture install --table public.customer --mode row
   hubsync admin capture install --table public.stocktake --mode row
   hubsync admin capture install --table public.stocktake_line --mode statement
   hubsync admin capture install --table public.stock_adjustment --mode statement
   ```

5. Define routes on the hub, then validate the layout:

   ```sh
   hubsync admin route set --table public.product --from hub --to store
   hubsync admin route set --table public.price --from hub --to store \
     --filter "o.row_data->>'store_id' = :target"
   hubsync admin route set --table public.sale --from store --to hub
   hubsync admin route set --table public.sale_line --from store --to hub
   hubsync admin route set --table public.payment --from store --to hub
   hubsync admin route set --table public.stock_movement --from store --to hub
   hubsync admin route set --table public.stocktake --from store --to hub
   hubsync admin route set --table public.stocktake_line --from store --to hub
   hubsync admin route set --table public.stock_adjustment --from store --to hub
   hubsync admin route set --table public.customer --from store --to hub --lww
   hubsync admin route set --table public.customer --from store --to store --lww
   hubsync admin route set --table public.customer --from hub --to store --lww
   hubsync admin channel check
   hubsync admin capture verify
   ```

6. Existing store rows, if any, reach the hub through
   `hubsync admin backfill --table T`; a freshly registered spoke loads
   hub-owned tables through the snapshot load started by its first `/hello`.

The per-object `channel set`, `capture install` and `route set` invocations
above are expected to be replaced by a single declarative `sync.yaml` file
(design pending). Until that lands, follow the command order above.
