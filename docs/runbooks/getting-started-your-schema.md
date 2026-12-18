# Getting started with your own schema

## Purpose

Take an existing PostgreSQL schema to a running hub and one spoke with four commands that read the catalog and write the files for you: `hubsync init`, `hubsync admin tables discover`, `hubsync status`, and the friendly error hints every command now prints.

Every output below was produced by running the command for real (PostgreSQL 18 on a throwaway container, one hub process, one agent process, TLS with a self-signed certificate). Only host paths and the generated token are shortened.

## Preconditions

- A `hubsync` binary (`make build`) and a PostgreSQL database for the hub and one for the first spoke.
- The application schema exists in the hub database (and, for tables the spoke owns, in the spoke database). Hubsync never creates application tables.
- The database role in `database_url` can create the `hs_` objects (spec section 10).

The sample schema used here is five point-of-sale tables, an `audit_log` without a primary key and an unlogged `session_cache`:

```sql
CREATE TABLE product (id bigint PRIMARY KEY, sku text NOT NULL UNIQUE, name text NOT NULL);
CREATE TABLE price (id bigint PRIMARY KEY, product_id bigint NOT NULL REFERENCES product(id) DEFERRABLE INITIALLY IMMEDIATE, amount numeric(10,2) NOT NULL);
CREATE TABLE sale (store_id int NOT NULL, sale_no bigint NOT NULL, sold_at timestamptz NOT NULL, PRIMARY KEY (store_id, sale_no));
CREATE TABLE sale_line (store_id int NOT NULL, sale_no bigint NOT NULL, line_no int NOT NULL, product_id bigint NOT NULL, qty int NOT NULL,
  PRIMARY KEY (store_id, sale_no, line_no),
  FOREIGN KEY (store_id, sale_no) REFERENCES sale (store_id, sale_no) DEFERRABLE INITIALLY IMMEDIATE);
CREATE TABLE stocktake_line (store_id int NOT NULL, stocktake_id bigint NOT NULL, line_no int NOT NULL, counted int, PRIMARY KEY (store_id, stocktake_id, line_no));
CREATE TABLE audit_log (at timestamptz NOT NULL, who text, what text);
CREATE UNLOGGED TABLE session_cache (id bigint PRIMARY KEY, data text);
```

## Steps

### 1. Write the hub config

```text
$ hubsync init hub --dir hub --database-url postgres://postgres:postgres@127.0.0.1:56261/shop_hub?sslmode=disable
wrote hub/config.yaml (mode 0600)

Before step 1, put tls.crt and tls.key in hub (every command loads the config, and the loader checks both files exist), or point hub.tls_cert_file and hub.tls_key_file elsewhere.

Next:
  1. hubsync admin init --config hub/config.yaml  # migrate the database and register this node
  2. hubsync doctor --config hub/config.yaml      # preflight checks
  3. hubsync hub --config hub/config.yaml         # start
[exit 0]
```

`hub/config.yaml` has every key at its default with a one-line comment (for example `apply_workers: 16  # concurrent batches applied from spokes`). It is written with mode 0600 because `database_url` may hold a password. Running the command again refuses instead of overwriting:

```text
$ hubsync init hub --dir hub --database-url postgres://...
error: refusing to overwrite hub/config.yaml
  fix: use --force to replace it, or choose another --dir
[exit 1]
```

Put the TLS certificate and key where the config expects them, then run the three printed commands. The first one migrates the database and registers the hub node:

```text
$ hubsync admin init --config hub/config.yaml
initialised node hub (group hub)
[exit 0]
```

`hubsync doctor --config hub/config.yaml` follows; on the sample it ends with all checks `[OK  ]` and exit code 0 (see [doctor.md](doctor.md) for every check).

### 2. Discover the schema

```text
$ hubsync admin tables discover --config hub/config.yaml
TABLE                  PRIMARY KEY                    CHANNEL  CAPTURE  WRITES/DAY  NOTES
public.audit_log       -                              -        -        -           not replicated: no primary key
public.price           id                             product  row      0           -
public.product         id                             product  row      0           -
public.sale            store_id,sale_no               sale     row      0           -
public.sale_line       store_id,sale_no,line_no       sale     row      0           -
public.session_cache   -                              -        -        -           not replicated: unlogged table
public.stocktake_line  store_id,stocktake_id,line_no  general  row      0           -

5 of 7 tables can be replicated in 3 channels. Skeleton for sync.yaml: hubsync admin tables discover --schema public --yaml > sync.yaml
[exit 0]
```

What it decided, and why:

- `product` and `price` share the channel `product`, `sale` and `sale_line` share `sale`: tables joined by a foreign key must be in one channel, so each connected group becomes one channel named after its most referenced table. Tables no foreign key touches go to `general`.
- `audit_log` and `session_cache` are listed with the reason and left out of the skeleton. The reasons discover can report: no primary key, partitioned parent, unlogged, inherits or has inheritance children, `GENERATED ALWAYS AS IDENTITY` column, and a name that is not a lower-case identifier.
- Capture is `row` everywhere. When a table's `pg_stat_user_tables` inserts plus updates per day reach 100000, the NOTES column says `statement candidate` and the YAML gets a comment on that table; the mode itself is never changed for you.
- A table with a foreign key to a table hubsync does not manage, or one that cannot be replicated, gets a `# note:` line in the YAML.

Write the skeleton:

```sh
hubsync admin tables discover --config hub/config.yaml --yaml > sync.yaml
```

It parses as it is (a file without routes replicates nothing). The routes are a commented block with a deliberate `flows: [TODO]`, so uncommenting it without editing fails validation:

```yaml
# TODO: choose the direction of every table, then uncomment and edit.
# hub->store  the hub owns the rows and spokes receive them (catalogs, prices)
# store->hub  spokes own the rows and the hub collects them (sales, stocktakes)
# add store->store with lww: true only for shared tables written on several nodes
# A route may carry `filter:` (hub->store only) to send each spoke its own rows.
# routes:
# - tables: [public.stocktake_line]
#   flows: [TODO]   # replace with hub->store or store->hub; an unedited TODO fails admin plan on purpose
# - tables: [public.price, public.product]
#   flows: [TODO]   # replace with hub->store or store->hub; an unedited TODO fails admin plan on purpose
# - tables: [public.sale, public.sale_line]
#   flows: [TODO]   # replace with hub->store or store->hub; an unedited TODO fails admin plan on purpose

# Not replicated:
#   public.audit_log: no primary key
#   public.session_cache: unlogged table
```

Only you know who owns each table. For the sample, the hub owns the catalog and the spokes own what they sell, so the block becomes:

```yaml
routes:
  - tables: [public.product, public.price]
    flows: [hub->store]
  - tables: [public.sale, public.sale_line, public.stocktake_line]
    flows: [store->hub]
```

### 3. Plan, apply, install capture

```text
$ hubsync admin plan --config hub/config.yaml -f sync.yaml
none add channel general
none add channel product
none add channel sale
none add table public.price
none add table public.product
none add table public.sale
none add table public.sale_line
none add table public.stocktake_line
confirm add route public.price:hub->store existing rows are not sent; run admin backfill for the target
confirm add route public.product:hub->store existing rows are not sent; run admin backfill for the target
none add route public.sale:store->hub
none add route public.sale_line:store->hub
none add route public.stocktake_line:store->hub
hubsync admin backfill --table public.price --node store
hubsync admin backfill --table public.product --node store
warning public.product unique_secondary: unique constraint "product_sku_key" is not the primary key; the applier uses the sequential path for it
config hash: ed9197941ad8da61cce40a229ca9fa6a1fac24c2e829168cf653750cb7209a5e
13 changes, 2 need --confirm, 0 blocked
[exit 0]

$ hubsync admin apply --config hub/config.yaml -f sync.yaml --confirm
applied config_version 1 (+13 ~0 -0)
[exit 0]
```

Then `hubsync admin capture install --all --config hub/config.yaml` (no output, exit 0) installs the triggers on every registered table. The rest of the `sync.yaml` workflow is in [sync-config.md](sync-config.md).

### 4. Look at the fleet

With no spoke yet:

```text
$ hubsync status --config hub/config.yaml
hubsync dev (this binary)   hub schema v5   config v1   at 2026-12-16T18:48:54Z
0 spokes

no spokes registered; add one with `hubsync admin node register --node ID --group store`

health: healthy (exit 0)
[exit 0]
```

Register the first spoke (the token is printed once) and write its config:

```text
$ hubsync init agent --dir store-017 --node-id store-017 --database-url postgres://postgres:postgres@127.0.0.1:56261/shop_store017?sslmode=disable --hub-url https://localhost:56271
wrote store-017/config.yaml (mode 0600)
wrote store-017/token (empty placeholder, mode 0600)

Before step 1, put this node's token in store-017/token (every command loads the config, and the loader rejects an empty token file). On the hub, register the node and save the token it prints:
  hubsync admin node register --node store-017 --group store > TOKEN_FILE   # then copy it here and: chmod 0400 store-017/token

Next:
  1. hubsync admin init --config store-017/config.yaml  # migrate the database and register this node
  2. hubsync doctor --config store-017/config.yaml      # preflight checks
  3. hubsync agent --config store-017/config.yaml       # start
[exit 0]
```

Put the token in the file, `chmod 0400` it, run the three printed commands (`doctor` on an agent also checks the hub is reachable, the clock skew and that the hub accepts the token), then `hubsync admin capture install --all --config store-017/config.yaml`. Once the agent has said hello and loaded:

```text
$ hubsync status --config hub/config.yaml
hubsync dev (this binary)   hub schema v5   config v1   at 2026-12-16T18:49:12Z
1 spoke: 1 in sync

SPOKE      STATE    LAG  TO SPOKE  TO HUB  LAST SEEN  AGENT  LAST ERROR
store-017  in sync  0s   0         0       4s ago     dev    -

health: healthy (exit 0)
[exit 0]
```

To see a failure, the spoke was given a `CHECK` constraint the hub does not have and the hub sent it a row that violates it. Status turns red and the exit code is 2, so a cron job or a deploy script can act on it:

```text
$ hubsync status --config hub/config.yaml
hubsync dev (this binary)   hub schema v5   config v1   at 2026-12-16T18:49:19Z
1 spoke: 1 failing

SPOKE      STATE    LAG  TO SPOKE  TO HUB  LAST SEEN  AGENT  LAST ERROR
store-017  failing  6s   2         0       1s ago     dev    apply: apply_failed: postgres 23514

health: critical (exit 2)
[exit 2]
```

Next step for a failing spoke: [blocked-channel.md](blocked-channel.md).

## `hubsync status` reference

`hubsync status --config hub.yaml [--json] [--watch 2s]` reads only the hub database named by the hub config, so it works while the hub process is down. It needs a hub config; an agent config is refused with a hint.

| Exit code | Meaning |
| --- | --- |
| 0 | healthy: every spoke is `in_sync` or `disabled` (a deliberate pause) |
| 1 | at least one spoke is behind, disconnected, schema behind, slow link, needs load or loading |
| 2 | at least one spoke is failing or blocked (wins over 1) |

The states are the ones the web console shows, from the same code (`internal/console/store`), so the two cannot disagree.

`--watch 2s` redraws the screen every 2 seconds until Ctrl-C and then exits with the last report's code. When standard output is not a terminal it prints one snapshot and exits, so `hubsync status --watch 2s | cat` is safe in scripts. The minimum is 500ms.

`--json` writes one line. The keys are stable: `format_version` is 1 and changes only when a key is removed or changes meaning; new keys may be added.

```json
{"format_version":1,"generated_at":"2026-12-16T18:49:12.667207736Z","hub":{"cli_version":"dev","schema_version":10,"config_version":1},"spokes":[{"id":"store-017","zone":"default","state":"in_sync","state_detail":"in sync","lag_seconds":0,"waiting_to_spoke":0,"waiting_to_hub":0,"last_seen":"2026-12-16T18:49:08.832703Z","last_seen_seconds":3.8344994999999997,"agent_version":"dev","schema_version":10,"last_error":""}],"totals":{"spokes":1,"by_state":{"in_sync":1},"waiting_to_spoke":0,"waiting_to_hub":0,"max_lag_seconds":0},"health":"healthy","exit_code":0}
```

- `hub.cli_version` is the version of the binary that ran `status`: the hub does not store its own version in the database.
- `spokes` is sorted worst state first, then by id. `waiting_to_hub` and `schema_version` are `null` until the agent reports them; `last_seen` is `null` for a spoke that never said hello. `last_error` is one line with key values replaced by `(?)`, empty when there is none. No row value is ever printed.
- `totals.waiting_to_hub` sums only the spokes that report it.

Known limit, shared with the console: the state is the hub's view. When the hub rejects a batch a spoke pushes (for example a constraint that exists only on the hub), the spoke keeps retrying and the hub records no failed batch, so the state can stay `in_sync` while `TO HUB` stays above 0 and does not fall. Watch that column, or the agent log.

## Friendly errors

Operator mistakes print two lines, a cause and a fix, and no usage text or stack trace. Exit codes are unchanged (1 for errors, the documented codes for `doctor`, `plan`, `verify` and `status`). Set `HS_DEBUG=1` to append the original error as a `detail:` line. The variable has no `HUBSYNC_` prefix on purpose: the config loader rejects unknown `HUBSYNC_` variables.

```text
$ env -u HUBSYNC_CONFIG hubsync hub
error: config file /etc/hubsync/config.yaml not found (the default when --config and HUBSYNC_CONFIG are unset)
  fix: pass --config FILE or set HUBSYNC_CONFIG; create a starter file with: hubsync init hub --dir DIR

$ hubsync hub --config store-017/config.yaml
error: this config has role "agent" but the command needs role "hub"
  fix: pass the hub config with --config, or run "hubsync agent" to start this agent config

$ hubsync status --config hub/dead.yaml
error: cannot connect to the database at 127.0.0.1:1: connection refused
  fix: check database_url in the config file and that PostgreSQL is running and reachable from this host

$ hubsync status --config hub/bare.yaml
error: the hubsync tables are missing in this database (relation "hs_meta" does not exist)
  fix: run "hubsync admin migrate up" first, or "hubsync admin init" on a new node

$ hubsync agent --config store-017/bad-url.yaml
error: agent.hub_url needs a scheme: write https://HOST[:PORT]
  fix: set agent.hub_url to https://HOST[:PORT], for example https://hub.example.com:8443

$ hubsync agent --config bad-token.yaml
error: agent.token_file nope cannot be read: no such file or directory
  fix: write the token printed by "hubsync admin node register" into it and chmod 0400

$ hubsync hub --config hub/config.yaml
error: cannot listen on 127.0.0.1:56271 (hub.listen): address already in use
  fix: stop the other process (see: ss -ltnp | grep :56271) or change hub.listen in the config file

$ hubsync admin plan --config hub/config.yaml -f bad.yaml
error: sync.yaml line 6: unknown key "chanel" in a table entry
  fix: did you mean "channel"? Keys allowed here: channel, capture
```

A token file with group or other permission bits (for example world- or group-readable) is a warning printed before `hubsync agent` starts, not an error:

```text
warning: token file store-017/token is readable by other users (mode 0644)
  fix: chmod 0400 store-017/token
```

Also covered: an unreadable or non-PEM `hub.tls_cert_file`, `hub.tls_key_file` or `agent.tls_ca_file`, a wrong database password or database name, a `hubsync` capture function missing (`admin migrate up` not run), capture drift, a table not yet registered by `admin apply`, and unknown keys in `config.yaml` (with the allowed keys listed). Anything else prints as before.

## Verification

- `hubsync doctor --config CONFIG` exits 0 for the hub and for the agent.
- `hubsync status --config hub/config.yaml` exits 0 with the spoke `in sync`.
- A row inserted into `sale` on the spoke appears in the hub's `sale` table; a row inserted into `product` on the hub appears on the spoke.

## Rollback

`hubsync init` only writes `config.yaml` and the agent's `token` in `--dir`; delete them to undo it. `discover` and `status` only read. Reverting `admin apply` is covered in [sync-config.md](sync-config.md).
