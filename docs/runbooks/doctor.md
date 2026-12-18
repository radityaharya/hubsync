# Doctor preflight

## Purpose

Tell an operator what is wrong with a hub or agent deployment before they start the process. `hubsync doctor` is read-only: it loads the same configuration as `hubsync hub` / `hubsync agent`, opens the database without running DDL, reads PostgreSQL settings and catalog state, runs the same capture verification as `hubsync admin capture verify`, and for agents probes the hub with `GET /readyz` and the read-only `GET /v1/config?since=0` endpoint.

## Preconditions

- A configuration file for the process being checked (see spec section 10).
- The database role in `database_url` can connect and read `pg_settings`, `pg_catalog` and the `hs_*` control tables.
- For agents: the hub URL is reachable from the spoke host, the token file exists, and `agent.hub_url` matches the hub's public listener (TLS is verified by the agent HTTP client; use `agent.tls_ca_file` for a private CA and `agent.tls_client_cert_file`/`agent.tls_client_key_file` when the hub requires mTLS).
- Nothing is changed by the command: no migrations, no capture install, no temporary tables.

## Status

Status: `hubsync doctor` — implemented (`--config`, `--json`); `hubsync admin capture install` — implemented; `hubsync admin migrate up` — implemented. The capture check reuses `admin.CaptureInstaller.Verify` (`internal/admin`), the same code path as `hubsync admin capture verify`; `internal/verify` remains the row-count and checksum comparison used by `hubsync admin verify`.

## Usage

```sh
hubsync doctor --config /etc/hubsync/config.yaml
hubsync doctor --config /etc/hubsync/config.yaml --json
```

Exit codes:

| Exit | Meaning |
| --- | --- |
| `0` | Every check is `ok`. |
| `1` | No failures, at least one `warn` (fix suggestions are printed). |
| `2` | At least one `fail` (the process should not be started until it is fixed). |

`--json` prints the report as JSON: `node_id`, `role`, and a `checks` array of `{name, status, detail, fix}` where `status` is `ok`, `warn` or `fail`. Tokens, passwords and row contents are never printed.

## Checks

| Check | What it verifies | Status |
| --- | --- | --- |
| `config` | The file parses, environment overrides apply and validation passes (spec section 10). | `ok` / `fail` |
| `role` | `role` is `hub` or `agent` and `node_id` matches it. | `ok` / `fail` |
| `database` | A connection can be opened and `Ping` succeeds; the latency is reported. | `ok` / `fail` |
| `server_version` | `server_version_num` is at least 14 (spec minimum). `wal_level` is reported but not required. | `ok` / `fail` |
| `privileges` | The `hs_*` tables exist, or the connection role can `CREATE` in schema `public` so migrations can create them. | `ok` / `fail` |
| `schema` | All expected `hs_*` tables exist and the database migration version equals the binary's embedded version. | `ok` / `fail` |
| `capture` | Capture verification reports no drift (trigger, mode, key columns, orphan triggers), requires `tgenabled = 'A'` (`ENABLE ALWAYS`) on capture and touch triggers, and flags `session_replication_role != origin` in role/database defaults (`pg_db_role_setting`), using the same check as `hubsync admin capture verify`. | `ok` / `fail` |
| `capture_functions` | Reminder that capture verification does not compare generated function bodies (spec section 10, schema migrations step 5): re-run `hubsync admin capture install --all` after a release or table schema migration. | `ok` (informational) |
| `max_connections` | For hubs, `max_connections` covers the hub database pool: `apply_workers + pull_pool_size + hello_pool_size + admin_pool_size + 4` (default 38), the pool size `hubsync hub` opens. | `ok` / `fail`; `ok` not applicable for agents |
| `track_functions` | Reports `track_functions`; `capture_mean_ms` telemetry requires `pl` or `all`. | `ok` (informational, fix hint when off) |
| `timeouts` | Warns when `statement_timeout` is non-zero (can cancel long applies) or `idle_in_transaction_session_timeout` is set below the spec's 60 s starting point (can drop long apply transactions). | `ok` / `warn` |
| `pg_stat_statements` | Reports whether the extension is installed or available. | `ok` (informational) |
| `applying_role` | Reads `hs_meta.applying_role`, the hubsync role allowed to use `hubsync.applying = 'on'`. Warns when the key is missing in an existing `hs_meta` (an old install before `admin init` is re-run; applying falls back to allowing any role); fails clearly when `hs_meta` itself is missing (database not migrated). | `ok` / `warn` / `fail` |
| `prepared_transactions` | Warns when `max_prepared_transactions > 0` or `pg_prepared_xacts` is non-empty; `PREPARE TRANSACTION` holds the commit-ticket lock until `COMMIT/ROLLBACK PREPARED` and stalls capturing commits. | `ok` / `warn` / `fail` |
| `hub_reachability` | For agents: `GET <agent.hub_url>/readyz` with the agent TLS settings, including `agent.tls_client_cert_file`/`agent.tls_client_key_file` when configured for hub mTLS. | `ok` / `fail`; `ok` not applicable for hubs |
| `clock_skew` | Local time minus the hub response `Date` header: `warn` above 5 s, `fail` above 60 s, `warn` if the header is missing. | `ok` / `warn` / `fail`; `ok` not applicable for hubs |
| `token_file` | The token file is a non-empty regular file, owner-readable and not world-readable; group/other permission bits produce a `warn`, world-readable produces a `fail`. | `ok` / `warn` / `fail`; `ok` not applicable for hubs |
| `token_auth` | For agents: the token is accepted using `GET /v1/config?since=0` (read-only in the hub handler) with `Authorization: Bearer`, `X-Node-Id` and the same TLS client as the agent (client certificate when configured). `401` and `403` fail with a hint. | `ok` / `fail`; `ok` not applicable for hubs |
| `tls_keypair` | Hubs: `hub.tls_cert_file` and `hub.tls_key_file` load and match (the same load `hubsync hub` does at start). With no TLS files (`insecure_plaintext`) it is `ok` with a fix hint. See [TLS](tls.md). | `ok` / `fail`; not reported for agents |
| `tls_expiry` | Hubs: leaf certificate validity with the exact UTC date: `fail` when expired or not yet valid, `warn` under 14 days left. | `ok` / `warn` / `fail` |
| `tls_san` | Hubs: SANs of the leaf; when `agent.hub_url` is set in the hub's config its hostname must be covered (`fail` otherwise). | `ok` / `warn` / `fail` |
| `tls_chain` | Hubs: number of certificates in `hub.tls_cert_file`; a lone leaf issued by another CA gets a hint to append the intermediate. | `ok` (informational) |
| `tls_key_mode` | Hubs: `hub.tls_key_file` mode; group-readable `warn`, world-readable `fail`. | `ok` / `warn` / `fail` |
| `tls_ca_file` | Agents: `agent.tls_ca_file` holds at least one PEM certificate; `fail` when unreadable, not PEM or all expired, `warn` when some are expired or the last valid one expires within 14 days; `ok` when unset. | `ok` / `warn` / `fail`; not reported for hubs |
| `hub_url_scheme` | Agents: `agent.hub_url` is `https://` (`fail` for `http://` or anything else; `http://` with the explicit `agent.insecure_plaintext: true` opt-in is `ok` with a note). Token file mode stays with `token_file`. | `ok` / `fail`; not reported for hubs |
| `disk_free` | When `agent.data_dir` is set: free bytes on the filesystem. `fail` under 512 MiB free, `warn` under 2 GiB free or under 10% of the total. | `ok` / `warn` / `fail` |
| `console` | For hubs: reports `hub.console.enabled`, environment and listen address; an unset `public_url` is informational with a hint when the hub is behind a reverse proxy. | `ok` (informational); `ok` not applicable for agents |

## Interpreting failures

- **`config` failed:** fix the YAML or the secret file named in the detail; the other checks do not run.
- **`database` failed:** the DSN, network, TLS or PostgreSQL process is wrong; the database-dependent checks are reported as not run.
- **`schema` failed with missing tables:** run `hubsync admin migrate up` on that database. If the version is behind, run the same command. If the database version is ahead of the binary, upgrade the binary first (spec section 10, schema migrations).
- **`privileges` failed:** grant create on schema `public` to the `hubsync` role (or run migrations as the owner role).
- **`capture` failed:** after migrations, run `hubsync admin capture install --all`; for an `orphan_trigger` on a table no longer in `hs_table`, run `hubsync admin capture remove --table T` on that node. `capture_functions` is a reminder to rerun install after releases that change generated trigger functions.
- **`max_connections` failed:** raise PostgreSQL `max_connections` to `apply_workers + pull_pool_size + hello_pool_size + admin_pool_size + 4` or more, or lower `hub.apply_workers` / the pool sizes.
- **`hub_reachability` failed:** check the URL, DNS, firewall and `agent.tls_ca_file`. `401`/`403` from `token_auth` mean the token or `hs_node` row does not match, not a network problem.
- **A `tls_*` check or `hub_url_scheme` failed or warned:** follow its `fix:` line and see [TLS](tls.md); after replacing the files, reload the hub (certificate and key, and client CA when configured) or the agent (CA file and client certificate/key pair when configured) with `systemctl reload` or `kill -HUP <pid>`; a bad new file is refused and the old one keeps serving.
- **`clock_skew` warned/failed:** point both hosts at the same NTP/chrony source; LWW tables alert when skew exceeds 2 s (spec section 10, alerts).
- **`timeouts` warned:** unset `statement_timeout` for the hubsync role or database, and keep `idle_in_transaction_session_timeout` at the spec starting point of `60s`.
- **`applying_role` warned:** run `hubsync admin init` (idempotent) on that node to record the hubsync role in `hs_meta.applying_role`; until then `hubsync.applying = 'on'` is honoured for every role.
- **`prepared_transactions` warned:** disable prepared transactions (`max_prepared_transactions = 0`, restart PostgreSQL) and finish any entries in `pg_prepared_xacts`; see [limits](limits.md#prepared-transactions-and-deferred-constraints).
- **`disk_free` warned/failed:** free space on the filesystem holding the PostgreSQL data directory before it fills; partition drops and vacuum need headroom.

## Notes

- The checks and their fix hints live in `internal/doctor`; SQL for the read-only settings and catalog queries lives in `sql/doctor_settings.sql`, `sql/doctor_privileges.sql`, `sql/doctor_hs_tables.sql`, `sql/doctor_migration_version.sql`, `sql/doctor_pg_stat_statements.sql`, `sql/doctor_applying_role.sql` and `sql/doctor_prepared_xacts.sql`. `sql/doctor_migration_version.sql` reads `goose_db_version` directly so doctor never creates that table on an unmigrated database; missing `hs_table`/`hs_meta` tables are reported as clear schema failures rather than raw SQL errors.
- `hubsync doctor` does not replace `hubsync admin verify` (data comparison between hub and node) or the add-a-spoke verification steps in [add a spoke](add-a-spoke.md).
