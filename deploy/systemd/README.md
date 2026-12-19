# systemd units for Hubsync

Hardened systemd units for running one `hubsync hub` per hub host and one
`hubsync agent` per spoke host. Both read `/etc/hubsync/config.yaml` (spec
section 10); channels, tables and routes live in the hub database and are
applied with `hubsync admin plan -f` / `hubsync admin apply -f` (spec section
6), not in this config file.

Files:

- `hubsync-hub.service` — hub process (`hubsync hub`).
- `hubsync-agent.service` — spoke agent (`hubsync agent`).
- `hubsync-hub.env.example`, `hubsync-agent.env.example` — optional
  `HUBSYNC_*` environment overrides, loaded only if `/etc/hubsync/hubsync-hub.env`
  or `/etc/hubsync/hubsync-agent.env` exists (`EnvironmentFile=-...`).

Both units run as the unprivileged system user `hubsync` and apply
`NoNewPrivileges`, `ProtectSystem=strict`, `ProtectHome`, `PrivateTmp`,
`PrivateDevices`, kernel/control-group protection, restricted address families
and an empty capability set. Neither needs a `ReadWritePaths` entry: the
process reads `/etc/hubsync` and writes logs to stdout/stderr (the journal).
`agent.data_dir`, when set, is only read for free-disk telemetry. Add
`ReadWritePaths=` only if you later give the process a writable local
directory. The default listeners (`:8443`, `127.0.0.1:9090`,
`127.0.0.1:9091`) are unprivileged ports, so no capabilities are needed; if you
put a listener below 1024, use a reverse proxy or add the capability there.

`ExecStartPre` runs `hubsync doctor --config /etc/hubsync/config.yaml` so a bad
configuration, unreachable database, stale schema/capture or (for an agent)
bad token fails the start with the doctor message instead of a process crash
loop. `hubsync doctor` exits `0` all checks ok, `1` warnings only, `2` any
failure; systemd treats any non-zero `ExecStartPre` exit as failure, so resolve
warning-level findings too before starting.

## Install

Assumptions: the release binary is installed at `/usr/local/bin/hubsync`, the
configuration is `/etc/hubsync/config.yaml`, and the host runs one role (hub or
agent; install only that role's unit). On a spoke the token file is
`/etc/hubsync/token` with mode `0400` and is owned by `hubsync` so the
unprivileged service can read it.

1. Create the service user and directories:

   ```sh
   sudo useradd --system --home-dir /var/lib/hubsync --shell /usr/sbin/nologin hubsync
   sudo install -d -m 0750 -o root -g hubsync /etc/hubsync
   sudo install -d -m 0750 -o hubsync -g hubsync /var/lib/hubsync
   ```

2. Install the binary and the role's unit:

   ```sh
   sudo install -m 0755 hubsync /usr/local/bin/hubsync
   sudo install -m 0644 deploy/systemd/hubsync-hub.service /etc/systemd/system/hubsync-hub.service
   # or, on a spoke:
   sudo install -m 0644 deploy/systemd/hubsync-agent.service /etc/systemd/system/hubsync-agent.service
   ```

3. Install the configuration and secrets (never world-readable):

   ```sh
   sudo install -m 0640 -o root -g hubsync config.yaml /etc/hubsync/config.yaml
   # spoke only: the token file must have mode 0400 (spec section 10)
   sudo install -m 0400 -o hubsync -g hubsync token /etc/hubsync/token
   chmod 0400 /etc/hubsync/token
   stat -c '%a' /etc/hubsync/token   # must print 400
   ```

   For the hub, copy `tls.crt` and `tls.key` to the paths named by
   `hub.tls_cert_file` and `hub.tls_key_file`. Install the private key as
   `0600` owned by the `hubsync` service user so it is readable by the service
   and by nothing else:

   ```sh
   sudo install -m 0600 -o hubsync -g hubsync tls.key /etc/hubsync/tls.key
   sudo install -m 0644 -o root -g root tls.crt /etc/hubsync/tls.crt
   ```

   Do not use a group-readable key mode such as `0640 root:hubsync`:
   `hubsync doctor` reports `tls_key_mode` as a warning for group-readable or
   group-accessible keys (exit `1`) and as a failure for world-readable or
   world-accessible keys (exit `2`). Since `ExecStartPre` treats any non-zero
   doctor exit as a failed start, even the warning blocks the unit. A `0600`
   key owned by `root` is unreadable by the `hubsync` service (`tls_keypair`
   fails instead), so the key's owner must be the user the hub runs as. On a
   spoke, copy the hub CA bundle to `agent.tls_ca_file` if you use a private CA.
   Optionally install an env file:

   ```sh
   sudo install -m 0640 -o root -g hubsync deploy/systemd/hubsync-hub.env.example /etc/hubsync/hubsync-hub.env
   # or hubsync-agent.env.example -> /etc/hubsync/hubsync-agent.env
   ```

4. Initialise and migrate the local database with the `hubsync` role
   (spec section 4; on a spoke register the node on the hub first, see
   [`docs/runbooks/add-a-spoke.md`](../../docs/runbooks/add-a-spoke.md)):

   ```sh
   sudo -u hubsync /usr/local/bin/hubsync admin init --config /etc/hubsync/config.yaml
   sudo -u hubsync /usr/local/bin/hubsync admin migrate status --config /etc/hubsync/config.yaml
   ```

   Run `admin init` once per database before starting the service; it sets
   `hubsync.node_id`, `hubsync.max_txn_rows` and `hubsync.cross_channel` with
   `ALTER DATABASE ... SET` and registers the node row. On the hub, apply
   `sync.yaml` and install hub capture triggers before or after the first
   start:

   ```sh
   sudo -u hubsync /usr/local/bin/hubsync admin plan -f /etc/hubsync/sync.yaml --config /etc/hubsync/config.yaml
   sudo -u hubsync /usr/local/bin/hubsync admin apply -f /etc/hubsync/sync.yaml --config /etc/hubsync/config.yaml --confirm
   sudo -u hubsync /usr/local/bin/hubsync admin capture install --all --config /etc/hubsync/config.yaml
   ```

5. Check, enable and start the service:

   ```sh
   sudo -u hubsync /usr/local/bin/hubsync doctor --config /etc/hubsync/config.yaml
   sudo systemctl daemon-reload
   sudo systemctl enable --now hubsync-hub     # or hubsync-agent
   systemctl status hubsync-hub
   ```

6. Follow the logs and health (structured JSON logs go to the journal; no row
   contents are logged):

   ```sh
   journalctl -u hubsync-hub -f
   curl -fsS http://127.0.0.1:9090/readyz   # hub admin listener
   curl -fsS http://127.0.0.1:9091/readyz   # agent admin listener (optional)
   ```

   On first hub start the console generates `admin` credentials; find the
   one-time line in the journal with
   `journalctl -u hubsync-hub | grep 'hubsync console: initial login'` and
   change the password at first login (spec section 10; runbook
   [`console.md`](../../docs/runbooks/console.md)).

## Upgrading

Upgrade the **hub first, then agents, one at a time**; that order is mandatory
for the current release pair because the hub decodes `/v1/hello` strictly
(spec section 7 "Hello telemetry (D-027)"; spec section 10 "Schema
migrations"). Stop the service, replace the binary, run `hubsync admin capture
install --all` and `hubsync admin capture verify` on the node, then start the
new binary. Stop with `systemctl stop hubsync-hub` or `hubsync-agent`; starting
the service again runs `doctor` first. The full procedure, rollback limits and
rehearsal are in [`docs/runbooks/upgrade.md`](../../docs/runbooks/upgrade.md).
Application schema changes (expand and contract, hub before spokes) are in
[`docs/runbooks/schema-migration.md`](../../docs/runbooks/schema-migration.md).
