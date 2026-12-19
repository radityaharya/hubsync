# Web console

## Purpose

Operate the Hubsync web console served by the hub process: sign in with the generated first-run credentials, change or reset the password, expose it only on a trusted listener or behind a TLS proxy, and know which panels show "not collected" and why.

## Preconditions

- The hub is running (`hubsync hub --config /etc/hubsync/config.yaml`) and its database is migrated (spec section 10).
- You can reach the hub admin listener (`hub.admin_listen`, default `127.0.0.1:9090`) from a loopback or private interface, or you have configured `hub.console.listen` on a private network or behind a TLS proxy.
- `hub.console.enabled` is true (the default).

## Status

Status: `hubsync hub` (console mount, first-run credentials, insight sampler) — implemented; `hubsync admin console reset-password` — implemented; `make web` — implemented.

## Where it listens

- By default the console is mounted on the hub admin listener at `/console/`: `hub.listen` (default `:8443`) is the public API and never serves `/console`; `hub.admin_listen` (default `127.0.0.1:9090`) serves `/healthz`, `/readyz`, `/metrics`, `/console/` and redirects `GET /` to `/console/`. Keep the admin listener bound to localhost or a private interface (spec section 10).
- `hub.console.listen` (default empty) serves the console on its own address instead (for an operator network). TLS follows `hub.tls_cert_file` / `hub.tls_key_file` when set; without them the console listener serves plain HTTP and the hub logs a WARN that credentials travel in clear unless behind a TLS proxy. When `hub.console.listen` is set, the admin listener no longer mounts `/console/` or the `/` redirect.
- Configuration keys (all under `hub.console`, with `HUBSYNC_HUB__CONSOLE__*` environment overrides in the usual `__` form):

  | Key | Default | Meaning |
  | --- | --- | --- |
  | `enabled` | `true` | Build and mount the console; `false` skips it with no credentials or sampler. |
  | `listen` | `""` | Empty: serve on `hub.admin_listen`. Set: serve on this address instead, using `hub.tls_*` when set. |
  | `trusted_proxies` | `[]` | CIDR list whose `X-Forwarded-Proto` / `X-Forwarded-For` are trusted; empty ignores both headers. |
  | `allow_plaintext_remote` | `false` | Explicit override to allow plaintext console on a non-loopback listener; the hub refuses to start otherwise and logs a loud WARN when overridden. |
  | `environment` | `prod` | Label shown in the sidebar and build identity. |
  | `lag_target` | `30s` | Lag target shown and used by console views; must be positive. |
  | `public_url` | `""` | Base URL for new-spoke install snippets; empty falls back to the request host. |

- The Compose development stack publishes `hub-1` on `127.0.0.1:19090` and `hub-2` on `127.0.0.1:19093` (both map container port 9090; see `deploy/docker-compose.yml` and `deploy/config/hub-1.yaml`). Open `http://127.0.0.1:19090/console/` there. Never publish the hub public listener's `/console` path (it does not exist) or a plaintext console listener on an untrusted network.

## First login

1. On the first start against a database with no `console_admin` row, the hub creates console user `admin` with a random 20-character password. Only the hub whose insert won logs the WARN message `console: initial credentials generated` once, and writes one plain line to stderr: `hubsync console: initial login <user> / <password> (change it after first login)`. Restarts and the other hub in an HA pair read the stored hash and do not log it again. The hash lives in the hub database `hs_meta` key `console_admin`, so `hub-1` and `hub-2` share it.
2. Open `http://<admin-host>:<admin-port>/console/` and sign in with the printed username and password. The console and API keep `Me.must_change: true` and answer `403 forbidden` "change the initial password" on every other endpoint until you change it; only `GET /console/api/me`, `POST /console/api/credentials` and `POST /console/api/logout` work.
3. Change the password on the first-login screen (or `POST /console/api/credentials` with `current_password` and a `new_password` of at least 12 characters, not equal to the username, and the header `X-Hubsync-Console: 1`). The change stores the new PBKDF2 hash, bumps the session epoch so other sessions die, clears the must-change flag and sets a fresh 12-hour `hubsync_console` cookie. The new password is never logged.
4. On the first login the console asks for a new password; after that all panels (Overview, Performance, Spokes, Spoke detail, Errors, Conflicts, Config, Settings) work. A spoke created in the console receives its API token once; the token then works against the public hub `/v1/hello` endpoint like a CLI-registered token.

If you lose the password, run on the hub host (using the hub config and database, like the other admin commands):

```sh
umask 077
hubsync admin console reset-password > /tmp/console-password.txt
```

The command prints `<username> <password>` once to stdout (and nothing to logs), stores the new hash, sets the must-change flag and invalidates every existing session. Read the line, sign in, change the password at first login, and remove the temporary file. The username stays whatever was stored (default `admin`).

## Putting it behind a TLS proxy

- Preferred: keep `hub.admin_listen` on `127.0.0.1` and use an SSH tunnel or a TLS-terminating reverse proxy (for example nginx or HAProxy in HTTP mode) that forwards to `127.0.0.1:9090` and sends `X-Forwarded-Proto: https`. Add the proxy's CIDR to `hub.console.trusted_proxies` so `Secure` cookies and the login throttle use the forwarded headers; from untrusted peers both headers are ignored. Restrict the proxy path and source addresses to operators.
- Alternatively set `hub.console.listen` on a private interface together with `hub.tls_cert_file` and `hub.tls_key_file`; the console listener then serves HTTPS with TLS 1.2 or newer like the public listener. Without those TLS files the console listener is plain HTTP and the hub logs a WARN: credentials travel in clear unless behind a TLS proxy.
- Never bind either listener to the public internet without TLS: the hub refuses to start a plaintext console on a non-loopback listener unless `hub.console.allow_plaintext_remote: true` is set (it logs a loud WARN and `security check`/`doctor` flag it). The cookie `Secure` flag follows request TLS or `X-Forwarded-Proto: https` from a trusted proxy, and the login throttle is in memory per hub process. Optional agent mTLS (`hub.tls_client_ca_file`) applies to the public agent listener only, not the console listener.

## What is "not collected" and why

The hub only shows data it actually has. Agents report `agent_version`, `schema_version`, clock and per-channel lag, and a `telemetry` object in `/v1/hello` (D-027); the hub database stores nodes, cursor ack positions, outbox/batch rows, conflicts and dead letters. The following fields are `null` in the DTO and displayed as "not collected" instead of invented:

- Per-stage latency is collected only where the agent can time it: `push_mean_ms`, `pull_mean_ms` and `apply_mean_ms` are agent-side means over a 5 minute window (successful `/v1/push` and `/v1/pull` round trips up to the response headers, and local apply of pulled batches; absent when the window has no sample). A per-table capture or batching breakdown, hub-queue wait beyond the push round trip, and delivery beyond what the hub measures stay null.
- `retry_rate` is `retries_total / attempts_total` from the agent (hub requests that ended in a transport error, timeout, 429 or 5xx over all requests since the agent started; clamped to 0..1, null until both counters are reported and while `attempts_total` is 0), shown on the spoke detail and in the Performance network table; `paced_seconds` is the wait the hub imposed with `429 channel_busy` `Retry-After` in the last 5 minutes. When fresh telemetry has `paced_seconds > 0` the spoke state becomes `paced` ("paced by hub, Ns busy in the last 5m"), shown under the `behind` filter and counted with it on the Spokes page, Overview banner/tile/worst-behind and behind history. Retry and timeout thresholds are not used for classification; `slow_link` uses `rtt_ms > 1000`.
- `clock_offset_seconds` is the hub-measured `clock_offset_ms` (agent `clock` minus hub receive time in whole milliseconds, stored with the telemetry report); it turns amber above `clock_limit_seconds` (default 2 s). `WaitingToHub` is `backlog_rows` from telemetry (null until reported); `WaitingToSpoke` comes from the hub outbox.
- A hub-rejected push (D-037.4) is stored in `hs_meta` key `push_error:<node_id>` as JSON `{at,code,message,channel}` for `apply_failed`, `too_large` or `bad_batch` (including forged-origin and owner_violation rejections). The spoke is shown as `failing` with the hub's sanitised error text on the spoke page, and the Errors page adds a `push_rejected` group; the record is deleted when the next push from that spoke succeeds. `hubsync status` shows the same state and `last_error`.
- A push with rows skipped for having no route is recorded in `hs_meta` key `push_skipped:<node_id>` as JSON `{at,code,message,channel,tables,rows}`. It does not fail the node: the spoke detail returns `push_skipped`, the event log shows a warning, and the Errors page adds a `push_skipped` group; the record is cleared by the next clean push.
- Still not collected: compression ratio per spoke (only the algorithm name is reported), per-table capture or batching cost, standby replication lag and hub database disk usage/growth. Agent disk free/total/used, memory and outbox rows come from telemetry when reported (disk gauges only when `agent.data_dir` is set) and stay null otherwise.

A later protocol extension can add those remaining gauges to `/v1/hello`; until then they stay null.

## History retention

Chart history (lag series, rates, failing/behind counts, config-version annotations) is kept in memory by the hub's insight sampler: every 15 seconds, 15-second resolution for the last 6 hours and 1-minute resolution for the last 7 days. It restarts empty with the hub process and is not written to PostgreSQL, so after a restart the UI marks `history_since` as the first sample it holds. Durable per-node and batch state comes from the hub database and is not affected by a restart.

## Response bounds

The console caps its reads of tables that grow with history so a large fleet or a long outage cannot let one request consume the admin database pool or produce an unbounded JSON response:

- Errors returns the newest 200 dead letters and the newest 1000 failed batches (newest first); Overview also groups at most the newest 1000 failed batches. When more failed batches exist, both responses set `failed_batches_truncated: true`: group `count` and `first` on Errors only cover the newest 1000, and Overview omits the "without a failed batch record" item because an uncovered failing spoke may own an older batch beyond the cap. The UI shows a note when this flag is set.
- Spoke detail returns at most the newest 200 event lines. The event query reads only batches that can produce an event (a failed batch, or an acked batch with attempts above zero), ordered by event time (`COALESCE(acked_at, created_at)` for acked batches, `created_at` for failed ones), and at most the newest 200 of those; an old-created batch that was acked recently is kept, while healthy acked batches and older history stay out of the request.
- Conflicts is already keyset-paginated (200 rows maximum per request, default 50) and the Spokes list is capped at 500 rows per page (default 50).

Older dead letters and failed batches are not deleted; use `hubsync admin deadletter list` / `show` and SQL against `hs_dead_letter` / `hs_batch` to inspect them.

## SPA build

The web app source lives in `web/`; `make web` runs `scripts/build-web.sh` (`npm ci && npm run build`) and copies `web/dist` into `internal/console/webui/dist`, which the Go binary embeds. `make build` runs the web build only when `web/` exists, so a checkout without the web app still compiles and `/console/` answers 200 with the built-in "Hubsync console is not built. Run scripts/build-web.sh" page; the Dockerfile builds the web stage when `web/package.json` exists and otherwise keeps the fallback page. Use `make docs-check` after changing CLI commands or docs.

## Verification

- `curl -fsS http://127.0.0.1:9090/healthz` and `/readyz` answer `ok`; `/metrics` is unchanged.
- `curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:9090/console/` prints `200`; `curl -sS -I http://127.0.0.1:9090/` shows a redirect to `/console/`; the public listener returns `404` for `/console/`.
- `hubsync admin console reset-password` exits 0 and prints one line to stdout with the username and new password; rerunning it generates a different password and invalidates old sessions.
- After a hub restart the stderr log does not contain a second `console: initial credentials generated` or `hubsync console: initial login` line, and the changed password still signs in.
- Six wrong logins in 5 minutes answer `429` with `Retry-After` (first five `401`).
- `SELECT key FROM hs_meta WHERE key IN ('console_admin', 'console_session_key', 'console_session_epoch');` lists the stored credential metadata; never print the values.
