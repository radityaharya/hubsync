# Hubsync security model

This document covers the authentication model (spec section 7), the security
requirements of spec section 10, the commands that check or rotate them, and
the known gaps for v1.

## Tokens

- Every store node has a random 256-bit API token (`internal/auth.NewToken`
  reads 32 bytes from an injectable `io.Reader`, never `math/rand`, and encodes
  them as 43 characters of URL-safe base64 without padding).
- The hub stores only `sha256(token)` in `hs_node.token_hash`. The plaintext
  token is shown once by `hubsync admin node register` or
  `hubsync admin node token rotate` and is never written to logs.
- A request carries `Authorization: Bearer <token>` and `X-Node-Id: <node_id>`.
  The middleware compares the SHA-256 of the bearer token with
  `hs_node.token_hash` using `subtle.ConstantTimeCompare`. A token presented
  with another node id fails with the same `401 unauthorized` body as any other
  authentication failure; the response never says which part failed.
- Tokens on spokes live in the file named by `agent.token_file` and must have
  mode `0400`.

### Rotation and the grace window (D-024)

The `hs_node` DDL is frozen with a single `token_hash` column, so the previous
token is kept in `hs_meta`:

- Key: `token_prev:<node_id>`
- Value: `<hex sha256>|<RFC3339 UTC expiry>`

`hubsync admin node token rotate --node N [--grace 24h] [--token-file PATH]`
runs in one transaction: it locks the `hs_node` row, copies the current hash
into `token_prev:<node_id>` with expiry `now + grace` (or deletes the previous
key when `--grace 0`), and replaces `token_hash` with the new token. It changes
nothing else on the row.

During authentication the middleware accepts the current token or the previous
token while `clock.Now() < expiry`. The clock is the hub's injected clock. An
expired or malformed previous entry is ignored. Rotating a second time replaces
`token_prev:<node_id>`, so the token from two rotations ago stops working
immediately; only the current and the latest previous token are valid. There is
no janitor job for expired entries: the next rotation overwrites or deletes the
key lazily.

`--grace` defaults to `hub.token_grace` from the config when a config is
available (24 h by default). `--token-file` writes the new token to that path
with mode `0400` and prints only the path; without it the token is printed once
to stdout. The token is never logged.

`hubsync admin node token show --node N` prints only whether a previous token is
still valid and its expiry (or `none` / `invalid`). It never prints hashes or
tokens.

### Rotation procedure for a spoke

1. On the hub, confirm the node id and rotate its token:

   ```sh
   hubsync admin node token show --node store-017
   umask 077
   hubsync admin node token rotate --node store-017 --token-file /tmp/store-017.token
   ```

   `--grace` defaults to `hub.token_grace` (24 h); use `--grace 0` to revoke the
   old token immediately if it leaked.

2. Copy `/tmp/store-017.token` to the spoke host's token file
   (`/etc/hubsync/token`), set mode `0400`, and remove the temporary copy:

   ```sh
   install -m 0400 /tmp/store-017.token /etc/hubsync/token
   rm -f /tmp/store-017.token
   stat -c '%a' /etc/hubsync/token   # must print 400
   ```

3. Restart the spoke's `hubsync agent` so it reads the new token file. During
   the grace window both the old and new tokens work, so the spoke keeps
   syncing if the restart happens before expiry.

4. Confirm the spoke rejoins and, after grace expires, the old token is
   rejected. `hubsync admin node token show --node store-017` reports the
   previous token as `expired at ...` once the grace window has passed.

## TLS

- The hub serves HTTPS with TLS 1.2 or newer; `tls_cert_file` and
  `tls_key_file` must be set together. Plaintext HTTP requires
  `insecure_plaintext: true`, which is intended for in-process tests and
  loopback-only use.
- Agents never disable TLS for the hub connection. `agent.tls_ca_file` adds a
  private CA bundle to the system roots.
- The hub admin listener (`/metrics`, `/healthz`, `/readyz`) must be bound to
  localhost or a private interface; it is never public.
- `insecure_plaintext: true` on a non-loopback hub listener is reported by
  `hubsync admin security check`.

## Database roles

- The `hubsync` role owns `hs_*` objects and can write synced tables.
- Application roles cannot touch `hs_*` tables and cannot read
  `hs_node.token_hash`. They own/write their own application tables.
- `hubsync admin security check` queries `pg_roles` and `has_table_privilege` /
  `has_column_privilege` for non-superuser roles other than `hubsync` and
  reports any privilege on an `hs_*` table and any SELECT on
  `hs_node.token_hash`.
- Ownership of application tables and write privileges are checked by
  `hubsync admin ownership check`.

## Web console

The web console is mounted by the hub process (default `hub.console.enabled: true`) on the admin listener, `hub.admin_listen` (default `127.0.0.1:9090`) under `/console/`; `GET /` on that listener redirects to `/console/`. The public hub listener never serves the console. When `hub.console.listen` is set, the console is served on that address instead, using the hub TLS configuration when `hub.tls_cert_file`/`hub.tls_key_file` are set; without TLS the hub logs a WARN that credentials travel in clear unless behind a TLS proxy. The admin listener and any plaintext console listener must stay on localhost or a private interface.

- **Credentials:** stored only in the hub database `hs_meta` key `console_admin` as `v1|<username>|<salt hex>|<iterations>|<pbkdf2-sha256 hex>` (PBKDF2-SHA256, 600,000 iterations, 16-byte salt, standard library `crypto/pbkdf2`). The session signing key is `hs_meta` key `console_session_key` (32 random bytes, hex). Both live in the hub database so `hub-1` and `hub-2` share them; they are never in a file or the config.
- **First run:** with no `console_admin`, the hub creates user `admin` with a random 20-character password (no look-alike characters) and logs the message `console: initial credentials generated` at WARN once, from only the hub whose insert won, plus one plain-text line on stderr so it survives JSON logging. The password is printed once and must be changed at first login (`Me.must_change: true`); until then every console API endpoint except `GET /me`, `POST /credentials` and `POST /logout` answers `403 forbidden` "change the initial password". Restarts and the other hub never log the credentials again.
- **Changing it:** `POST /console/api/credentials` verifies the current password, enforces 12+ characters and not equal to the username, stores a new hash, bumps `console_session_epoch` so every other session dies, and sets a fresh cookie. The new password is never logged. `hubsync admin console reset-password` generates a new password, stores its hash, bumps the session epoch and prints the username and new password once to stdout; it writes nothing to logs.
- **Sessions:** cookie `hubsync_console` is `HttpOnly`, `SameSite=Strict`, `Path=/console`, 12-hour lifetime, and `Secure` when the request came over TLS or carried `X-Forwarded-Proto: https`. Session values are HMAC-SHA256 signed and carry the epoch. State-changing methods require the `X-Hubsync-Console: 1` header as a CSRF guard.
- **Login throttle:** 5 failures in 5 minutes per client IP and username (and 20 per IP) in memory, then `429 busy` with `Retry-After`; wrong username and wrong password return the same `401 unauthorized` body, and comparison is constant-time.
- **Response headers:** every console response carries `Content-Security-Policy: default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'`, `X-Content-Type-Options: nosniff` and `Referrer-Policy: no-referrer`; API responses are `Cache-Control: no-store`. Logs record method, path, status, duration, user and request id, never request bodies or passwords.
- **Not collected:** agent disk and memory, capture cost, uptime, compression ratio per spoke, RTT, per-stage latency and standby lag are `null` in the DTO and shown as "not collected" because agents do not report them in `/hello` yet. In-memory history restarts with the hub.

## Logs

- Logs are structured `slog` records with `node_id`, `peer`, `batch_id`,
  `table` and `channel`; they never contain row contents, tokens or DSN
  passwords.
- Authentication failures log only the node id and a reason class, never the
  bearer token or hash.
- `hubsync admin token rotate` and `token show` never log the new token or hash
  material; `--token-file` prints only the path.
- `internal/logaudit.AssertNoRowData` drives integration tests that run real
  push, pull, load, apply-failure, admin plan/apply, janitor purge and
  CLI/startup flows at DEBUG with canary row values, a canary token and a canary
  DSN password, failing if any canary appears in a log line.

## Commands and exit codes

| Command | Purpose | Exit codes |
| --- | --- | --- |
| `hubsync admin node token rotate --node N [--grace D] [--token-file PATH]` | Issue a new token and keep the old one for `D` (default config `token_grace` or 24h) | 0 ok, 1 error (unknown node, hub node, node without token, bad flags) |
| `hubsync admin node token show --node N` | Show previous-token validity and expiry | 0 ok, 1 error |
| `hubsync admin security check` | Check hs_* privileges, `hs_node.token_hash` access, plaintext hub config and agent token file mode | 0 clean, 3 issues found, 1 error |
| `hubsync admin ownership check` | Check application table ownership and write privileges | 3 issues found (see ownership docs) |
| `hubsync admin console reset-password` | Generate a new console password, invalidate sessions and print username + password once to stdout | 0 ok, 1 error |

## Known gaps for v1

- mTLS is optional (load balancer or `tls.Config.ClientAuth`) and is not
  required or configured by hubsync itself.
- Tokens have no expiry of their own; the only way to expire or revoke a token
  is `hubsync admin node token rotate` (with `--grace 0` to revoke the previous
  token immediately). There is no scheduled automatic rotation and no
  node disable/delete command in v1.
- Expired `token_prev:<node_id>` entries are removed lazily on the next
  rotation; there is no janitor sweep.
- The hub admin listener uses plaintext HTTP; it must be protected by network
  placement (loopback or private interface).
