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

With `--token-file`, the destination is resolved and checked before the
rotation transaction commits, so an unwritable directory, a read-only mount, a
non-regular file, a symlink loop or an existing file owned by another user
fails before the database hash changes. On success the file is replaced
atomically through a temporary sibling with mode `0400`; if the path is a
symlink, the link is kept and its target is updated in the target's directory.
Atomic replacement needs write permission on the target's directory and
preserves the existing file's owner and group. When the directory is not
writable, an existing regular file owned by the invoking user is rewritten in
place instead (still mode `0400`, but a crash mid-write can leave a partial
token). The window between committing the new hash and finishing the file
write is unavoidable: if the write still fails after preflight, the error says
so and the operator must rotate again.

`hubsync admin node token show --node N` prints only whether a previous token is
still valid and its expiry (or `none` / `invalid`). It never prints hashes or
tokens.

### Token operability

`hubsync admin node token list` prints each store node with its `created_at`
from `hs_node` and the last rotation and last successful authentication times.
Because `hs_node` has no rotation/last-used columns and v1 adds no migration,
these two timestamps live in existing `hs_meta` keys:

- `token_rotated:<node_id>` — written in the same transaction as a rotation
  (RFC3339Nano UTC).
- `token_last_used:<node_id>` — written by the hub after a successful token
  authentication, at most once per minute per node per hub process (an
  in-memory throttle on `PoolNodeLookup`); failures are ignored and never fail
  the request.

The list shows `never` when a key is absent and never prints hashes or tokens.
Removing a spoke deletes both keys with `token_prev:<node_id>`. The throttle is
per hub process, so two hub processes can each write once per minute per node.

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
- **Optional mTLS for agents (default off):** setting `hub.tls_client_ca_file`
  (requires hub TLS) makes the public hub listener require and verify a client
  certificate signed by that CA (`tls.RequireAndVerifyClientCert`). In addition
  to the bearer token, the request middleware requires the verified client
  certificate to identify the authenticated node id: its Subject CommonName, a
  DNS SAN, or a URI SAN (exact string or last path segment) must equal the node
  id; a mismatch gets the same `401 unauthorized` body. Agents enable mTLS with
  `agent.tls_client_cert_file` and `agent.tls_client_key_file` (set together).
  The operator console listener keeps server TLS without agent client
  certificates. Both `hub.tls_client_ca_file` and the agent client pair are
  re-read on `SIGHUP` with the same atomic swap/refuse-bad-file behaviour as
  the existing TLS files; a bad file logs ERROR and the previous CA/certificate
  keeps serving. The hub CA file is only the configured client CA bundle (not
  the system roots).
- Agents never disable TLS for the hub connection. `agent.tls_ca_file` adds a
  private CA bundle to the system roots. The agent refuses a redirect from
  `https://` to `http://`, so the bearer token is never resent in clear.
- TLS 1.0 and 1.1 are refused; of the TLS 1.2 suites only ECDHE ones are
  accepted (no RC4, 3DES or static-RSA key exchange). Verified by
  `test/tlscheck`.
- Certificate and key files (hub), the hub client CA file, and the CA file and
  client certificate/key files (agent) are read at start and again on
  `SIGHUP`, with no restart (D-037 item 5). The hub serves the
  certificate through `GetCertificate` backed by an atomic pointer: a pair that
  loads and matches is used by new handshakes (the console listener included),
  anything else is refused with an ERROR log and the old pair keeps serving;
  established connections are not dropped. The agent swaps its trusted pool for
  new connections and closes idle ones; an unreadable or invalid CA file is
  refused and the old pool stays. Neither process exits on `SIGHUP`; `SIGTERM`
  and `SIGINT` still stop gracefully. Replacing a file without `SIGHUP` changes
  nothing. See [TLS runbook](runbooks/tls.md).
- `hubsync doctor` checks the key pair, leaf expiry (warning under 14 days,
  failure when expired), SAN coverage, key file mode, the agent CA file and
  `agent.hub_url` scheme; it also flags a console that would serve plaintext on
  a non-loopback listener. Keep the hub key file mode `0600`.
- The hub admin listener (`/metrics`, `/healthz`, `/readyz`) must be bound to
  localhost or a private interface; it is never public.
- `insecure_plaintext: true` on a non-loopback hub listener is reported by
  `hubsync admin security check` (`hub_insecure_plaintext`), which also reports
  a plaintext console on a non-loopback listener
  (`hub_console_insecure_plaintext`, including when
  `hub.console.allow_plaintext_remote: true` overrides the startup refusal).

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

The web console is mounted by the hub process (default `hub.console.enabled: true`) on the admin listener, `hub.admin_listen` (default `127.0.0.1:9090`) under `/console/`; `GET /` on that listener redirects to `/console/`. The public hub listener never serves the console. When `hub.console.listen` is set, the console is served on that address instead, using the hub TLS configuration when `hub.tls_cert_file`/`hub.tls_key_file` are set (the admin listener itself is always plaintext). **Plaintext remote exposure is refused at startup:** if the console is enabled and would be served over plaintext HTTP on a non-loopback listener (any non-loopback `hub.admin_listen` when mounted there, or a non-loopback `hub.console.listen` without hub TLS), the hub refuses to start unless `hub.console.allow_plaintext_remote: true` is set explicitly; with the override it logs a loud WARN naming the listener. The Compose deploy configs set the override with a comment because the admin listener is reachable only inside the private Docker network and is published on host loopback. `hubsync doctor` fails/warns on the same condition and `security check` reports it. The admin listener and any plaintext console listener must stay on localhost or a private interface. **Trusted proxies:** `hub.console.trusted_proxies` is a CIDR list (empty by default = no proxy trusted). `X-Forwarded-Proto` and `X-Forwarded-For` are honoured only when the direct peer (`RemoteAddr`) is inside one of those prefixes; otherwise they are ignored.

- **Credentials:** stored only in the hub database `hs_meta` key `console_admin` as `v1|<username>|<salt hex>|<iterations>|<pbkdf2-sha256 hex>` (PBKDF2-SHA256, 600,000 iterations, 16-byte salt, standard library `crypto/pbkdf2`). The session signing key is `hs_meta` key `console_session_key` (32 random bytes, hex). Both live in the hub database so `hub-1` and `hub-2` share them; they are never in a file or the config.
- **First run:** with no `console_admin`, the hub creates user `admin` with a random 20-character password (no look-alike characters) and logs the message `console: initial credentials generated` at WARN once, from only the hub whose insert won, plus one plain-text line on stderr so it survives JSON logging. The password is printed once and must be changed at first login (`Me.must_change: true`); until then every console API endpoint except `GET /me`, `POST /credentials` and `POST /logout` answers `403 forbidden` "change the initial password" (the gate matches the escaped path, so percent-encoded spellings never pass for an allowed route). Restarts and the other hub never log the credentials again.
- **Changing it:** `POST /console/api/credentials` verifies the current password, enforces 12+ characters and not equal to the username, stores a new hash, bumps `console_session_epoch` so every other session dies, and sets a fresh cookie. The new password is never logged. `hubsync admin console reset-password` generates a new password, stores its hash, bumps the session epoch and prints the username and new password once to stdout; it writes nothing to logs.
- **Sessions:** cookie `hubsync_console` is `HttpOnly`, `SameSite=Strict`, `Path=/console`, 12-hour lifetime, and `Secure` when the request came over TLS or, from a configured trusted proxy peer, carried `X-Forwarded-Proto: https` (the rightmost protocol value; untrusted headers are ignored). Session values are HMAC-SHA256 signed and carry the epoch. State-changing methods, including `POST /login`, require the `X-Hubsync-Console: 1` header as a CSRF guard. The session value is canonical base64url (strict decoding plus a re-encode check), so exactly one cookie string is valid per session. Session validity (epoch, user, expiry) is read from the database on every request; there is no in-process cache, so a reset from `hubsync admin console reset-password` or from the other hub kills a stolen cookie at once.
- **Login throttle:** 5 failures in 5 minutes per client IP and username (and 20 per IP) in memory, then `429 busy` with `Retry-After`; wrong username and wrong password return the same `401 unauthorized` body, and comparison is constant-time. An attempt is reserved atomically before the password check (and refunded when the password is right), so parallel guesses cannot outrun the limit. The client address is `RemoteAddr` by default. When the direct peer is a configured trusted proxy, `X-Forwarded-For` is walked right to left skipping trusted proxy hops (malformed chains fall back to `RemoteAddr`); IPv6 is bucketed per /64 and IPv4-mapped addresses equal their IPv4 form; usernames are lower-cased and trimmed, and names that cannot be a stored username share one bucket, so the map is bounded in both size and key length.
- **Response headers:** every console response carries `Content-Security-Policy: default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'`, `X-Content-Type-Options: nosniff` and `Referrer-Policy: no-referrer`; API responses are `Cache-Control: no-store`. Logs record method, path, status, duration, user and request id, never request bodies or passwords.
- **Not collected:** compression ratio per spoke (only the algorithm name is reported), standby replication lag, per-table capture or batching latency breakdown, and hub database disk usage/growth are `null` in the DTO and shown as "not collected". Agent disk and memory gauges, uptime, capture mean time, outbox rows and RTT come from the agent's `/v1/hello` telemetry when reported (disk gauges only when `agent.data_dir` is set), so they stay `null` only until an agent reports them. In-memory history restarts with the hub.

## Threat model and tested attacks

The attacker is anyone who can reach the public hub listener (node endpoints) or the console listener (operator network), holds no valid credential, and may also hold a stolen but outdated session cookie or node token. The console and hub are assumed to sit behind the network placement described above; TLS and database access control are out of scope here. Every attack below has a test; `test/security` runs them black-box against the real console handler (real `console/auth` on Postgres) and the real hub public handler.

| Attack | Defence | Test |
| --- | --- | --- |
| Node token: another node's token with a spoofed `X-Node-Id` | Hash compared per node; same 401 body for every failure | `test/security` `TestSec_NodeTokenAttackTable` |
| Node token: malformed, padded, re-cased, truncated, doubled, NUL or newline suffixed, hash-as-token, 60 KiB | Token is hashed as text, never decoded; exact match only | `TestSec_NodeTokenAttackTable` |
| Node token: second spelling of one token through unused trailing base64 bits | Hash of the text, no decoding; all 64 last characters tried | `TestSec_NodeTokenAttackTable`, `internal/auth` `TestSec_TokenNotMalleable` |
| Node id: SQL, LIKE wildcard, traversal, NUL, newline, confusable Unicode, 10 KiB | Node id pattern `^[a-z0-9][a-z0-9_-]{0,62}$`; raw id never logged | `TestSec_NodeTokenAttackTable`, `TestSec_NodeAuthLogHygiene` |
| Header smuggling: duplicate `X-Node-Id` or `Authorization`, comma-joined ids, proxy identity headers | One value is read and the same value is used by handlers; proxy headers ignored | `TestSec_NodeHeaderSmuggling` |
| Rotation: old token after grace, after second rotation, after `--grace 0`, used as another node | Previous-token entry per node, hub clock, exact expiry instant | `TestSec_NodeTokenRotationGrace` |
| Oversized or hostile bodies on hello, ack, load finish | `MaxBytesReader` on every node endpoint; 4xx, never 5xx | `TestSec_NodeBodySizeLimits` |
| Paused (disabled) or blocked node keeps using its token | `403 node_blocked` on hello, push, pull, load **and `GET /v1/config`**; needs_load/loading may still read config to bootstrap and push pending local outbox batches for the loader to drain | `TestSec_DisabledNodeCannotUseEndpoints` |
| Login throttle bypass: rotating `X-Forwarded-For` and other proxy headers, source port, username case, whitespace, Unicode look-alikes, unique junk names, IPv6 /64 rotation, IPv4-mapped spelling | Key is `RemoteAddr` normalised by default; `X-Forwarded-For` is used only from configured `trusted_proxies` CIDRs, username normalised, IPv6 per /64 | `TestSec_LoginThrottleBypassAttempts`, `internal/console/auth` `TestSec_Throttle*`, `TestConsoleAuth_ClientIPTrustedProxies` |
| Spoofed `X-Forwarded-Proto: https` from an untrusted peer | Ignored unless peer is in `hub.console.trusted_proxies` | `TestConsoleAuth_SecureCookieDefault`, `TestSec_CookieAttributesAndForgery` |
| Concurrent guesses outrun the limit (check, slow PBKDF2, record) | Atomic reserve before the password check, refund on success | `TestSec_ConcurrentGuessesAreCounted`, `TestSec_ConcurrentLoginsCannotOutrunThrottle`, `TestSec_ThrottleReserveIsAtomic` |
| Legitimate admin locks themselves out by logging in repeatedly | Refund on success | `TestSec_LoginDoesNotBurnTheThrottleBudget`, `TestSec_ThrottleRefund` |
| Throttle map memory growth (many addresses, 200 KB usernames) | 4096-entry bound, keys at most 32 bytes, junk names share a bucket | `TestSec_ThrottleMapStaysBounded`, `TestSec_ThrottleKeysAreBounded` |
| Account lock-out by cross-site login posts | `POST /login` needs the custom header | `TestSec_LoginRequiresCSRFHeader`, `TestSec_EveryRouteRequiresSessionAndCSRF` |
| Cookie forgery: garbage, unsigned, no-signature, payload only, doubled, other key | HMAC-SHA256 verified before anything is read | `TestSec_EveryRouteRequiresSessionAndCSRF`, `internal/console/auth` `TestConsoleAuth_SessionTampered` |
| Cookie malleability: other spellings of a valid cookie (unused trailing base64 bits, padding, whitespace, standard alphabet) | Strict base64url decode plus re-encode comparison; all 64 last characters of both segments tried | `internal/console/auth` `TestConsoleAuth_SessionCookieNotMalleable`, `TestConsoleAuth_SessionRejectsPaddingAndWhitespace` (this was the cause of the flaky `SessionTampered` case) |
| Replay of a cookie after password change or reset, including a reset from another process | Epoch in the cookie compared with the database on every request (cache removed) | `TestSec_PasswordChangeKillsOtherSessionsAndOldPassword`, `TestSec_ResetPasswordKillsSessionsAcrossProcesses`, `internal/console/auth` `TestSec_SessionDiesImmediatelyWhenEpochBumpedElsewhere` |
| Session for a user that no longer exists | User compared with the stored credentials | `TestSec_SessionExpiryIsEnforcedServerSide` |
| CSRF: any non-GET route without the header, wrong values, header or token in the query string | `Auth.Require` (and the login middleware) demand exactly `X-Hubsync-Console: 1`; nothing reaches the Writer | `TestSec_EveryRouteRequiresSessionAndCSRF` (one table over `console.Routes`, read from the router) |
| Forced-change gate: any route but `GET /me`, `POST /credentials`, `POST /logout` while the initial password stands, including `%2F` spellings that end in `/api/me` | Gate matches the escaped path and refuses encoded spellings | `TestSec_ForcedChangeGateOnEveryRoute`, `internal/console/auth` `TestSec_InitialGateNotBypassedByEncodedSlash` |
| Path traversal and dot-file read in the SPA file server (`..`, `%2e%2e`, `%2f`, `%5c`, `%252e`, NUL, `.env`, `..x`) | Dot-leading and backslash/NUL segments refused; `fs.FS` rooted at dist | `internal/console` `TestSec_SPAPathTraversal` |
| Open redirect | The only redirect is `/console` to `/console/` (relative, fixed) | `internal/console` `TestSec_NoOpenRedirect` |
| Missing security headers on any answer (200, 204, 4xx, 5xx, SPA, redirect, HEAD) | Headers set before routing; API answers `Cache-Control: no-store` including 401/403 written by the authenticator | `internal/console` `TestSec_SecurityHeadersOnEveryResponse` |
| Error bodies leaking Go types, DSNs, table names or echoed input | Fixed messages; decode errors name only the JSON field | `internal/console` `TestSec_DecodeErrorsDoNotLeakGoInternals`, `TestSec_ErrorBodiesNeverCarryInternals` |
| Host header injection into the install snippets that contain the node token | Only `hostname[:port]`, IPv4 or `[IPv6][:port]` accepted, else the configured public URL | `internal/console` `TestSec_CreateSpokeHostHeaderIsSanitised` |
| Passwords or tokens in logs (initial password, wrong guesses, changes, resets, bearer tokens, query strings, headers) in any encoding | `logaudit.AssertNoRowData` checks plain, JSON, URL, base64, hex and sha256 spellings; `AssertNoCredentials` checks the shapes Bearer, `user:pw@` URLs, `password=` and the initial-login line | `TestSec_LogHygiene`, `TestSec_NodeAuthLogHygiene`, `internal/logaudit` `TestSec_Variants`, `TestSec_FindCredentialPatterns` |

The first-run line `console: initial credentials generated` and the plain stderr line are the one deliberate exception: they print the generated password once, from the hub whose insert won (`auth.LogInitial`). `AssertNoCredentials` flags that line by design, so it is never run over the startup log.

### Known weaknesses, deferred

- The login throttle is per process and in memory: with two hubs an attacker gets 5 guesses per hub. The 600,000-iteration PBKDF2 and the 20-character generated password bound the damage; a shared throttle would need a table.
- Behind an untrusted/undesignated reverse proxy every client shares the proxy's bucket (20 failures per 5 minutes lock all operators out). Configure `hub.console.trusted_proxies` for the proxy's CIDR so the throttle keys on the forwarded client address; do not trust proxy headers from arbitrary peers.
- The audit trail is structured logs (stdout/stderr / journald), not a tamper-evident database table; its retention and access control are deployment/OS responsibilities.
- Token last-used tracking is in memory per hub process and written at most once per minute per node, so `token list` can lag by up to a minute and two hubs may each write. Rotation/last-used metadata uses `hs_meta` keys rather than schema columns to avoid a migration.

### What a compromised spoke token can and cannot do

A compromised spoke token means the attacker has the 256-bit bearer token and
node id of one store node (for example from a bad `agent.token_file`
permission or a leaked install snippet), not the hub database. Capabilities
below are marked **hub-enforced** (the hub process/HTTP/TLS layer refuses or
limits it) or **DB-privilege-only** (PostgreSQL grants/ownership must prevent
it; the hub itself cannot enforce it for a role that has the privilege).

| Capability | Enforcement | Detail |
| --- | --- | --- |
| Authenticate as another node id | hub-enforced | The middleware hashes the bearer token and compares it with the authenticated `X-Node-Id` row's `token_hash`; using another id or rotation rules fails with the same `401` body. A blocked/disabled node gets `403 node_blocked` on every node endpoint, including `/v1/config`. |
| Read sync configuration | hub-enforced | `GET /v1/config` returns channels, tables and routes (no row data, no tokens). |
| Pull rows and load snapshots | hub-enforced | `GET /v1/pull` and `/v1/ack` operate only on batches with `peer =` the authenticated node id; load sessions are looked up by `(load_id, node_id)` and snapshot streams only expose tables/routes for the node's group and target filter. The attacker gets the data routed to that spoke, not other nodes' batches or cursors. |
| Push rows into synced tables | hub-enforced (origin, owner_key, limits) + DB-privilege-only (tables without owner_key) | The hub requires a valid channel, matching header node, a registered table and an enabled route from the node's group to `hub` (other rows are skipped as `no_route` and recorded in `push_skipped:<node_id>`). Every pushed row's `origin` must equal the authenticated node, and for tables with `owner_key` the key value must equal the node's `owner_id`; otherwise the whole batch is rejected as `bad_batch` and counted in `hubsync_rows_rejected_total{reason}` (`internal/apply/ownership.go`). LWW rows stamped beyond `hub.lww_max_future_skew` are rejected. Body size, stream deadlines, admission and `max_attempts` bound resource use. A stolen token can still overwrite rows of any `store->hub` table that has **no** `owner_key`, subject to the hub table's constraints; the hub's `hubsync` DB role can write every synced table. |
| Update its own node state/telemetry | hub-enforced (bounds) | `/v1/hello` updates only that node's `last_seen`, `schema_version`, agent version and bounded 4 KiB telemetry, and moves `needs_load` to `loading`; `POST /v1/load/begin` is refused for an active node (`node already active`), and `finish` only sets that node to `active` and writes its cursors. It cannot set `blocked`/`disabled`, register/remove nodes, rotate tokens, change config/routes/tables or call the console/admin APIs (those are on the separate admin listener with console auth/session/CSRF). |
| Read tokens, hashes or console secrets | hub-enforced (API) + DB-privilege-only (database) | No `/v1` response includes `token_hash`, another node's token or console credentials; install snippets/tokens are shown only once in the console/CLI. **PostgreSQL privileges** must keep application roles from `hs_*` and `hs_node.token_hash`; `hubsync admin security check` only detects misconfiguration — a role that can `SELECT` `hs_meta`/`hs_node` can read hashes, console credential hashes and the session key, and a role that can write `hs_*` can change config/tokens. |
| Protect transport / proxy headers | hub-enforced (when configured) | Hub TLS is mandatory unless `insecure_plaintext`. Optional agent mTLS (`hub.tls_client_ca_file` + agent client cert) requires a verified client cert bound to the node id; client certificates are checked in TLS and middleware. Console proxy headers are ignored unless the peer is in `hub.console.trusted_proxies`. |
| Protect the token at rest / audit trail | deployment/OS-only | `agent.token_file` mode `0400` is an OS permission checked by `doctor`/`security check`, not enforced by the hub. Structured audit events (`audit event` with `actor`, `action`, `target`) are emitted by the hub/CLI but stored only in logs; retention/tamper-resistance are deployment concerns and the token itself never appears in audit events or logs. |
| Deny service within its own scope | hub-enforced (bounded) | A compromised token can consume its own channel's admission/apply capacity and push data within `max_txn_rows`/body limits; hub admission (`429 channel_busy`), per-node/per-channel serialization, `max_attempts` and timeouts bound the impact, but this is an authenticated-availability risk, not prevented by tokens alone. |

## Logs

- Logs are structured `slog` records with `node_id`, `peer`, `batch_id`,
  `table` and `channel`; they never contain row contents, tokens or DSN
  passwords.
- Authentication failures log only the node id and a reason class, never the
  bearer token or hash.
- `hubsync admin node token rotate` and `token show` never log the new token or hash
  material; `--token-file` prints only the path.
- **Audit events:** every console/admin mutating action emits a structured
  `audit event` log record through `internal/logaudit.Log` with `audit=true`,
  `actor`, `action` and `target` (for example `spoke.create`, `spoke.pause`,
  `spoke.resume`, `spoke.reload`, `spoke.remove`, `node.token.rotate`,
  `config.apply`, `batch.retry`, `batch.skip`, `rewind.node`, `rewind.local`,
  `console.credentials.change`, `console.password.reset`, `node.register`,
  `node.reload`, `backfill`, `capture.install`, `capture.remove`, `init`,
  `migrate.up`/`migrate.down`). `logaudit.Log` drops attributes whose key names
  a credential and sanitizes values, so tokens, passwords and row contents are
  never included. Audit events are logs; they are not a tamper-evident table.
- `internal/logaudit.AssertNoRowData` drives integration tests that run real
  push, pull, load, apply-failure, admin plan/apply, janitor purge, console
  spoke/token actions and CLI/startup flows at DEBUG with canary row values, a
  canary token and a canary DSN password, failing if any canary appears in a log
  line; `AssertNoCredentials` rejects credential-shaped lines.

## Commands and exit codes

| Command | Purpose | Exit codes |
| --- | --- | --- |
| `hubsync admin node token rotate --node N [--grace D] [--token-file PATH]` | Issue a new token and keep the old one for `D` (default config `token_grace` or 24h) | 0 ok, 1 error (unknown node, hub node, node without token, bad flags) |
| `hubsync admin node token show --node N` | Show previous-token validity and expiry | 0 ok, 1 error |
| `hubsync admin node token list` | List store node tokens with created, rotated and last-used times (never secrets) | 0 ok, 1 error |
| `hubsync admin security check` | Check hs_* privileges, `hs_node.token_hash` access, plaintext hub/console config and agent token file mode | 0 clean, 3 issues found, 1 error |
| `hubsync admin ownership check` | Check application table ownership and write privileges | 3 issues found (see ownership docs) |
| `hubsync admin console reset-password` | Generate a new console password, invalidate sessions and print username + password once to stdout | 0 ok, 1 error |

## Known gaps for v1

- mTLS is optional and off by default (`hub.tls_client_ca_file` plus agent
  `tls_client_cert_file`/`tls_client_key_file`); without it a stolen bearer
  token is sufficient to authenticate as its node over TLS.
- Tokens have no expiry of their own; the only way to expire or revoke a token
  is `hubsync admin node token rotate` (with `--grace 0` to revoke the previous
  token immediately). There is no scheduled automatic rotation. Node pause
  (`disabled`) is a console action; there is no node delete CLI command in v1
  (the console can remove a spoke).
- Expired `token_prev:<node_id>` entries are removed lazily on the next
  rotation; there is no janitor sweep.
- The hub admin listener uses plaintext HTTP; it must be protected by network
  placement (loopback or private interface). The console on that listener
  refuses to start on a non-loopback address unless
  `hub.console.allow_plaintext_remote: true` is set, and `security check` /
  `doctor` keep flagging that exposure.
- Per-row ownership is enforced only for tables that declare `owner_key`, and
  `owner_key` must be a primary-key column. A `store->hub` table without it
  accepts any row from any authenticated store (origin is still checked).
