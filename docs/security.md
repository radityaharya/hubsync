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
  private CA bundle to the system roots. The agent refuses a redirect from
  `https://` to `http://`, so the bearer token is never resent in clear.
- TLS 1.0 and 1.1 are refused; of the TLS 1.2 suites only ECDHE ones are
  accepted (no RC4, 3DES or static-RSA key exchange). Verified by
  `test/tlscheck`.
- Certificate and key files (hub) and the CA file (agent) are read at start and
  again on `SIGHUP`, with no restart (D-037 item 5). The hub serves the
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
  `agent.hub_url` scheme. Keep the hub key file mode `0600`.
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
- **First run:** with no `console_admin`, the hub creates user `admin` with a random 20-character password (no look-alike characters) and logs the message `console: initial credentials generated` at WARN once, from only the hub whose insert won, plus one plain-text line on stderr so it survives JSON logging. The password is printed once and must be changed at first login (`Me.must_change: true`); until then every console API endpoint except `GET /me`, `POST /credentials` and `POST /logout` answers `403 forbidden` "change the initial password" (the gate matches the escaped path, so percent-encoded spellings never pass for an allowed route). Restarts and the other hub never log the credentials again.
- **Changing it:** `POST /console/api/credentials` verifies the current password, enforces 12+ characters and not equal to the username, stores a new hash, bumps `console_session_epoch` so every other session dies, and sets a fresh cookie. The new password is never logged. `hubsync admin console reset-password` generates a new password, stores its hash, bumps the session epoch and prints the username and new password once to stdout; it writes nothing to logs.
- **Sessions:** cookie `hubsync_console` is `HttpOnly`, `SameSite=Strict`, `Path=/console`, 12-hour lifetime, and `Secure` when the request came over TLS or carried `X-Forwarded-Proto: https`. Session values are HMAC-SHA256 signed and carry the epoch. State-changing methods, including `POST /login`, require the `X-Hubsync-Console: 1` header as a CSRF guard. The session value is canonical base64url (strict decoding plus a re-encode check), so exactly one cookie string is valid per session. Session validity (epoch, user, expiry) is read from the database on every request; there is no in-process cache, so a reset from `hubsync admin console reset-password` or from the other hub kills a stolen cookie at once.
- **Login throttle:** 5 failures in 5 minutes per client IP and username (and 20 per IP) in memory, then `429 busy` with `Retry-After`; wrong username and wrong password return the same `401 unauthorized` body, and comparison is constant-time. An attempt is reserved atomically before the password check (and refunded when the password is right), so parallel guesses cannot outrun the limit. The client address is `RemoteAddr` only (`X-Forwarded-For` is ignored); IPv6 is bucketed per /64 and IPv4-mapped addresses equal their IPv4 form; usernames are lower-cased and trimmed, and names that cannot be a stored username share one bucket, so the map is bounded in both size and key length.
- **Response headers:** every console response carries `Content-Security-Policy: default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'`, `X-Content-Type-Options: nosniff` and `Referrer-Policy: no-referrer`; API responses are `Cache-Control: no-store`. Logs record method, path, status, duration, user and request id, never request bodies or passwords.
- **Not collected:** agent disk and memory, capture cost, uptime, compression ratio per spoke, RTT, per-stage latency and standby lag are `null` in the DTO and shown as "not collected" because agents do not report them in `/hello` yet. In-memory history restarts with the hub.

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
| Paused (disabled) node keeps using its token | `403 node_blocked` on hello, push, pull, load. **`GET /v1/config` still answers 200: deferred, see below** | `TestSec_DisabledNodeCannotUseEndpoints` (skips with the reason) |
| Login throttle bypass: rotating `X-Forwarded-For` and other proxy headers, source port, username case, whitespace, Unicode look-alikes, unique junk names, IPv6 /64 rotation, IPv4-mapped spelling | Key is `RemoteAddr` normalised, username normalised, IPv6 per /64 | `TestSec_LoginThrottleBypassAttempts`, `internal/console/auth` `TestSec_Throttle*` |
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

- `GET /v1/config` does not check the node status, so a paused node still downloads the sync config (channels, tables and routes; no row data). The fix belongs in `internal/hub/config.go` (call `checkPushNode` as the pull handler does). Pinned by a skipped test.
- The login throttle is per process and in memory: with two hubs an attacker gets 5 guesses per hub. The 600,000-iteration PBKDF2 and the 20-character generated password bound the damage; a shared throttle would need a table.
- `clientIP` ignores `X-Forwarded-For` on purpose; behind a reverse proxy every client shares the proxy's bucket (20 failures per 5 minutes lock all operators out). Operators should not put a shared proxy in front of the console without a trusted-proxy setting, which does not exist yet.

## Logs

- Logs are structured `slog` records with `node_id`, `peer`, `batch_id`,
  `table` and `channel`; they never contain row contents, tokens or DSN
  passwords.
- Authentication failures log only the node id and a reason class, never the
  bearer token or hash.
- `hubsync admin node token rotate` and `token show` never log the new token or hash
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
