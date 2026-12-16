# TLS: certificates, rotation and failure messages

## Purpose

Issue, install and rotate the hub's TLS certificate, point agents at the CA that signed it, and recognise each TLS failure by the exact message it produces. Everything here was observed with real processes and in-process servers by `test/tlscheck` (run it with `make itest-shared PKG=./test/tlscheck/...`); the certificates in that test are generated at test time, none are stored in the repository.

## Preconditions

- You can edit the hub's and the agents' configuration and restart both processes. **Neither process reloads certificates while running** (see "Rotate").
- `openssl` 3.x on the machine that issues the certificate. The commands below were run with OpenSSL 3.6.2.
- You know the exact host or IP every agent puts in `agent.hub_url`. That name must be in the certificate's subject alternative names (SAN).

## Status

Status: `hubsync hub` — implemented (`hub.tls_cert_file`, `hub.tls_key_file`; TLS 1.2 or newer); `hubsync agent` — implemented (`agent.tls_ca_file`, `agent.hub_url` must be `https://`); `hubsync doctor` — implemented (checks `tls_keypair`, `tls_expiry`, `tls_san`, `tls_chain`, `tls_key_mode` for hubs and `tls_ca_file`, `hub_url_scheme` for agents, see [doctor](doctor.md)). There is no SIGHUP reload and no certificate hot-swap.

## What the software does

| Subject | Behaviour (verified by `test/tlscheck`) |
| --- | --- |
| Hub protocol versions | TLS 1.2 and TLS 1.3 accepted. TLS 1.0 and 1.1 are refused (`protocol version not supported`), also when a programmatic config asks for less. |
| Hub cipher suites | Go's default list. Of the 22 suites Go knows for TLS 1.2, only ECDHE suites with AES-GCM, ChaCha20-Poly1305 or AES-CBC-SHA1 are accepted. RC4, 3DES, static-RSA key exchange (`TLS_RSA_WITH_*`) and the CBC-SHA256 suites are refused (`handshake failure`). TLS 1.3 suites are not configurable. |
| Agent to hub | `agent.NewHTTPClient`: TLS 1.2 minimum, system roots plus the PEM file in `agent.tls_ca_file`, HTTP/2 allowed (negotiated TLS 1.3 and HTTP/2 against a Go hub). |
| Plaintext | The agent never connects without TLS: `agent.hub_url` must be `https://` (config validation refuses `http://` unless `agent.insecure_plaintext: true`, which is for tests). Every failed handshake is retried as TLS; the test records the first byte of every connection the hub side accepts and none is plaintext. An `https://` to `http://` redirect from the hub or a proxy is refused by the agent (the bearer token is never resent in clear). |
| Certificate files | Read **once, at process start**. The hub reads `hub.tls_cert_file` and `hub.tls_key_file`; the agent reads `agent.tls_ca_file`. |
| Intermediates | The hub sends exactly the certificates in `hub.tls_cert_file`. Clients do not fetch missing intermediates (see the error table). |

## Generate certificates

Private CA and a hub certificate for `hub.example.com` (replace the names and addresses with the ones agents use in `agent.hub_url`). These exact commands were run; the outputs shown are from that run.

```sh
umask 077
# 1. CA (keep ca.key offline; ca.pem goes to every agent as agent.tls_ca_file)
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 3650 \
  -subj "/CN=Hubsync CA" -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" -keyout ca.key -out ca.pem

# 2. hub key and request
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -subj "/CN=hub.example.com" -keyout tls.key -out hub.csr

# 3. sign it; the SAN list is what agents check, the CN is ignored
printf 'subjectAltName=DNS:hub.example.com,DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\nbasicConstraints=CA:FALSE\n' > san.ext
openssl x509 -req -in hub.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 397 \
  -extfile san.ext -out tls.crt

# 4. check
openssl verify -CAfile ca.pem tls.crt
openssl x509 -in tls.crt -noout -subject -issuer -dates -ext subjectAltName
```

```
tls.crt: OK
subject=CN=hub.example.com
issuer=CN=Hubsync CA
notBefore=Dec 16 19:21:27 2026 GMT
notAfter=Jan 17 19:21:27 2028 GMT
X509v3 Subject Alternative Name:
    DNS:hub.example.com, DNS:localhost, IP Address:127.0.0.1
```

Self-signed certificate (one file serves as certificate and as the agents' `tls_ca_file`):

```sh
umask 077
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 397 \
  -subj "/CN=hub.example.com" -addext "subjectAltName=DNS:hub.example.com,IP:127.0.0.1" \
  -keyout tls.key -out tls.crt
cp tls.crt ca.pem        # what agents get as agent.tls_ca_file
```

If your CA issues through an **intermediate** CA, the hub's certificate file must hold the leaf first and then the intermediate (never the root):

```sh
cat leaf.pem intermediate.pem > tls.crt
openssl verify -CAfile ca.pem -untrusted intermediate.pem leaf.pem     # leaf.pem: OK
openssl verify -CAfile ca.pem leaf.pem                                 # error 20 ... unable to get local issuer certificate
```

The last line is what an agent sees when the hub serves only the leaf.

## Install

Hub (`/etc/hubsync/config.yaml`):

```yaml
hub:
  tls_cert_file: /etc/hubsync/tls.crt
  tls_key_file: /etc/hubsync/tls.key
```

```sh
install -m 0644 -o root -g root tls.crt /etc/hubsync/tls.crt
install -m 0600 -o hubsync -g hubsync tls.key /etc/hubsync/tls.key   # the user the hub runs as
hubsync doctor --config /etc/hubsync/config.yaml                        # TLS lines must be [OK]
hubsync hub --config /etc/hubsync/config.yaml
```

Each agent host (`agent.hub_url` must be `https://` and use a name or IP in the certificate's SAN):

```yaml
agent:
  hub_url: https://hub.example.com:8443
  tls_ca_file: /etc/hubsync/ca.pem      # not needed when the certificate chains to a system root
```

```sh
install -m 0644 ca.pem /etc/hubsync/ca.pem
hubsync doctor --config /etc/hubsync/config.yaml
hubsync agent --config /etc/hubsync/config.yaml
```

## What `hubsync doctor` reports

Run it before every start and after every change; each check is one line plus a `fix:` line. Exit `0` ok, `1` warnings only, `2` any failure (see [doctor](doctor.md)).

| Role | Check | Result |
| --- | --- | --- |
| hub | `tls_keypair` | `fail` if either file is unreadable, not PEM, or the key does not belong to the certificate (the same load `hubsync hub` does at start). `ok` with an `insecure_plaintext` note when no TLS files are configured. |
| hub | `tls_expiry` | `fail` if the leaf is expired or not yet valid, `warn` under 14 days left, always with the exact UTC date. |
| hub | `tls_san` | Lists the SANs; `fail` if `agent.hub_url` is configured on this host and its hostname is not covered, `warn` when the certificate has no SAN at all and no hostname is known. |
| hub | `tls_chain` | Informational: how many certificates the file holds. A lone leaf issued by another CA gets a hint to append the intermediate. |
| hub | `tls_key_mode` | `warn` if group-readable, `fail` if world-readable or world-accessible. Fix: `chmod 0600 <file>`. |
| agent | `tls_ca_file` | `fail` if the file is unreadable or holds no PEM certificate (a key or text is not one) or only expired ones; `warn` if some are expired or the last valid one expires within 14 days; `ok` when unset (system roots only). |
| agent | `hub_url_scheme` | `fail` unless `agent.hub_url` is `https://`; an `http://` URL with the explicit `agent.insecure_plaintext: true` opt-in (tests, loopback) is `ok` with a note. |
| agent | `token_file` | Existing check: mode `0400`/`0600`, group/other bits warn, world-readable fails. |
| agent | `hub_reachability`, `token_auth` | Existing checks; a TLS failure shows the agent's own message from the table below. |

## Rotate

**Renewing the hub certificate (same CA):**

1. Issue the new certificate and key with the commands above. Keep the SAN list identical or larger.
2. `hubsync doctor` against a copy of the config pointing at the new files, or `openssl verify -CAfile ca.pem new.crt` and `openssl x509 -in new.crt -noout -ext subjectAltName`.
3. Replace `hub.tls_cert_file` and `hub.tls_key_file` on disk (write both, key mode `0600`).
4. **Restart the hub.** Replacing the files changes nothing for the running process: it keeps serving the old certificate (test: serial number unchanged after the files were replaced). **`SIGHUP` is not a reload**: the hub installs no handler, so `SIGHUP` terminates it (exit by signal, listeners closed). Send `SIGTERM` (the hub drains for up to 10 s and force-closes the rest) and start it again.
5. Agents need nothing: they reconnect on their own after the restart (their retry wait is 1 s growing to 5 min, so the first hello after a restart can take up to that long) and trust the new certificate because the CA is the same. In the test an agent that was never restarted was reconnected after the hub restart and logged no x509 error.
6. With two or more hubs behind a load balancer, restart them one at a time.

**Changing the CA (or moving from self-signed to a CA):**

1. Distribute a `ca.pem` that contains the **old and the new** CA certificates (concatenated PEM) to every agent and restart each agent. `agent.tls_ca_file` is read once at start: replacing the file under a running agent does not help (test: the agent kept failing with `signed by unknown authority` for 2 s after the file was replaced, and recovered only after a restart).
2. Then install the new hub certificate and restart the hub.
3. After every agent has reconnected, remove the old CA from `ca.pem` at the next agent restart.

Agents never lose data while the certificate is wrong: they stay running, keep capturing changes into `hs_outbox`, and push the whole backlog after the next successful hello (test: rows written while the hub's certificate was untrusted reached the hub, byte for byte, once a good certificate was installed, with the same agent instance running throughout).

## Failure messages

The agent's error is the one to read; it is in the agent log as `hello failed ... error="agent: hello: Post \"https://<hub>/v1/hello\": tls: failed to verify certificate: x509: ..."`. `hubsync doctor` shows the same text on the `hub_reachability` and `token_auth` lines. The hub only sees `http: TLS handshake error from <ip:port>: remote error: tls: bad certificate` (written to the hub's standard error, in Go's log format, not as a JSON log line): the client rejected the certificate and told the hub nothing more. Look at the agent for the cause.

| Cause | Agent message (after `tls: failed to verify certificate: `) | Meaning and fix |
| --- | --- | --- |
| Self-signed or private-CA certificate, `agent.tls_ca_file` unset or wrong | `x509: certificate signed by unknown authority` | The agent does not trust the issuer. Set `agent.tls_ca_file` to the CA (or, for self-signed, the certificate itself) and restart the agent. |
| Hub serves only the leaf of an intermediate-signed certificate | `x509: certificate signed by unknown authority` | Same words, different cause: the chain cannot be built because the hub did not send the intermediate. Fix on the hub: `cat leaf.pem intermediate.pem > tls.crt`, restart the hub. (Workaround on each agent: put the intermediate in `tls_ca_file`; it works but is brittle.) `hubsync doctor` shows the hint on `tls_chain`. |
| Certificate expired | `x509: certificate has expired or is not yet valid: current time 2026-12-17T02:10:19+07:00 is after 2026-12-16T18:10:19Z` | The date after `is after` is the hub certificate's `notAfter`. Issue and install a new certificate, restart the hub. `hubsync doctor` warns 14 days ahead. |
| Certificate not valid yet | `x509: certificate has expired or is not yet valid: current time ... is before 2026-12-16T21:10:19Z` | Either the certificate's `notBefore` is in the future or the **agent's clock is wrong**: check NTP on the agent host first (`clock_skew` in doctor), then the certificate. |
| `agent.hub_url` uses a DNS name that is not in the SAN | `x509: certificate is valid for other.example, not localhost` | The names after `valid for` are the SANs the certificate has. Use one of them in `agent.hub_url` or reissue with the right SAN, restart the hub. |
| `agent.hub_url` uses an IP that is not in the SAN | `x509: certificate is valid for 10.1.2.3, not 127.0.0.1` | Same, for IPs. Add `IP:<address>` to the SAN. |
| `agent.hub_url` uses an IP and the certificate has only DNS names | `x509: cannot validate certificate for 127.0.0.1 because it doesn't contain any IP SANs` | Add `IP:127.0.0.1` (the address in `agent.hub_url`) to the SAN, or use the DNS name in `agent.hub_url`. |
| Certificate has a CN but no SAN | `x509: certificate relies on legacy Common Name field, use SANs instead` | Go ignores the CN. Reissue with `subjectAltName` (`-addext` / `-extfile` above). |
| `https://` URL, the hub is plaintext (`insecure_plaintext`) | `agent: hello: Post "https://127.0.0.1:38483/v1/hello": http: server gave HTTP response to HTTPS client` | The hub is not serving TLS on that port. Point `agent.hub_url` at the TLS listener (`hub.listen`), not the admin listener (`hub.admin_listen` is always plaintext). |
| `agent.tls_ca_file` missing | `agent: read CA file: open /etc/hubsync/ca.pem: no such file or directory` | At agent start (and as `build HTTP client` in doctor). Fix the path. |
| `agent.tls_ca_file` is not a certificate | `agent: parse CA file /etc/hubsync/ca.pem: no certificates found` | The file has no `-----BEGIN CERTIFICATE-----` block (a key, a DER file or text). |
| TLS 1.0 / 1.1 client | client side: `remote error: tls: protocol version not supported`; hub log: `tls: client offered only unsupported versions: [301]` (`[302]` for 1.1) | Upgrade the client. The agent itself always offers 1.2 or 1.3. |
| Weak cipher suite only | client side: `remote error: tls: handshake failure`; hub log: `tls: no cipher suite supported by both client and server; client offered: [5]` | The client offered only RC4, 3DES, static-RSA or CBC-SHA256 suites. Upgrade the client or the load balancer's TLS settings. |
| Plain `http://` request to the hub's TLS port (curl, a probe, a misconfigured proxy) | `400 Bad Request`, body `Client sent an HTTP request to an HTTPS server.`; hub log: `http: TLS handshake error from ...: client sent an HTTP request to an HTTPS server` | Use `https://`. Nothing is served over plaintext. |
| Agent started with `insecure_plaintext` and an `http://` `hub_url` against the TLS port | `unavailable` (no mention of TLS) | A known weak message (not reachable in production: config validation refuses `http://` hub URLs without `agent.insecure_plaintext`). Reported, test skipped: `TestTTLS3c_PlainAgentToTLSHubSaysUnavailable`. |

Messages produced by `hubsync hub` when it cannot start (it exits non-zero and prints the message after `Error:`):

| Cause | Hub message |
| --- | --- |
| Key does not belong to the certificate | `hub: load TLS key pair: tls: private key does not match public key` |
| Certificate file is not PEM | `hub: load TLS key pair: tls: failed to find any PEM data in certificate input` |
| Key file is not PEM | `hub: load TLS key pair: tls: failed to find any PEM data in key input` |
| Key file is an encrypted key (passphrase-protected keys are not supported) | `hub: load TLS key pair: tls: failed to parse private key` |
| A file does not exist | the config error names the key: `hub.tls_cert_file` or `hub.tls_key_file` and the path |
| Only one of the two files is set | `tls_cert_file and tls_key_file must be set together` |
| Neither is set and `insecure_plaintext` is false | `tls_cert_file and tls_key_file or insecure_plaintext: true required` |

## Verification

- `hubsync doctor --config <file>` on the hub and on an agent host: every TLS line `[OK  ]`, exit `0`.
- From an agent host: `curl --cacert /etc/hubsync/ca.pem -fsS https://hub.example.com:8443/healthz` prints `ok`.
- Which certificate is the hub actually serving (and until when): `openssl s_client -connect hub.example.com:8443 -servername hub.example.com </dev/null 2>/dev/null | openssl x509 -noout -serial -enddate`. After a rotation this is the check that the restart happened.
- Agent log has no `x509` lines and `hs_node.last_seen` for the node advances on the hub.

## Notes

- `test/tlscheck` is the evidence for every statement above. It needs the shared test Postgres (`make itest-shared`) and builds the `hubsync` binary to run real hub, agent and doctor processes.
- Mutual TLS (client certificates) is not implemented; agents authenticate with the bearer token (see [security](../security.md)).
- The hub admin listener (`hub.admin_listen`) and a console listener without `hub.tls_*` are plaintext by design; keep them on loopback or a private network.
