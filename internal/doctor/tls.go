package doctor

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net/url"
	"os"
	"runtime"
	"strings"
	"time"

	"hubsync/internal/config"
)

// tlsExpiryWarn is how long before NotAfter the expiry checks start to warn.
const tlsExpiryWarn = 14 * 24 * time.Hour

func plural(n int, unit string) string {
	if n == 1 {
		return fmt.Sprintf("1 %s", unit)
	}
	return fmt.Sprintf("%d %ss", n, unit)
}

// span renders a positive duration as whole days, else whole hours.
func span(d time.Duration) string {
	if d < 0 {
		d = -d
	}
	if days := int(d / (24 * time.Hour)); days >= 1 {
		return plural(days, "day")
	}
	if hours := int(d / time.Hour); hours >= 1 {
		return plural(hours, "hour")
	}
	return "less than an hour"
}

func inSpan(d time.Duration) string  { return "in " + span(d) }
func agoSpan(d time.Duration) string { return span(d) + " ago" }

func utc(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// CheckTLSKeyPair loads the hub certificate and private key exactly as
// hubsync hub does (tls.LoadX509KeyPair) and returns the leaf certificate for
// the checks that follow. The leaf is nil when the pair does not load.
func CheckTLSKeyPair(certFile, keyFile string) (Check, *x509.Certificate) {
	const name = "tls_keypair"
	certPEM, err := os.ReadFile(certFile) //nolint:gosec // path comes from operator config (hub.tls_cert_file)
	if err != nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("cannot read hub.tls_cert_file: %v", err),
			Fix:    "point hub.tls_cert_file at the PEM certificate file (leaf first) and make it readable by the hub user",
		}, nil
	}
	keyPEM, err := os.ReadFile(keyFile) //nolint:gosec // path comes from operator config (hub.tls_key_file)
	if err != nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("cannot read hub.tls_key_file: %v", err),
			Fix:    "point hub.tls_key_file at the PEM private key file and make it readable by the hub user",
		}, nil
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		fix := "both files must be PEM: certificate in hub.tls_cert_file, unencrypted private key in hub.tls_key_file"
		if strings.Contains(err.Error(), "does not match") {
			fix = "hub.tls_cert_file and hub.tls_key_file must come from the same key: reissue the certificate for this key or use the key it was issued for"
		}
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("hub certificate and key do not load: %v", err),
			Fix:    fix,
		}, nil
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("hub leaf certificate cannot be parsed: %v", err),
			Fix:    "regenerate hub.tls_cert_file as a PEM X.509 certificate (leaf first)",
		}, nil
	}
	return Check{
		Name:   name,
		Status: StatusOK,
		Detail: fmt.Sprintf("key pair loads and matches (subject %s, serial %s)", leaf.Subject.String(), leaf.SerialNumber.Text(16)),
	}, leaf
}

// CheckTLSExpiry reports the leaf certificate validity window against now:
// fail when expired or not yet valid, warn under 14 days, with the exact date.
func CheckTLSExpiry(leaf *x509.Certificate, now time.Time) Check {
	const name = "tls_expiry"
	const restart = "reload the hub (systemctl reload hubsync-hub, or kill -HUP <pid>)"
	switch {
	case now.Before(leaf.NotBefore):
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("leaf not valid before %s (%s)", utc(leaf.NotBefore), inSpan(leaf.NotBefore.Sub(now))),
			Fix:    "check this host's clock (NTP) or reissue the certificate with a notBefore in the past, then " + restart,
		}
	case now.After(leaf.NotAfter):
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("leaf expired %s (%s)", utc(leaf.NotAfter), agoSpan(now.Sub(leaf.NotAfter))),
			Fix:    "issue a new certificate (docs/runbooks/tls.md), replace hub.tls_cert_file and hub.tls_key_file, then " + restart,
		}
	}
	remaining := leaf.NotAfter.Sub(now)
	detail := fmt.Sprintf("leaf expires %s (%s)", utc(leaf.NotAfter), inSpan(remaining))
	if remaining < tlsExpiryWarn {
		return Check{
			Name:   name,
			Status: StatusWarn,
			Detail: detail,
			Fix:    "issue a new certificate before that date (docs/runbooks/tls.md), replace the files, then " + restart,
		}
	}
	return Check{Name: name, Status: StatusOK, Detail: detail}
}

func sanList(leaf *x509.Certificate) []string {
	var out []string
	for _, d := range leaf.DNSNames {
		out = append(out, "DNS:"+d)
	}
	for _, ip := range leaf.IPAddresses {
		out = append(out, "IP:"+ip.String())
	}
	return out
}

// CheckTLSSAN checks that the leaf's subject alternative names cover host
// (the hostname of agent.hub_url) or, when host is empty, lists them.
func CheckTLSSAN(leaf *x509.Certificate, host string) Check {
	const name = "tls_san"
	sans := sanList(leaf)
	if len(sans) == 0 {
		st := StatusWarn
		if host != "" {
			st = StatusFail
		}
		return Check{
			Name:   name,
			Status: st,
			Detail: "certificate has no subject alternative names (Go clients ignore the CN)",
			Fix:    "reissue the certificate with -addext subjectAltName=DNS:<hub host>,IP:<hub ip> (docs/runbooks/tls.md), then reload the hub (kill -HUP <pid>)",
		}
	}
	list := strings.Join(sans, ", ")
	if host == "" {
		return Check{Name: name, Status: StatusOK, Detail: "certificate SANs: " + list}
	}
	if err := leaf.VerifyHostname(host); err != nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("SAN does not cover %s; certificate has %s", host, list),
			Fix:    "reissue the certificate with " + host + " in subjectAltName (docs/runbooks/tls.md), then reload the hub (kill -HUP <pid>), or fix agent.hub_url",
		}
	}
	return Check{Name: name, Status: StatusOK, Detail: fmt.Sprintf("SAN covers %s (%s)", host, list)}
}

// CheckTLSChain reports what hub.tls_cert_file holds. The hub sends exactly the
// file's certificates and Go clients do not fetch missing intermediates, so a
// leaf issued by an intermediate CA must be followed by that intermediate in the
// file. The doctor cannot tell a root issuer (fine) from an intermediate one, so
// a lone non-self-signed leaf is reported as ok with a hint, never as a warning.
func CheckTLSChain(certFile string, leaf *x509.Certificate) Check {
	const name = "tls_chain"
	data, err := os.ReadFile(certFile) //nolint:gosec // path comes from operator config (hub.tls_cert_file)
	if err != nil {
		return Check{Name: name, Status: StatusFail, Detail: fmt.Sprintf("cannot read hub.tls_cert_file: %v", err),
			Fix: "point hub.tls_cert_file at the PEM certificate file"}
	}
	n := 0
	for rest := data; ; {
		var b *pem.Block
		b, rest = pem.Decode(rest)
		if b == nil {
			break
		}
		if b.Type == "CERTIFICATE" {
			n++
		}
	}
	selfIssued := bytes.Equal(leaf.RawIssuer, leaf.RawSubject)
	if n == 1 && !selfIssued {
		return Check{
			Name:   name,
			Status: StatusOK,
			Detail: fmt.Sprintf("hub.tls_cert_file holds only the leaf, issued by %s; fine when that issuer is a root the agents trust", leaf.Issuer.String()),
			Fix:    "if the issuer is an intermediate CA, append it after the leaf (cat leaf.pem intermediate.pem > tls.crt) and reload the hub (kill -HUP <pid>), otherwise agents fail with 'signed by unknown authority'",
		}
	}
	return Check{Name: name, Status: StatusOK, Detail: fmt.Sprintf("hub.tls_cert_file holds %s", plural(n, "certificate"))}
}

// CheckTLSKeyMode checks that the hub private key file is not readable by
// group or other: group access warns, world access fails.
func CheckTLSKeyMode(path string) Check {
	const name = "tls_key_mode"
	info, err := os.Stat(path)
	if err != nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("cannot stat %s: %v", path, err),
			Fix:    "check hub.tls_key_file",
		}
	}
	if runtime.GOOS == "windows" {
		return Check{Name: name, Status: StatusOK, Detail: "file modes are not checked on windows"}
	}
	perm := info.Mode().Perm()
	chmod := fmt.Sprintf("chmod 0600 %s", path)
	switch {
	case perm&0o400 == 0:
		return Check{Name: name, Status: StatusFail, Detail: fmt.Sprintf("%s is not readable by its owner (mode %04o)", path, perm), Fix: chmod}
	case perm&0o004 != 0:
		return Check{Name: name, Status: StatusFail, Detail: fmt.Sprintf("%s is world-readable (mode %04o)", path, perm), Fix: chmod}
	case perm&0o007 != 0:
		return Check{Name: name, Status: StatusFail, Detail: fmt.Sprintf("%s is world-accessible (mode %04o)", path, perm), Fix: chmod}
	case perm&0o040 != 0:
		return Check{Name: name, Status: StatusWarn, Detail: fmt.Sprintf("%s is group-readable (mode %04o)", path, perm), Fix: chmod}
	case perm&0o030 != 0:
		return Check{Name: name, Status: StatusWarn, Detail: fmt.Sprintf("%s is group-accessible (mode %04o)", path, perm), Fix: chmod}
	}
	return Check{Name: name, Status: StatusOK, Detail: fmt.Sprintf("%s mode %04o", path, perm)}
}

// CheckTLSCAFile checks agent.tls_ca_file the way the agent consumes it: the
// file must contain at least one PEM CERTIFICATE block that parses.
func CheckTLSCAFile(path string, now time.Time) Check {
	const name = "tls_ca_file"
	const restart = "then reload the agent (systemctl reload hubsync-agent, or kill -HUP <pid>)"
	if path == "" {
		return Check{Name: name, Status: StatusOK, Detail: "agent.tls_ca_file is not set; the hub certificate is verified against the system roots only"}
	}
	data, err := os.ReadFile(path) //nolint:gosec // path comes from operator config (agent.tls_ca_file)
	if err != nil {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("cannot read agent.tls_ca_file: %v", err),
			Fix:    "check the agent.tls_ca_file path and permissions, " + restart,
		}
	}
	var certs []*x509.Certificate
	bad := 0
	for rest := data; ; {
		var b *pem.Block
		b, rest = pem.Decode(rest)
		if b == nil {
			break
		}
		if b.Type != "CERTIFICATE" || len(b.Headers) != 0 { // same filter as x509.CertPool.AppendCertsFromPEM
			continue
		}
		c, perr := x509.ParseCertificate(b.Bytes)
		if perr != nil {
			bad++
			continue
		}
		certs = append(certs, c)
	}
	if len(certs) == 0 {
		detail := fmt.Sprintf("no PEM certificate found in %s", path)
		if bad > 0 {
			detail += fmt.Sprintf(" (%d unparsable)", bad)
		}
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: detail,
			Fix:    "put the CA certificate (not a key) in agent.tls_ca_file as PEM (-----BEGIN CERTIFICATE-----), " + restart,
		}
	}
	var (
		valid, expired, future int
		latest                 time.Time
		problems               []string
	)
	for _, c := range certs {
		switch {
		case now.After(c.NotAfter):
			expired++
			problems = append(problems, fmt.Sprintf("%s expired %s", c.Subject.String(), utc(c.NotAfter)))
		case now.Before(c.NotBefore):
			future++
			problems = append(problems, fmt.Sprintf("%s not valid before %s", c.Subject.String(), utc(c.NotBefore)))
		default:
			valid++
			if c.NotAfter.After(latest) {
				latest = c.NotAfter
			}
		}
	}
	if valid == 0 {
		return Check{
			Name:   name,
			Status: StatusFail,
			Detail: fmt.Sprintf("no usable certificate in %s: %s", path, strings.Join(problems, "; ")),
			Fix:    "replace it with the current CA certificate, " + restart,
		}
	}
	total := plural(len(certs), "certificate")
	if expired+future > 0 {
		return Check{
			Name:   name,
			Status: StatusWarn,
			Detail: fmt.Sprintf("%s in %s, %d expired, %d not yet valid (%s)", total, path, expired, future, strings.Join(problems, "; ")),
			Fix:    "remove the stale certificates from the bundle, " + restart,
		}
	}
	if remaining := latest.Sub(now); remaining < tlsExpiryWarn {
		return Check{
			Name:   name,
			Status: StatusWarn,
			Detail: fmt.Sprintf("%s in %s; the last valid one expires %s (%s)", total, path, utc(latest), inSpan(remaining)),
			Fix:    "distribute the renewed CA certificate to agent.tls_ca_file before that date, " + restart,
		}
	}
	return Check{Name: name, Status: StatusOK, Detail: fmt.Sprintf("%s in %s, latest expiry %s", total, path, utc(latest))}
}

// CheckHubURLScheme checks that agent.hub_url is an https URL.
func CheckHubURLScheme(hubURL string) Check {
	const name = "hub_url_scheme"
	const fix = "set agent.hub_url to https://<hub host>:<port>; the hub serves TLS only"
	if hubURL == "" {
		return Check{Name: name, Status: StatusFail, Detail: "agent.hub_url is not set", Fix: fix}
	}
	u, err := url.Parse(hubURL)
	if err != nil {
		return Check{Name: name, Status: StatusFail, Detail: fmt.Sprintf("agent.hub_url cannot be parsed, expected https://host:port: %v", err), Fix: fix}
	}
	switch u.Scheme {
	case "https":
		return Check{Name: name, Status: StatusOK, Detail: "agent.hub_url uses https (" + u.Host + ")"}
	case "http":
		return Check{Name: name, Status: StatusFail, Detail: "agent.hub_url uses plaintext http:// (" + u.Host + ")", Fix: fix}
	default:
		return Check{Name: name, Status: StatusFail, Detail: fmt.Sprintf("agent.hub_url scheme %q is not https", u.Scheme), Fix: fix}
	}
}

// hubTLSChecks are the TLS checks for role hub.
func hubTLSChecks(cfg *config.Config, now time.Time) []Check {
	h := cfg.Hub
	if h.TLSCertFile == "" && h.TLSKeyFile == "" {
		return []Check{{
			Name:   "tls_keypair",
			Status: StatusOK,
			Detail: "hub.tls_cert_file and hub.tls_key_file are not set; the hub serves plaintext (insecure_plaintext)",
			Fix:    "for anything but loopback tests set hub.tls_cert_file and hub.tls_key_file (docs/runbooks/tls.md)",
		}}
	}
	pair, leaf := CheckTLSKeyPair(h.TLSCertFile, h.TLSKeyFile)
	out := []Check{pair}
	if leaf != nil {
		host := ""
		if u, err := url.Parse(cfg.Agent.HubURL); err == nil {
			host = u.Hostname()
		}
		out = append(out, CheckTLSExpiry(leaf, now), CheckTLSSAN(leaf, host), CheckTLSChain(h.TLSCertFile, leaf))
	}
	if _, err := os.Stat(h.TLSKeyFile); err == nil {
		out = append(out, CheckTLSKeyMode(h.TLSKeyFile))
	}
	return out
}

// agentTLSChecks are the TLS checks for role agent. The token file mode is
// covered by token_file.
func agentTLSChecks(cfg *config.Config, now time.Time) []Check {
	scheme := CheckHubURLScheme(cfg.Agent.HubURL)
	if scheme.Status == StatusFail && cfg.Agent.InsecurePlaintext && strings.HasPrefix(cfg.Agent.HubURL, "http://") {
		// Explicit opt-in that config validation requires for http://: informational,
		// like the hub's insecure_plaintext.
		scheme.Status = StatusOK
		scheme.Detail += "; allowed by agent.insecure_plaintext (tests and loopback only)"
	}
	return []Check{CheckTLSCAFile(cfg.Agent.TLSCAFile, now), scheme}
}
