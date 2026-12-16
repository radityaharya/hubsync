//go:build integration

package tlscheck

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"hubsync/internal/agent"
)

// TestTTLS1_TrustMatrix runs the real agent hello (agent.NewHTTPClient with
// agent.tls_ca_file, agent.Hello) against the real hub handler served over TLS
// with certificates generated here. Every failure must name its cause in the
// agent's own error; the bare "tls: bad certificate" is only what the hub sees.
func TestTTLS1_TrustMatrix(t *testing.T) {
	pool, _ := hubDB(t)
	tok := registerNode(t, pool, "store1")
	dir := t.TempDir()

	root := newRoot(t, "tlscheck root")
	rootFile := writeFile(t, dir, "root.pem", root.certPEM(), 0o644)
	other := newRoot(t, "unrelated root")
	inter := root.newIntermediate(t, "tlscheck intermediate")
	interFile := writeFile(t, dir, "inter.pem", inter.certPEM(), 0o644)
	selfSignedLeaf := selfSigned(t, leafSpec{})
	selfFile := writeFile(t, dir, "self.pem", selfSignedLeaf.certPEM(false), 0o644)
	interLeaf := inter.issue(t, leafSpec{})

	isUnknown := func(err error) bool { var e x509.UnknownAuthorityError; return errors.As(err, &e) }
	isHost := func(err error) bool { var e x509.HostnameError; return errors.As(err, &e) }
	isTimeInvalid := func(err error) bool {
		var e x509.CertificateInvalidError
		return errors.As(err, &e) && e.Reason == x509.Expired
	}

	tests := []struct {
		name      string
		b         *bundle
		withChain bool
		ca        string
		host      string
		wantOK    bool
		isCause   func(error) bool
		wantText  []string
	}{
		{name: "valid chain, private CA", b: root.issue(t, leafSpec{}), withChain: true, ca: rootFile, host: "127.0.0.1", wantOK: true},
		{name: "valid chain, by DNS name", b: root.issue(t, leafSpec{}), withChain: true, ca: rootFile, host: "localhost", wantOK: true},
		{name: "self-signed hub cert with tls_ca_file", b: selfSignedLeaf, withChain: true, ca: selfFile, host: "127.0.0.1", wantOK: true},
		{
			name: "self-signed hub cert without tls_ca_file", b: selfSignedLeaf, withChain: true, ca: "", host: "127.0.0.1",
			isCause: isUnknown, wantText: []string{"tls: failed to verify certificate", "x509: certificate signed by unknown authority"},
		},
		{
			name: "CA file does not contain the issuing CA", b: other.issue(t, leafSpec{}), withChain: true, ca: rootFile, host: "127.0.0.1",
			isCause: isUnknown, wantText: []string{"x509: certificate signed by unknown authority"},
		},
		{
			name: "expired hub cert", b: root.issue(t, leafSpec{notBefore: ago(48), notAfter: ago(1)}), withChain: true, ca: rootFile, host: "127.0.0.1",
			isCause: isTimeInvalid, wantText: []string{"x509: certificate has expired or is not yet valid", "is after"},
		},
		{
			name: "not-yet-valid hub cert", b: root.issue(t, leafSpec{notBefore: ahead(2), notAfter: ahead(30)}), withChain: true, ca: rootFile, host: "127.0.0.1",
			isCause: isTimeInvalid, wantText: []string{"x509: certificate has expired or is not yet valid", "is before"},
		},
		{
			name: "SAN has other DNS name than the host in hub_url", b: root.issue(t, leafSpec{dns: []string{"other.example"}}), withChain: true, ca: rootFile, host: "localhost",
			isCause: isHost, wantText: []string{"x509: certificate is valid for other.example, not localhost"},
		},
		{
			name: "SAN has other IP than the host in hub_url", b: root.issue(t, leafSpec{dns: []string{}, ips: []net.IP{net.ParseIP("10.1.2.3")}}), withChain: true, ca: rootFile, host: "127.0.0.1",
			isCause: isHost, wantText: []string{"x509: certificate is valid for 10.1.2.3, not 127.0.0.1"},
		},
		{
			name: "SAN has DNS names only but hub_url uses an IP", b: root.issue(t, leafSpec{dns: []string{"hub.example"}, ips: []net.IP{}}), withChain: true, ca: rootFile, host: "127.0.0.1",
			isCause: isHost, wantText: []string{"x509: cannot validate certificate for 127.0.0.1 because it doesn't contain any IP SANs"},
		},
		{
			name: "no SAN, only a matching CN", b: root.issue(t, leafSpec{cn: "localhost", noSAN: true}), withChain: true, ca: rootFile, host: "localhost",
			isCause: isHost, wantText: []string{"x509: certificate relies on legacy Common Name field, use SANs instead"},
		},
		{
			// The hub's tls_cert_file holds only the leaf. Go clients do not fetch
			// intermediates, so the chain cannot be built: the agent says "unknown
			// authority", exactly as for an unrelated CA.
			name: "intermediate-signed, hub serves only the leaf, CA file has the root", b: interLeaf, withChain: false, ca: rootFile, host: "127.0.0.1",
			isCause: isUnknown, wantText: []string{"x509: certificate signed by unknown authority"},
		},
		{name: "intermediate-signed, hub serves leaf and intermediate, CA file has the root", b: interLeaf, withChain: true, ca: rootFile, host: "127.0.0.1", wantOK: true},
		{
			// Workaround, not the fix: trusting the intermediate directly also works.
			name: "intermediate-signed, hub serves only the leaf, CA file has the intermediate", b: interLeaf, withChain: false, ca: interFile, host: "127.0.0.1", wantOK: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := startHubServer(t, pool, listen(t), serverConfig(tc.b, tc.withChain))
			_, port, err := net.SplitHostPort(h.Addr)
			if err != nil {
				t.Fatal(err)
			}
			before := lastSeen(t, pool, "store1")
			err = helloOnce(t, "https://"+tc.host+":"+port, tc.ca, tok)
			if tc.wantOK {
				if err != nil {
					t.Fatalf("hello: %v", err)
				}
				if !lastSeen(t, pool, "store1").After(before) {
					t.Error("hub did not record the hello (last_seen unchanged)")
				}
				return
			}
			if err == nil {
				t.Fatal("hello succeeded, want a TLS verification failure")
			}
			if !tc.isCause(err) {
				t.Errorf("error chain does not carry the expected x509 cause type: %v", err)
			}
			mustContain(t, "agent error", err.Error(), tc.wantText...)
			if strings.HasSuffix(err.Error(), "tls: bad certificate") {
				t.Errorf("agent error is the bare %q: %v", "tls: bad certificate", err)
			}
			if !lastSeen(t, pool, "store1").Equal(before) {
				t.Error("hub recorded a hello although the TLS handshake had to fail")
			}
		})
	}
}

// TestTTLS1b_AgentSpeaksHTTP2OverTLS13 checks what a good connection negotiates.
func TestTTLS1b_AgentSpeaksHTTP2OverTLS13(t *testing.T) {
	pool, _ := hubDB(t)
	root := newRoot(t, "root")
	dir := t.TempDir()
	rootFile := writeFile(t, dir, "root.pem", root.certPEM(), 0o644)
	h := startHubServer(t, pool, listen(t), serverConfig(root.issue(t, leafSpec{}), true))
	client, err := agent.NewHTTPClient(rootFile)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	resp, err := client.Get(h.URL + "/healthz") //nolint:noctx // test against a loopback hub
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Errorf("/healthz status = %d, want 200", resp.StatusCode)
	}
	if resp.ProtoMajor != 2 {
		t.Errorf("protocol = %s, want HTTP/2", resp.Proto)
	}
	if resp.TLS == nil || resp.TLS.Version != tls.VersionTLS13 {
		t.Errorf("negotiated TLS version = %v, want TLS 1.3", resp.TLS)
	}
}

func dialTLS(addr string, b *bundle, root *authority, mutate func(*tls.Config)) (*tls.Conn, error) {
	conf := &tls.Config{RootCAs: x509Pool(root), ServerName: "localhost"}
	if mutate != nil {
		mutate(conf)
	}
	d := &net.Dialer{Timeout: 5 * time.Second}
	return tls.DialWithDialer(d, "tcp", addr, conf)
}

// TestTTLS2_ProtocolVersions: TLS 1.0 and 1.1 are refused, 1.2 and 1.3 accepted.
func TestTTLS2_ProtocolVersions(t *testing.T) {
	pool, _ := hubDB(t)
	root := newRoot(t, "root")
	b := root.issue(t, leafSpec{})
	tests := []struct {
		name   string
		server *tls.Config
		ver    uint16
		wantOK bool
	}{
		{name: "TLS 1.0 refused", server: serverConfig(b, true), ver: tls.VersionTLS10},
		{name: "TLS 1.1 refused", server: serverConfig(b, true), ver: tls.VersionTLS11},
		{name: "TLS 1.2 accepted", server: serverConfig(b, true), ver: tls.VersionTLS12, wantOK: true},
		{name: "TLS 1.3 accepted", server: serverConfig(b, true), ver: tls.VersionTLS13, wantOK: true},
		{
			// A programmatic config that asks for less than 1.2 is raised to 1.2 by
			// the hub (internal/hub tlsConfigFor).
			name:   "TLS 1.0 still refused when the config asks for MinVersion 1.0",
			server: &tls.Config{Certificates: []tls.Certificate{b.tlsCert(true)}, MinVersion: tls.VersionTLS10},
			ver:    tls.VersionTLS10,
		},
		{
			name:   "TLS 1.1 still refused when MinVersion is unset",
			server: &tls.Config{Certificates: []tls.Certificate{b.tlsCert(true)}},
			ver:    tls.VersionTLS11,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := startHubServer(t, pool, listen(t), tc.server)
			c, err := dialTLS(h.Addr, b, root, func(c *tls.Config) { c.MinVersion = tc.ver; c.MaxVersion = tc.ver })
			if tc.wantOK {
				if err != nil {
					t.Fatalf("dial at %#x: %v", tc.ver, err)
				}
				if got := c.ConnectionState().Version; got != tc.ver {
					t.Errorf("negotiated %#x, want %#x", got, tc.ver)
				}
				_ = c.Close()
				return
			}
			if err == nil {
				_ = c.Close()
				t.Fatalf("handshake at %#x succeeded, want it refused", tc.ver)
			}
			mustContain(t, "client error", err.Error(), "protocol version not supported")
		})
	}
}

// TestTTLS2b_WeakCipherSuitesRefused offers every TLS 1.2 suite one at a time and
// records which the hub accepts. RC4, 3DES, static-RSA key exchange and the
// CBC-SHA256 suites are refused; the accepted set is ECDHE only.
func TestTTLS2b_WeakCipherSuitesRefused(t *testing.T) {
	pool, _ := hubDB(t)
	root := newRoot(t, "root")
	for _, kind := range []struct {
		name string
		spec leafSpec
	}{{"RSA certificate", leafSpec{rsa: true}}, {"ECDSA certificate", leafSpec{}}} {
		t.Run(kind.name, func(t *testing.T) {
			b := root.issue(t, kind.spec)
			h := startHubServer(t, pool, listen(t), serverConfig(b, true))
			insecure := map[uint16]string{}
			for _, s := range tls.InsecureCipherSuites() {
				insecure[s.ID] = s.Name
			}
			var accepted []string
			offered := 0
			for _, list := range [][]*tls.CipherSuite{tls.CipherSuites(), tls.InsecureCipherSuites()} {
				for _, s := range list {
					if !containsVersion(s.SupportedVersions, tls.VersionTLS12) {
						continue
					}
					offered++
					id := s.ID
					c, err := dialTLS(h.Addr, b, root, func(c *tls.Config) { c.MaxVersion = tls.VersionTLS12; c.CipherSuites = []uint16{id} })
					if err != nil {
						continue
					}
					_ = c.Close()
					accepted = append(accepted, s.Name)
					if name, bad := insecure[id]; bad {
						t.Errorf("hub accepted Go-insecure cipher suite %s", name)
					}
					if strings.HasPrefix(s.Name, "TLS_RSA_") {
						t.Errorf("hub accepted static RSA key exchange %s (no forward secrecy)", s.Name)
					}
				}
			}
			if len(accepted) == 0 {
				t.Fatalf("no TLS 1.2 suite accepted of %d offered", offered)
			}
			for _, name := range accepted {
				if !strings.HasPrefix(name, "TLS_ECDHE_") {
					t.Errorf("accepted suite %s is not ECDHE", name)
				}
			}
			t.Logf("%d TLS 1.2 suites offered, accepted: %s", offered, strings.Join(accepted, ", "))
		})
	}
}

func containsVersion(vs []uint16, v uint16) bool {
	for _, x := range vs {
		if x == v {
			return true
		}
	}
	return false
}

// TestTTLS3_HTTPRequestToHTTPSPort: a plaintext HTTP request to the TLS port
// gets Go's own 400 answer, and the hub logs the cause.
func TestTTLS3_HTTPRequestToHTTPSPort(t *testing.T) {
	pool, _ := hubDB(t)
	root := newRoot(t, "root")
	h := startHubServer(t, pool, listen(t), serverConfig(root.issue(t, leafSpec{}), true))
	c := &http.Client{Timeout: 5 * time.Second}
	resp, err := c.Get("http://" + h.Addr + "/healthz") //nolint:noctx // test against a loopback hub
	if err != nil {
		t.Fatalf("plain GET to the TLS port: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<10))
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", resp.StatusCode)
	}
	mustContain(t, "body", string(body), "Client sent an HTTP request to an HTTPS server")
	if strings.Contains(string(body), "ok") && resp.StatusCode == http.StatusOK {
		t.Error("plain request was served")
	}
}

// TestTTLS3b_HTTPSToPlaintextPort: the agent's error names the mismatch.
func TestTTLS3b_HTTPSToPlaintextPort(t *testing.T) {
	pool, _ := hubDB(t)
	tok := registerNode(t, pool, "store1")
	h := startHubServer(t, pool, listen(t), nil) // plaintext hub (insecure_plaintext)
	_, port, _ := net.SplitHostPort(h.Addr)
	err := helloOnce(t, "https://127.0.0.1:"+port, "", tok)
	if err == nil {
		t.Fatal("https:// hello to a plaintext port succeeded")
	}
	mustContain(t, "agent error", err.Error(), "http: server gave HTTP response to HTTPS client")
}

// TestTTLS3c_PlainAgentToTLSHubSaysUnavailable reproduces a message that does not
// name the cause: an agent started with insecure_plaintext and an http:// hub_url
// talking to the TLS port gets the hub's 400 turned into the bare word
// "unavailable" by wire.DecodeError. Only reachable with agent.insecure_plaintext
// (tests); config validation refuses http:// otherwise. Fixing it belongs in
// internal/wire (errorKindFor), outside this task's scope: reported.
func TestTTLS3c_PlainAgentToTLSHubSaysUnavailable(t *testing.T) {
	t.Skip("reported, not fixed: wire.DecodeError maps the TLS port's plaintext 400 to \"unavailable\" (internal/wire/errors.go DecodeError/errorKindFor)")
	pool, _ := hubDB(t)
	tok := registerNode(t, pool, "store1")
	root := newRoot(t, "root")
	h := startHubServer(t, pool, listen(t), serverConfig(root.issue(t, leafSpec{}), true))
	err := helloOnce(t, "http://"+h.Addr, "", tok)
	if err == nil {
		t.Fatal("http:// hello to the TLS port succeeded")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "tls") && !strings.Contains(strings.ToLower(err.Error()), "https") {
		t.Errorf("error %q does not mention TLS/HTTPS", err)
	}
}
