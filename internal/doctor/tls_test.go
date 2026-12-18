package doctor

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"hubsync/internal/clock"
	"hubsync/internal/config"
)

// tlsNow is the fixed "current time" of the TLS doctor tests.
var tlsNow = time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)

type certSpec struct {
	cn        string
	dns       []string
	ips       []net.IP
	notBefore time.Time
	notAfter  time.Time
}

func (s certSpec) withDefaults() certSpec {
	if s.cn == "" {
		s.cn = "hub"
	}
	if s.notBefore.IsZero() {
		s.notBefore = tlsNow.Add(-24 * time.Hour)
	}
	if s.notAfter.IsZero() {
		s.notAfter = tlsNow.Add(365 * 24 * time.Hour)
	}
	return s
}

// selfSigned returns the DER certificate and the PKCS#8 PEM of its key.
func selfSigned(t *testing.T, s certSpec) (certDER []byte, keyPEM []byte) {
	t.Helper()
	s = s.withDefaults()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: s.cn},
		NotBefore:             s.notBefore,
		NotAfter:              s.notAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              s.dns,
		IPAddresses:           s.ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	kb, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return der, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kb})
}

func certPEM(der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func writeFileMode(t *testing.T, path string, data []byte, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil { // WriteFile is subject to the umask
		t.Fatal(err)
	}
}

// writePair writes a self-signed cert/key pair and returns the paths.
func writePair(t *testing.T, s certSpec) (certFile, keyFile string) {
	t.Helper()
	der, keyPEM := selfSigned(t, s)
	dir := t.TempDir()
	certFile = filepath.Join(dir, "tls.crt")
	keyFile = filepath.Join(dir, "tls.key")
	writeFileMode(t, certFile, certPEM(der), 0o644)
	writeFileMode(t, keyFile, keyPEM, 0o600)
	return certFile, keyFile
}

func oneLine(t *testing.T, c Check) {
	t.Helper()
	if strings.ContainsAny(c.Detail, "\r\n") || strings.ContainsAny(c.Fix, "\r\n") {
		t.Errorf("%s: detail and fix must be one line each: detail=%q fix=%q", c.Name, c.Detail, c.Fix)
	}
}

func TestTLSDoctor_KeyPair(t *testing.T) {
	goodCert, goodKey := writePair(t, certSpec{dns: []string{"hub.example.com"}})
	_, otherKey := writePair(t, certSpec{})
	dir := t.TempDir()
	garbage := filepath.Join(dir, "garbage.pem")
	writeFileMode(t, garbage, []byte("not a pem"), 0o600)

	tests := []struct {
		name       string
		cert, key  string
		wantStatus Status
		wantDetail string
		wantFix    string
		wantLeaf   bool
	}{
		{name: "valid pair", cert: goodCert, key: goodKey, wantStatus: StatusOK, wantDetail: "loads", wantLeaf: true},
		{name: "key does not match certificate", cert: goodCert, key: otherKey, wantStatus: StatusFail, wantDetail: "private key does not match", wantFix: "same key"},
		{name: "missing cert file", cert: filepath.Join(dir, "none.crt"), key: goodKey, wantStatus: StatusFail, wantDetail: "none.crt", wantFix: "hub.tls_cert_file"},
		{name: "missing key file", cert: goodCert, key: filepath.Join(dir, "none.key"), wantStatus: StatusFail, wantDetail: "none.key", wantFix: "hub.tls_key_file"},
		{name: "garbage cert", cert: garbage, key: goodKey, wantStatus: StatusFail, wantDetail: "failed to find any PEM data", wantFix: "PEM"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, leaf := CheckTLSKeyPair(tc.cert, tc.key)
			if c.Name != "tls_keypair" {
				t.Errorf("name = %q, want tls_keypair", c.Name)
			}
			assertCheck(t, c, tc.wantStatus, tc.wantDetail, tc.wantFix)
			oneLine(t, c)
			if c.Status == StatusFail && c.Fix == "" {
				t.Errorf("failed check has no fix hint: %+v", c)
			}
			if (leaf != nil) != tc.wantLeaf {
				t.Errorf("leaf returned = %v, want %v", leaf != nil, tc.wantLeaf)
			}
		})
	}
}

func TestTLSDoctor_Expiry(t *testing.T) {
	leafAt := func(notBefore, notAfter time.Time) *x509.Certificate {
		der, _ := selfSigned(t, certSpec{notBefore: notBefore, notAfter: notAfter})
		c, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	day := 24 * time.Hour
	tests := []struct {
		name       string
		leaf       *x509.Certificate
		wantStatus Status
		wantDetail []string
	}{
		{
			name:       "valid for a year",
			leaf:       leafAt(tlsNow.Add(-day), tlsNow.Add(365*day)),
			wantStatus: StatusOK,
			wantDetail: []string{"expires 2027-12-16T10:00:00Z", "in 365 days"},
		},
		{
			name:       "14 days left is not yet a warning",
			leaf:       leafAt(tlsNow.Add(-day), tlsNow.Add(14*day)),
			wantStatus: StatusOK,
			wantDetail: []string{"in 14 days"},
		},
		{
			name:       "13 days left warns with the exact date",
			leaf:       leafAt(tlsNow.Add(-day), tlsNow.Add(13*day)),
			wantStatus: StatusWarn,
			wantDetail: []string{"expires 2026-12-29T10:00:00Z", "in 13 days"},
		},
		{
			name:       "hours left",
			leaf:       leafAt(tlsNow.Add(-day), tlsNow.Add(5*time.Hour)),
			wantStatus: StatusWarn,
			wantDetail: []string{"expires 2026-12-16T15:00:00Z", "in 5 hours"},
		},
		{
			name:       "expired fails with the exact date",
			leaf:       leafAt(tlsNow.Add(-90*day), tlsNow.Add(-2*day)),
			wantStatus: StatusFail,
			wantDetail: []string{"expired 2026-12-14T10:00:00Z", "2 days ago"},
		},
		{
			name:       "not yet valid fails with the start date",
			leaf:       leafAt(tlsNow.Add(3*day), tlsNow.Add(365*day)),
			wantStatus: StatusFail,
			wantDetail: []string{"not valid before 2026-12-19T10:00:00Z", "in 3 days"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckTLSExpiry(tc.leaf, tlsNow)
			if c.Name != "tls_expiry" {
				t.Errorf("name = %q, want tls_expiry", c.Name)
			}
			if c.Status != tc.wantStatus {
				t.Errorf("status = %q, want %q (%+v)", c.Status, tc.wantStatus, c)
			}
			for _, w := range tc.wantDetail {
				if !strings.Contains(c.Detail, w) {
					t.Errorf("detail %q missing %q", c.Detail, w)
				}
			}
			oneLine(t, c)
			if c.Status != StatusOK && !strings.Contains(c.Fix, "reload the hub") {
				t.Errorf("fix %q must say how to reload the hub (SIGHUP, D-037)", c.Fix)
			}
		})
	}
}

func TestTLSDoctor_SAN(t *testing.T) {
	der, _ := selfSigned(t, certSpec{
		dns: []string{"hub.example.com", "*.sync.example.com"},
		ips: []net.IP{net.ParseIP("10.1.2.3")},
	})
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	noSAN, _ := selfSigned(t, certSpec{})
	noSANLeaf, err := x509.ParseCertificate(noSAN)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name       string
		leaf       *x509.Certificate
		host       string
		wantStatus Status
		wantDetail []string
	}{
		{name: "no host lists SANs", leaf: leaf, host: "", wantStatus: StatusOK,
			wantDetail: []string{"DNS:hub.example.com", "DNS:*.sync.example.com", "IP:10.1.2.3"}},
		{name: "dns match", leaf: leaf, host: "hub.example.com", wantStatus: StatusOK, wantDetail: []string{"covers hub.example.com"}},
		{name: "wildcard match", leaf: leaf, host: "a.sync.example.com", wantStatus: StatusOK, wantDetail: []string{"covers a.sync.example.com"}},
		{name: "ip match", leaf: leaf, host: "10.1.2.3", wantStatus: StatusOK, wantDetail: []string{"covers 10.1.2.3"}},
		{name: "dns mismatch", leaf: leaf, host: "other.example.com", wantStatus: StatusFail,
			wantDetail: []string{"does not cover other.example.com", "DNS:hub.example.com", "IP:10.1.2.3"}},
		{name: "ip mismatch", leaf: leaf, host: "10.9.9.9", wantStatus: StatusFail, wantDetail: []string{"does not cover 10.9.9.9"}},
		{name: "certificate without SANs", leaf: noSANLeaf, host: "hub", wantStatus: StatusFail, wantDetail: []string{"no subject alternative names"}},
		{name: "certificate without SANs and no host", leaf: noSANLeaf, host: "", wantStatus: StatusWarn, wantDetail: []string{"no subject alternative names"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckTLSSAN(tc.leaf, tc.host)
			if c.Name != "tls_san" {
				t.Errorf("name = %q, want tls_san", c.Name)
			}
			if c.Status != tc.wantStatus {
				t.Errorf("status = %q, want %q (%+v)", c.Status, tc.wantStatus, c)
			}
			for _, w := range tc.wantDetail {
				if !strings.Contains(c.Detail, w) {
					t.Errorf("detail %q missing %q", c.Detail, w)
				}
			}
			oneLine(t, c)
			if c.Status != StatusOK && c.Fix == "" {
				t.Errorf("non-ok check has no fix: %+v", c)
			}
		})
	}
}

func TestTLSDoctor_KeyMode(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX file modes")
	}
	tests := []struct {
		name       string
		mode       os.FileMode
		wantStatus Status
		wantDetail string
	}{
		{name: "0600", mode: 0o600, wantStatus: StatusOK, wantDetail: "mode 0600"},
		{name: "0400", mode: 0o400, wantStatus: StatusOK, wantDetail: "mode 0400"},
		{name: "group readable warns", mode: 0o640, wantStatus: StatusWarn, wantDetail: "group-readable (mode 0640)"},
		{name: "world readable fails", mode: 0o644, wantStatus: StatusFail, wantDetail: "world-readable (mode 0644)"},
		{name: "world writable only fails", mode: 0o602, wantStatus: StatusFail, wantDetail: "mode 0602"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "tls.key")
			writeFileMode(t, p, []byte("k"), tc.mode)
			c := CheckTLSKeyMode(p)
			if c.Name != "tls_key_mode" {
				t.Errorf("name = %q, want tls_key_mode", c.Name)
			}
			if c.Status != tc.wantStatus || !strings.Contains(c.Detail, tc.wantDetail) {
				t.Errorf("got %+v, want status %q detail containing %q", c, tc.wantStatus, tc.wantDetail)
			}
			oneLine(t, c)
			if c.Status != StatusOK && !strings.Contains(c.Fix, "chmod 0600 "+p) {
				t.Errorf("fix %q must give the chmod command", c.Fix)
			}
		})
	}
	if c := CheckTLSKeyMode(filepath.Join(t.TempDir(), "absent.key")); c.Status != StatusFail || !strings.Contains(c.Detail, "absent.key") {
		t.Errorf("missing key file = %+v, want fail naming the file", c)
	}
}

func TestTLSDoctor_CAFile(t *testing.T) {
	dir := t.TempDir()
	good, _ := selfSigned(t, certSpec{cn: "ca1"})
	good2, _ := selfSigned(t, certSpec{cn: "ca2"})
	expired, _ := selfSigned(t, certSpec{cn: "old", notBefore: tlsNow.Add(-400 * 24 * time.Hour), notAfter: tlsNow.Add(-24 * time.Hour)})
	soon, _ := selfSigned(t, certSpec{cn: "soon", notAfter: tlsNow.Add(5 * 24 * time.Hour)})
	_, keyPEM := selfSigned(t, certSpec{})

	write := func(name string, data []byte) string {
		p := filepath.Join(dir, name)
		writeFileMode(t, p, data, 0o644)
		return p
	}
	join := func(parts ...[]byte) []byte {
		var out []byte
		for _, p := range parts {
			out = append(out, p...)
		}
		return out
	}
	tests := []struct {
		name       string
		path       string
		wantStatus Status
		wantDetail []string
	}{
		{name: "unset", path: "", wantStatus: StatusOK, wantDetail: []string{"not set", "system"}},
		{name: "one certificate", path: write("one.pem", certPEM(good)), wantStatus: StatusOK, wantDetail: []string{"1 certificate"}},
		{name: "two certificates", path: write("two.pem", join(certPEM(good), certPEM(good2))), wantStatus: StatusOK, wantDetail: []string{"2 certificates"}},
		{name: "no PEM at all", path: write("junk.pem", []byte("hello")), wantStatus: StatusFail, wantDetail: []string{"no PEM certificate"}},
		{name: "empty file", path: write("empty.pem", nil), wantStatus: StatusFail, wantDetail: []string{"no PEM certificate"}},
		{name: "PEM that is a private key", path: write("key.pem", keyPEM), wantStatus: StatusFail, wantDetail: []string{"no PEM certificate"}},
		{name: "corrupt certificate body", path: write("bad.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("xx")})), wantStatus: StatusFail, wantDetail: []string{"no PEM certificate", "1 unparsable"}},
		{name: "missing file", path: filepath.Join(dir, "absent.pem"), wantStatus: StatusFail, wantDetail: []string{"absent.pem"}},
		{name: "only expired certificates", path: write("expired.pem", certPEM(expired)), wantStatus: StatusFail, wantDetail: []string{"expired 2026-12-15T10:00:00Z"}},
		{name: "valid plus expired", path: write("mixed.pem", join(certPEM(good), certPEM(expired))), wantStatus: StatusWarn, wantDetail: []string{"2 certificates", "1 expired"}},
		{name: "all valid ones expire soon", path: write("soon.pem", certPEM(soon)), wantStatus: StatusWarn, wantDetail: []string{"expires 2026-12-21T10:00:00Z", "in 5 days"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckTLSCAFile(tc.path, tlsNow)
			if c.Name != "tls_ca_file" {
				t.Errorf("name = %q, want tls_ca_file", c.Name)
			}
			if c.Status != tc.wantStatus {
				t.Errorf("status = %q, want %q (%+v)", c.Status, tc.wantStatus, c)
			}
			for _, w := range tc.wantDetail {
				if !strings.Contains(c.Detail, w) {
					t.Errorf("detail %q missing %q", c.Detail, w)
				}
			}
			oneLine(t, c)
			if c.Status != StatusOK && c.Fix == "" {
				t.Errorf("non-ok check has no fix: %+v", c)
			}
			if c.Status != StatusOK && !strings.Contains(c.Fix, "reload the agent") {
				t.Errorf("fix %q must say how to reload the agent (SIGHUP, D-037)", c.Fix)
			}
		})
	}
}

func TestTLSDoctor_HubURLScheme(t *testing.T) {
	tests := []struct {
		name       string
		url        string
		wantStatus Status
		wantDetail string
	}{
		{name: "https", url: "https://hub.example.com:8443", wantStatus: StatusOK, wantDetail: "https"},
		{name: "http is plaintext", url: "http://hub.example.com:8443", wantStatus: StatusFail, wantDetail: "http://"},
		{name: "empty", url: "", wantStatus: StatusFail, wantDetail: "not set"},
		{name: "no scheme", url: "hub.example.com:8443", wantStatus: StatusFail, wantDetail: "https"},
		{name: "ftp", url: "ftp://hub", wantStatus: StatusFail, wantDetail: "ftp"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckHubURLScheme(tc.url)
			if c.Name != "hub_url_scheme" {
				t.Errorf("name = %q, want hub_url_scheme", c.Name)
			}
			if c.Status != tc.wantStatus || !strings.Contains(c.Detail, tc.wantDetail) {
				t.Errorf("got %+v, want status %q detail containing %q", c, tc.wantStatus, tc.wantDetail)
			}
			oneLine(t, c)
			if c.Status != StatusOK && !strings.Contains(c.Fix, "https://") {
				t.Errorf("fix %q must show an https:// URL", c.Fix)
			}
		})
	}
}

func hubTLSConfig(certFile, keyFile string) *config.Config {
	cfg := config.Default()
	cfg.NodeID = "hub"
	cfg.Role = config.RoleHub
	cfg.DatabaseURL = "postgres://u@127.0.0.1/db"
	cfg.Hub.TLSCertFile = certFile
	cfg.Hub.TLSKeyFile = keyFile
	return cfg
}

func tlsNames(rep Report) map[string]Check {
	out := map[string]Check{}
	for _, c := range rep.Checks {
		if strings.HasPrefix(c.Name, "tls_") || c.Name == "hub_url_scheme" {
			out[c.Name] = c
		}
	}
	return out
}

func TestTLSDoctor_RunHub(t *testing.T) {
	day := 24 * time.Hour
	tests := []struct {
		name     string
		spec     certSpec
		keyMode  os.FileMode
		wantExit int
		want     map[string]Status
	}{
		{
			name: "healthy", spec: certSpec{dns: []string{"hub"}}, keyMode: 0o600, wantExit: 0,
			want: map[string]Status{"tls_keypair": StatusOK, "tls_expiry": StatusOK, "tls_san": StatusOK, "tls_key_mode": StatusOK},
		},
		{
			name: "expires in 9 days exits 1", spec: certSpec{dns: []string{"hub"}, notAfter: tlsNow.Add(9 * day)}, keyMode: 0o600, wantExit: 1,
			want: map[string]Status{"tls_expiry": StatusWarn},
		},
		{
			name: "expired exits 2", spec: certSpec{dns: []string{"hub"}, notBefore: tlsNow.Add(-60 * day), notAfter: tlsNow.Add(-day)}, keyMode: 0o600, wantExit: 2,
			want: map[string]Status{"tls_expiry": StatusFail},
		},
		{
			name: "group-readable key exits 1", spec: certSpec{dns: []string{"hub"}}, keyMode: 0o640, wantExit: 1,
			want: map[string]Status{"tls_key_mode": StatusWarn},
		},
		{
			name: "world-readable key exits 2", spec: certSpec{dns: []string{"hub"}}, keyMode: 0o644, wantExit: 2,
			want: map[string]Status{"tls_key_mode": StatusFail},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if runtime.GOOS == "windows" {
				t.Skip("POSIX file modes")
			}
			certFile, keyFile := writePair(t, tc.spec)
			if err := os.Chmod(keyFile, tc.keyMode); err != nil {
				t.Fatal(err)
			}
			rep := Run(context.Background(), hubTLSConfig(certFile, keyFile), Env{Clock: &clock.Fake{T: tlsNow}, DB: okDB(), BinaryMigration: 5})
			got := tlsNames(rep)
			for name, st := range tc.want {
				if got[name].Status != st {
					t.Errorf("%s = %+v, want status %q", name, got[name], st)
				}
			}
			if code := rep.ExitCode(); code != tc.wantExit {
				t.Errorf("exit = %d, want %d: %+v", code, tc.wantExit, rep.Checks)
			}
		})
	}
}

func okDB() *fakeDB {
	return &fakeDB{
		settings: Settings{
			ServerVersionNum:                  180004,
			WalLevel:                          "replica",
			MaxConnections:                    500,
			TrackFunctions:                    "pl",
			IdleInTransactionSessionTimeoutMS: 60000,
		},
		privileges:   Privileges{CanCreateSchema: true},
		hs:           HSTables{Present: []string{"hs_meta", "hs_node"}},
		migration:    5,
		pgStat:       PGStatStatements{Installed: true, Available: true},
		applyingRole: "hubsync",
	}
}

func TestTLSDoctor_RunHubKeyMismatchSkipsDependentChecks(t *testing.T) {
	certFile, _ := writePair(t, certSpec{})
	_, otherKey := writePair(t, certSpec{})
	rep := Run(context.Background(), hubTLSConfig(certFile, otherKey), Env{Clock: &clock.Fake{T: tlsNow}, DB: okDB(), BinaryMigration: 5})
	got := tlsNames(rep)
	if got["tls_keypair"].Status != StatusFail {
		t.Fatalf("tls_keypair = %+v, want fail", got["tls_keypair"])
	}
	for _, name := range []string{"tls_expiry", "tls_san"} {
		if _, ok := got[name]; ok {
			t.Errorf("%s ran although the key pair did not load", name)
		}
	}
	if rep.ExitCode() != 2 {
		t.Errorf("exit = %d, want 2", rep.ExitCode())
	}
}

func TestTLSDoctor_RunHubPlaintextIsInformational(t *testing.T) {
	cfg := config.Default()
	cfg.NodeID = "hub"
	cfg.Role = config.RoleHub
	cfg.DatabaseURL = "postgres://u@127.0.0.1/db"
	cfg.Hub.InsecurePlaintext = true
	rep := Run(context.Background(), cfg, Env{Clock: &clock.Fake{T: tlsNow}, DB: okDB(), BinaryMigration: 5})
	got := tlsNames(rep)
	c, ok := got["tls_keypair"]
	if !ok || c.Status != StatusOK || !strings.Contains(c.Detail, "insecure_plaintext") || c.Fix == "" {
		t.Errorf("tls_keypair = %+v, want ok naming insecure_plaintext with a fix hint", c)
	}
	if len(got) != 1 {
		t.Errorf("only the tls_keypair line is expected without TLS files, got %v", got)
	}
	if rep.ExitCode() != 0 {
		t.Errorf("exit = %d, want 0", rep.ExitCode())
	}
}

func agentTLSConfig(t *testing.T, hubURL, caFile string) *config.Config {
	t.Helper()
	tokenPath := filepath.Join(t.TempDir(), "token")
	writeFileMode(t, tokenPath, []byte("tok"), 0o400)
	cfg := config.Default()
	cfg.NodeID = "store-017"
	cfg.Role = config.RoleAgent
	cfg.DatabaseURL = "postgres://u@127.0.0.1/db"
	cfg.Agent = config.AgentConfig{
		HubURL: hubURL, TokenFile: tokenPath, Token: "tok", TLSCAFile: caFile,
		PollInterval: 5 * time.Second, MaxParallelChannels: 2, MaxAttempts: 10, AdminListen: "127.0.0.1:9091",
	}
	return cfg
}

func TestTLSDoctor_RunAgent(t *testing.T) {
	ca, _ := selfSigned(t, certSpec{cn: "ca"})
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	writeFileMode(t, caFile, certPEM(ca), 0o644)
	junk := filepath.Join(t.TempDir(), "junk.pem")
	writeFileMode(t, junk, []byte("junk"), 0o644)

	doer := &fakeDoer{fn: func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/readyz" {
			return testResponse(200, tlsNow.Format(http.TimeFormat)), nil
		}
		return testResponse(200, ""), nil
	}}
	tests := []struct {
		name     string
		hubURL   string
		caFile   string
		wantExit int
		want     map[string]Status
	}{
		{name: "https with private CA", hubURL: "https://hub.example.com", caFile: caFile, wantExit: 0,
			want: map[string]Status{"tls_ca_file": StatusOK, "hub_url_scheme": StatusOK}},
		{name: "https with system roots", hubURL: "https://hub.example.com", wantExit: 0,
			want: map[string]Status{"tls_ca_file": StatusOK, "hub_url_scheme": StatusOK}},
		{name: "CA file is not PEM", hubURL: "https://hub.example.com", caFile: junk, wantExit: 2,
			want: map[string]Status{"tls_ca_file": StatusFail}},
		{name: "plaintext hub_url", hubURL: "http://hub.example.com", caFile: caFile, wantExit: 2,
			want: map[string]Status{"hub_url_scheme": StatusFail}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := agentTLSConfig(t, tc.hubURL, tc.caFile)
			rep := Run(context.Background(), cfg, Env{Clock: &clock.Fake{T: tlsNow}, DB: okDB(), HTTP: doer, BinaryMigration: 5})
			got := tlsNames(rep)
			for name, st := range tc.want {
				if got[name].Status != st {
					t.Errorf("%s = %+v, want status %q", name, got[name], st)
				}
			}
			for _, hubOnly := range []string{"tls_keypair", "tls_expiry", "tls_san", "tls_key_mode"} {
				if _, ok := got[hubOnly]; ok {
					t.Errorf("hub-only check %s ran for an agent", hubOnly)
				}
			}
			if code := rep.ExitCode(); code != tc.wantExit {
				t.Errorf("exit = %d, want %d: %+v", code, tc.wantExit, rep.Checks)
			}
		})
	}
}

func TestTLSDoctor_TextOutputIsOneLinePerCheck(t *testing.T) {
	certFile, keyFile := writePair(t, certSpec{dns: []string{"hub"}, notAfter: tlsNow.Add(3 * 24 * time.Hour)})
	rep := Run(context.Background(), hubTLSConfig(certFile, keyFile), Env{Clock: &clock.Fake{T: tlsNow}, DB: okDB(), BinaryMigration: 5})
	var sb strings.Builder
	if err := rep.WriteText(&sb); err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimRight(sb.String(), "\n"), "\n") {
		if strings.Contains(line, "tls_expiry") && !strings.HasPrefix(line, "[WARN]") {
			t.Errorf("tls_expiry line %q should start with [WARN]", line)
		}
	}
	if !strings.Contains(sb.String(), "fix: ") || !strings.Contains(sb.String(), "2026-12-19T10:00:00Z") {
		t.Errorf("report lacks the exact expiry date or fix line:\n%s", sb.String())
	}
}

// An explicit agent.insecure_plaintext opt-in (config validation requires it for
// an http:// hub_url) is informational, like the hub's insecure_plaintext; it
// must not change the exit code of a deployment that chose it. Without the
// opt-in an http:// URL is a failure.
func TestTLSDoctor_RunAgentInsecurePlaintextOptIn(t *testing.T) {
	doer := &fakeDoer{fn: func(req *http.Request) (*http.Response, error) {
		return testResponse(200, tlsNow.Format(http.TimeFormat)), nil
	}}
	for _, tc := range []struct {
		name     string
		optIn    bool
		want     Status
		wantExit int
	}{
		{name: "opt-in", optIn: true, want: StatusOK, wantExit: 0},
		{name: "no opt-in", optIn: false, want: StatusFail, wantExit: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := agentTLSConfig(t, "http://hub.example.com", "")
			cfg.Agent.InsecurePlaintext = tc.optIn
			rep := Run(context.Background(), cfg, Env{Clock: &clock.Fake{T: tlsNow}, DB: okDB(), HTTP: doer, BinaryMigration: 5})
			c := tlsNames(rep)["hub_url_scheme"]
			if c.Status != tc.want {
				t.Fatalf("hub_url_scheme = %+v, want status %q", c, tc.want)
			}
			if tc.optIn && (!strings.Contains(c.Detail, "insecure_plaintext") || c.Fix == "") {
				t.Errorf("opt-in line must name insecure_plaintext and carry a fix hint: %+v", c)
			}
			if code := rep.ExitCode(); code != tc.wantExit {
				t.Errorf("exit = %d, want %d: %+v", code, tc.wantExit, rep.Checks)
			}
		})
	}
}
