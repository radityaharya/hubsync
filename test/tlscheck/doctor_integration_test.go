//go:build integration

package tlscheck

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"hubsync/internal/testutil"
)

// runDoctor runs the real `hubsync doctor` binary and returns stdout+stderr
// and the exit code.
func runDoctor(t testing.TB, cfgPath string) (string, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, hubsyncBin(t), "doctor", "--config", cfgPath) //nolint:gosec // binary built by this package
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")}
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	code := 0
	if err != nil {
		var ee *exec.ExitError
		if !errors.As(err, &ee) {
			t.Fatalf("run doctor: %v", err)
		}
		code = ee.ExitCode()
	}
	return out.String(), code
}

// doctorLine returns the report line (and its fix line) for a check name.
func doctorLine(out, name string) string {
	lines := strings.Split(out, "\n")
	for i, l := range lines {
		if strings.Contains(l, "] "+name+": ") {
			if i+1 < len(lines) && strings.Contains(lines[i+1], "fix: ") {
				return l + "\n" + lines[i+1]
			}
			return l
		}
	}
	return ""
}

// TestTTLS8_DoctorHub runs `hubsync doctor` for a hub config against a real
// database and real certificate files.
func TestTTLS8_DoctorHub(t *testing.T) {
	_, hubDSN := hubDB(t)
	root := newRoot(t, "doctor root")
	tests := []struct {
		name     string
		b        func() *bundle
		keyMode  os.FileMode
		wantExit int
		want     map[string]string // check name -> status tag and text it must contain
	}{
		{
			name: "healthy", b: func() *bundle { return root.issue(t, leafSpec{notAfter: ahead(24 * 90)}) }, keyMode: 0o600, wantExit: 0,
			want: map[string]string{"tls_keypair": "[OK  ]", "tls_expiry": "[OK  ]", "tls_san": "[OK  ]", "tls_key_mode": "[OK  ]"},
		},
		{
			name: "expired", b: func() *bundle { return root.issue(t, leafSpec{notBefore: ago(72), notAfter: ago(2)}) }, keyMode: 0o600, wantExit: 2,
			want: map[string]string{"tls_expiry": "[FAIL] tls_expiry: leaf expired "},
		},
		{
			name: "expires in 3 days", b: func() *bundle { return root.issue(t, leafSpec{notAfter: ahead(72)}) }, keyMode: 0o600, wantExit: 1,
			want: map[string]string{"tls_expiry": "[WARN] tls_expiry: leaf expires "},
		},
		{
			name: "world-readable key", b: func() *bundle { return root.issue(t, leafSpec{notAfter: ahead(24 * 90)}) }, keyMode: 0o644, wantExit: 2,
			want: map[string]string{"tls_key_mode": "[FAIL] tls_key_mode: "},
		},
		{
			name: "group-readable key", b: func() *bundle { return root.issue(t, leafSpec{notAfter: ahead(24 * 90)}) }, keyMode: 0o640, wantExit: 1,
			want: map[string]string{"tls_key_mode": "[WARN] tls_key_mode: "},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			certFile, keyFile := writeBundle(t, dir, tc.b(), true)
			if err := os.Chmod(keyFile, tc.keyMode); err != nil {
				t.Fatal(err)
			}
			h := newHubProc(t, dir, hubDSN, certFile, keyFile)
			cfg := writeFile(t, dir, "hub.yaml", []byte(hubConfigYAML(h)), 0o600)
			out, code := runDoctor(t, cfg)
			t.Logf("doctor output:\n%s", out)
			for name, prefix := range tc.want {
				l := doctorLine(out, name)
				if !strings.Contains(l, prefix) && !strings.HasPrefix(l, prefix) {
					t.Errorf("%s line = %q, want it to contain %q", name, l, prefix)
				}
			}
			if code != tc.wantExit {
				t.Errorf("exit = %d, want %d", code, tc.wantExit)
			}
		})
	}
}

// TestTTLS8b_DoctorAgent runs `hubsync doctor` for an agent config pointing at a
// live TLS hub: with the right tls_ca_file everything is ok; without it
// hub_reachability reports the unknown authority.
func TestTTLS8b_DoctorAgent(t *testing.T) {
	hubPool, hubDSN := hubDB(t)
	tok := registerNode(t, hubPool, "store1")
	spoke := newSpokeDB(t, "store1")
	dir := t.TempDir()
	root := newRoot(t, "doctor root")
	rootFile := writeFile(t, dir, "ca.pem", root.certPEM(), 0o644)
	junk := writeFile(t, dir, "junk.pem", []byte("junk"), 0o644)
	certFile, keyFile := writeBundle(t, dir, root.issue(t, leafSpec{}), true)
	h := newHubProc(t, dir, hubDSN, certFile, keyFile)
	h.start(t, "hub", true)
	tokenFile := writeFile(t, dir, "token", []byte(tok+"\n"), 0o400)

	tests := []struct {
		name     string
		hubURL   string
		ca       string
		wantExit int
		want     map[string]string
	}{
		{name: "trusted", hubURL: h.url(), ca: rootFile, wantExit: -1,
			want: map[string]string{"hub_reachability": "[OK  ]", "tls_ca_file": "[OK  ]", "hub_url_scheme": "[OK  ]", "token_auth": "[OK  ]"}},
		{name: "no tls_ca_file for a private CA", hubURL: h.url(), ca: "", wantExit: 2,
			want: map[string]string{"hub_reachability": "x509: certificate signed by unknown authority", "tls_ca_file": "[OK  ]"}},
		{name: "tls_ca_file is not a certificate", hubURL: h.url(), ca: junk, wantExit: 2,
			want: map[string]string{"tls_ca_file": "[FAIL] tls_ca_file: no PEM certificate found"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := &agentProc{dir: dir, nodeID: "store1", dsn: testutil.DSN(t, spoke), hubURL: tc.hubURL, caFile: tc.ca, tokenFile: tokenFile, adminPort: freePort(t)}
			cfg := writeFile(t, dir, "agent-doctor.yaml", []byte(agentConfigYAML(a)), 0o600)
			out, code := runDoctor(t, cfg)
			t.Logf("doctor output:\n%s", out)
			for name, want := range tc.want {
				if l := doctorLine(out, name); !strings.Contains(l, want) {
					t.Errorf("%s line = %q, want it to contain %q", name, l, want)
				}
			}
			if tc.wantExit >= 0 && code != tc.wantExit {
				t.Errorf("exit = %d, want %d", code, tc.wantExit)
			}
			if tc.wantExit < 0 && code == 2 {
				t.Errorf("exit = 2, want 0 or 1 for a trusted hub")
			}
			if strings.Contains(out, tok) {
				t.Error("doctor printed the node token")
			}
		})
	}
}
