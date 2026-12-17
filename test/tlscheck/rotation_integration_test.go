//go:build integration

package tlscheck

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"hubsync/internal/testutil"
)

// servedSerial dials the hub and returns the serial of the leaf it presents,
// without verifying (the question is which file's certificate is being served).
func servedSerial(t testing.TB, addr string) string {
	t.Helper()
	c, err := tls.Dial("tcp", addr, &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12}) //nolint:gosec // identifies the served certificate only
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer func() { _ = c.Close() }()
	return c.ConnectionState().PeerCertificates[0].SerialNumber.Text(16)
}

// keepAliveClient returns an HTTP/1.1 client that holds one TLS connection
// open between requests and reports whether the last request reused it.
func keepAliveClient(ca *authority) (*http.Client, *bool) {
	reused := new(bool)
	tr := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: x509Pool(ca), MinVersion: tls.VersionTLS12}}
	return &http.Client{Transport: tr, Timeout: 10 * time.Second}, reused
}

func getReused(t testing.TB, c *http.Client, reused *bool, url string) {
	t.Helper()
	*reused = false
	ctx := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{GotConn: func(i httptrace.GotConnInfo) { *reused = i.Reused }})
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}

// TestTTLS5_RotationWithSIGHUP runs a real `hubsync hub` process (public
// listener and a console listener, both on the hub TLS configuration) and a
// real `hubsync agent` and rotates the certificate with SIGHUP (D-037 item 5):
//
//  1. replacing the files changes nothing until SIGHUP;
//  2. SIGHUP serves the new certificate on new handshakes (public and console),
//     logs the serial, NotAfter and SANs, keeps an established connection open
//     and never exits;
//  3. a bad new pair (key of another certificate) is refused with an ERROR log
//     naming the cause, the previous certificate keeps serving, the hub stays up;
//  4. the agent, never restarted, keeps syncing;
//  5. SIGTERM still stops the hub gracefully (exit 0).
func TestTTLS5_RotationWithSIGHUP(t *testing.T) {
	hubPool, hubDSN := hubDB(t)
	tok := registerNode(t, hubPool, "store1")
	spoke := newSpokeDB(t, "store1")
	dir := t.TempDir()

	root := newRoot(t, "rotation root")
	rootFile := writeFile(t, dir, "ca.pem", root.certPEM(), 0o644)
	old := root.issue(t, leafSpec{})
	certFile, keyFile := writeBundle(t, dir, old, true)

	h := newHubProc(t, dir, hubDSN, certFile, keyFile)
	h.consolePort = freePort(t)
	h.start(t, "hub-1", true)
	consoleAddr := fmt.Sprintf("127.0.0.1:%d", h.consolePort)
	oldSerial := old.serial.Text(16)
	for _, addr := range []string{h.addr(), consoleAddr} {
		if got := servedSerial(t, addr); got != oldSerial {
			t.Fatalf("%s serves serial %s, want the first certificate %s", addr, got, oldSerial)
		}
	}

	a := &agentProc{dir: dir, nodeID: "store1", dsn: testutil.DSN(t, spoke), hubURL: h.url(), caFile: rootFile, adminPort: freePort(t),
		tokenFile: writeFile(t, dir, "token", []byte(tok+"\n"), 0o400)}
	a.start(t, "agent-1")
	waitFor(t, 60*time.Second, "agent hello over TLS", func() (bool, string) {
		return !lastSeen(t, hubPool, "store1").IsZero(), "no hello yet\n" + tailLines(a.logText(), 8)
	})

	// An established connection that must survive the reload.
	kc, reused := keepAliveClient(root)
	getReused(t, kc, reused, h.url()+"/healthz")

	// 1. Replace the files on disk. Nothing changes for the running hub.
	renewed := root.issue(t, leafSpec{})
	writeBundle(t, dir, renewed, true)
	newSerial := renewed.serial.Text(16)
	time.Sleep(500 * time.Millisecond)
	if got := servedSerial(t, h.addr()); got != oldSerial {
		t.Errorf("before SIGHUP the running hub serves %s, want it to keep %s", got, oldSerial)
	}

	// 2. SIGHUP: the new certificate is served, the process lives.
	if err := h.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "reload INFO line", func() (bool, string) {
		return strings.Contains(h.logText(), "TLS certificate reloaded"), tailLines(h.logText(), 8)
	})
	for _, addr := range []string{h.addr(), consoleAddr} {
		if got := servedSerial(t, addr); got != newSerial {
			t.Errorf("after SIGHUP %s serves %s, want the renewed certificate %s", addr, got, newSerial)
		}
	}
	mustContain(t, "hub log after a good reload", h.logText(), "serial="+newSerial, "not_after=", "sans=")
	if ok, err := h.exited(); ok {
		t.Fatalf("hub exited on SIGHUP: %v\n%s", err, tailLines(h.logText(), 10))
	}
	getReused(t, kc, reused, h.url()+"/healthz")
	if !*reused {
		t.Error("the established connection was dropped by the reload (the request had to open a new one)")
	}
	if c := httpStatus(fmt.Sprintf("http://127.0.0.1:%d/readyz", h.adminPort)); c != 200 {
		t.Errorf("admin /readyz = %d after SIGHUP, want 200", c)
	}

	// 3. A bad new pair is refused; the previous one keeps serving.
	stranger := root.issue(t, leafSpec{})
	writeFile(t, dir, "tls.key", stranger.keyPEM(t), 0o600) // key of another certificate
	if err := h.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "reload ERROR line", func() (bool, string) {
		return strings.Contains(h.logText(), "reload refused"), tailLines(h.logText(), 8)
	})
	mustContain(t, "hub log after a bad reload", h.logText(), "level=ERROR", "private key does not match public key")
	for _, addr := range []string{h.addr(), consoleAddr} {
		if got := servedSerial(t, addr); got != newSerial {
			t.Errorf("after a refused reload %s serves %s, want the previous certificate %s", addr, got, newSerial)
		}
	}
	if ok, err := h.exited(); ok {
		t.Fatalf("hub exited after a refused reload: %v", err)
	}

	// 4. The agent was never restarted and still talks to the hub.
	before := lastSeen(t, hubPool, "store1")
	waitFor(t, 60*time.Second, "agent hello after the rotation", func() (bool, string) {
		return lastSeen(t, hubPool, "store1").After(before), "no new hello\n" + tailLines(a.logText(), 8)
	})
	if ok, _ := a.exited(); ok {
		t.Errorf("agent exited during the rotation:\n%s", tailLines(a.logText(), 10))
	}
	if strings.Contains(a.logText(), "x509") {
		t.Errorf("agent logged an x509 error although the CA did not change:\n%s", tailLines(a.logText(), 10))
	}

	// 5. SIGTERM is still a graceful stop.
	if err := h.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := h.waitExit(t, 30*time.Second); err != nil {
		t.Errorf("hub exit after SIGTERM = %v, want a clean exit 0\n%s", err, tailLines(h.logText(), 8))
	}
	a.stop(t)
}

// TestTTLS5b_CAReloadWithSIGHUP: the hub's new certificate comes from a new CA.
// The agent re-reads agent.tls_ca_file on SIGHUP (D-037 item 5): replacing the
// file alone changes nothing, a bad file is refused with an ERROR and the old
// pool stays, a good file makes the agent reconnect without a restart. While
// the agent fails it stays up, keeps its captured rows, and pushes them after
// the reload. SIGINT and SIGTERM stop it gracefully.
func TestTTLS5b_CAReloadWithSIGHUP(t *testing.T) {
	hubPool, hubDSN := hubDB(t)
	tok := registerNode(t, hubPool, "store1")
	spoke := newSpokeDB(t, "store1")
	registerSale(t, hubPool)
	registerSale(t, spoke)
	installCapture(t, spoke)
	mustExec(t, hubPool, `UPDATE hs_node SET status = 'active' WHERE node_id = 'store1'`)
	dir := t.TempDir()

	rootA := newRoot(t, "root A")
	caFile := writeFile(t, dir, "ca.pem", rootA.certPEM(), 0o644)
	certFile, keyFile := writeBundle(t, dir, rootA.issue(t, leafSpec{}), true)
	h := newHubProc(t, dir, hubDSN, certFile, keyFile)
	h.start(t, "hub-A", true)

	a := &agentProc{dir: dir, nodeID: "store1", dsn: testutil.DSN(t, spoke), hubURL: h.url(), caFile: caFile, adminPort: freePort(t),
		tokenFile: writeFile(t, dir, "token", []byte(tok+"\n"), 0o400)}
	a.start(t, "agent-A")
	waitFor(t, 60*time.Second, "agent hello", func() (bool, string) {
		return !lastSeen(t, hubPool, "store1").IsZero(), tailLines(a.logText(), 8)
	})

	// The hub moves to a certificate from a different CA (hub restart: its
	// own reload is covered by TestTTLS5_RotationWithSIGHUP).
	h.stop(t)
	rootB := newRoot(t, "root B")
	writeBundle(t, dir, rootB.issue(t, leafSpec{}), true)
	h.start(t, "hub-B", true)
	beforeFail := lastSeen(t, hubPool, "store1")

	waitFor(t, 30*time.Second, "agent to report the unknown authority", func() (bool, string) {
		return strings.Contains(a.logText(), "x509: certificate signed by unknown authority"), tailLines(a.logText(), 8)
	})
	mustExec(t, spoke, `INSERT INTO public.sale VALUES (7, 1, 1.5, 'kept'), (7, 2, 2.5, 'kept')`)

	// Replacing the CA file alone is not enough: the agent re-reads it on SIGHUP.
	writeFile(t, dir, "ca.pem", append(rootA.certPEM(), rootB.certPEM()...), 0o644)
	time.Sleep(2 * time.Second)
	if lastSeen(t, hubPool, "store1").After(beforeFail) {
		t.Fatal("agent recovered from a replaced tls_ca_file without SIGHUP")
	}
	if n := countRows(t, spoke, `SELECT count(*) FROM hs_outbox`); n == 0 {
		t.Fatal("spoke outbox is empty: captured rows were not kept while the agent could not reach the hub")
	}

	// A bad file is refused: ERROR in the log, old pool stays, agent alive.
	writeFile(t, dir, "ca.pem", []byte("not a certificate\n"), 0o644)
	if err := a.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "reload ERROR line", func() (bool, string) {
		return strings.Contains(a.logText(), "reload refused"), tailLines(a.logText(), 8)
	})
	mustContain(t, "agent log after a bad reload", a.logText(), "level=ERROR", "no certificates found")
	if ok, err := a.exited(); ok {
		t.Fatalf("agent exited on a refused reload: %v", err)
	}

	// A good file: the agent reconnects without a restart and drains the outbox.
	writeFile(t, dir, "ca.pem", append(rootA.certPEM(), rootB.certPEM()...), 0o644)
	if err := a.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 60*time.Second, "agent hello after SIGHUP", func() (bool, string) {
		return lastSeen(t, hubPool, "store1").After(beforeFail), tailLines(a.logText(), 8)
	})
	mustContain(t, "agent log after a good reload", a.logText(), "tls_ca_file reloaded")
	waitFor(t, 60*time.Second, "the kept rows to reach the hub", func() (bool, string) {
		sn, ss := saleDigest(t, spoke)
		hn, hs := saleDigest(t, hubPool)
		return sn == 2 && hn == 2 && ss == hs, fmt.Sprintf("spoke %d rows, hub %d rows", sn, hn)
	})
	if ok, err := a.exited(); ok {
		t.Fatalf("agent exited during the CA reload: %v", err)
	}

	// SIGTERM is still a graceful stop; so is SIGINT.
	if err := a.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := a.waitExit(t, 30*time.Second); err != nil {
		t.Errorf("agent exit after SIGTERM = %v, want a clean exit 0\n%s", err, tailLines(a.logText(), 8))
	}
	beforeC := lastSeen(t, hubPool, "store1")
	a.start(t, "agent-C")
	waitFor(t, 60*time.Second, "restarted agent hello (its signal handler is installed by then)", func() (bool, string) {
		return lastSeen(t, hubPool, "store1").After(beforeC), tailLines(a.logText(), 4)
	})
	if err := a.cmd.Process.Signal(syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	if err := a.waitExit(t, 30*time.Second); err != nil {
		t.Errorf("agent exit after SIGINT = %v, want a clean exit 0\n%s", err, tailLines(a.logText(), 8))
	}
	h.stop(t)
}

// TestTTLS5c_RepeatedSIGHUPIsHarmless: a burst of SIGHUPs on an unchanged pair
// never stops the hub and the served certificate stays the same.
func TestTTLS5c_RepeatedSIGHUPIsHarmless(t *testing.T) {
	_, hubDSN := hubDB(t)
	dir := t.TempDir()
	root := newRoot(t, "root")
	b := root.issue(t, leafSpec{})
	certFile, keyFile := writeBundle(t, dir, b, true)
	h := newHubProc(t, dir, hubDSN, certFile, keyFile)
	h.start(t, "hub", true)
	for i := 0; i < 5; i++ {
		if err := h.cmd.Process.Signal(syscall.SIGHUP); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 15*time.Second, "reload lines", func() (bool, string) {
		return strings.Contains(h.logText(), "TLS certificate reloaded"), tailLines(h.logText(), 6)
	})
	time.Sleep(500 * time.Millisecond)
	if ok, err := h.exited(); ok {
		t.Fatalf("hub exited after repeated SIGHUP: %v", err)
	}
	if got := servedSerial(t, h.addr()); got != b.serial.Text(16) {
		t.Errorf("serial = %s, want %s", got, b.serial.Text(16))
	}
	h.stop(t)
}

// TestTTLS7_HubStartupErrors: what `hubsync hub` prints when the TLS files are wrong.
func TestTTLS7_HubStartupErrors(t *testing.T) {
	_, hubDSN := hubDB(t)
	dir := t.TempDir()
	root := newRoot(t, "root")
	good := root.issue(t, leafSpec{})
	other := root.issue(t, leafSpec{})
	goodCert, goodKey := writeBundle(t, dir, good, true)
	otherDir := t.TempDir()
	_, otherKey := writeBundle(t, otherDir, other, true)
	garbage := writeFile(t, dir, "garbage.pem", []byte("not pem"), 0o600)
	encKey := writeFile(t, dir, "enc.key", []byte("-----BEGIN ENCRYPTED PRIVATE KEY-----\nAAAA\n-----END ENCRYPTED PRIVATE KEY-----\n"), 0o600)
	missing := filepath.Join(dir, "missing.pem")

	tests := []struct {
		name      string
		cert, key string
		want      []string
	}{
		{name: "key belongs to another certificate", cert: goodCert, key: otherKey, want: []string{"the hub TLS certificate or key cannot be loaded: tls: private key does not match public key", "fix: check hub.tls_cert_file and hub.tls_key_file"}},
		{name: "certificate file is not PEM", cert: garbage, key: goodKey, want: []string{"the hub TLS certificate or key cannot be loaded: tls: failed to find any PEM data in certificate input", "fix: check hub.tls_cert_file and hub.tls_key_file"}},
		{name: "key file is not PEM", cert: goodCert, key: garbage, want: []string{"the hub TLS certificate or key cannot be loaded: tls: failed to find any PEM data in key input", "fix: check hub.tls_cert_file and hub.tls_key_file"}},
		{name: "key file is an encrypted key", cert: goodCert, key: encKey, want: []string{"the hub TLS certificate or key cannot be loaded: tls: failed to parse private key", "fix: check hub.tls_cert_file and hub.tls_key_file"}},
		{name: "certificate file missing", cert: missing, key: goodKey, want: []string{"hub.tls_cert_file", "missing.pem"}},
		{name: "key file missing", cert: goodCert, key: missing, want: []string{"hub.tls_key_file", "missing.pem"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newHubProc(t, t.TempDir(), hubDSN, tc.cert, tc.key)
			h.start(t, "hub-bad", false)
			err := h.waitExit(t, 60*time.Second)
			var ee *exec.ExitError
			if !errors.As(err, &ee) || ee.ExitCode() == 0 {
				t.Fatalf("hub exit = %v, want a non-zero exit", err)
			}
			mustContain(t, "hub output", h.logText(), tc.want...)
			if c := httpStatus(h.url()); c != 0 {
				t.Errorf("something answers on the hub port (%d) although the hub must not have started", c)
			}
		})
	}
}
