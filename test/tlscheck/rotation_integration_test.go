//go:build integration

package tlscheck

import (
	"crypto/tls"
	"errors"
	"fmt"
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

// TestTTLS5_RotationNeedsAHubRestart runs a real `hubsync hub` process with
// certificate files on disk and rotates them:
//
//  1. replacing the files changes nothing for the running hub (files are read once at start);
//  2. SIGHUP is not handled: the hub dies from it (it does not reload);
//  3. a restart serves the new certificate.
//
// The agent in this test is a real `hubsync agent` process that trusts the CA of
// both certificates through agent.tls_ca_file, so it keeps working across the
// rotation once the hub is back.
func TestTTLS5_RotationNeedsAHubRestart(t *testing.T) {
	hubPool, hubDSN := hubDB(t)
	tok := registerNode(t, hubPool, "store1")
	spoke := newSpokeDB(t, "store1")
	dir := t.TempDir()

	root := newRoot(t, "rotation root")
	rootFile := writeFile(t, dir, "ca.pem", root.certPEM(), 0o644)
	old := root.issue(t, leafSpec{})
	certFile, keyFile := writeBundle(t, dir, old, true)

	h := newHubProc(t, dir, hubDSN, certFile, keyFile)
	h.start(t, "hub-1", true)
	oldSerial := old.serial.Text(16)
	if got := servedSerial(t, h.addr()); got != oldSerial {
		t.Fatalf("hub serves serial %s, want the first certificate %s", got, oldSerial)
	}

	a := &agentProc{dir: dir, nodeID: "store1", dsn: testutil.DSN(t, spoke), hubURL: h.url(), caFile: rootFile, adminPort: freePort(t),
		tokenFile: writeFile(t, dir, "token", []byte(tok+"\n"), 0o400)}
	a.start(t, "agent-1")
	waitFor(t, 60*time.Second, "agent hello over TLS", func() (bool, string) {
		return !lastSeen(t, hubPool, "store1").IsZero(), "no hello yet\n" + tailLines(a.logText(), 8)
	})

	// 1. Replace the files on disk. Nothing changes for the running hub.
	renewed := root.issue(t, leafSpec{})
	writeBundle(t, dir, renewed, true)
	newSerial := renewed.serial.Text(16)
	time.Sleep(500 * time.Millisecond)
	if got := servedSerial(t, h.addr()); got != oldSerial {
		t.Errorf("after replacing the files the running hub serves %s, want it to keep %s (files are read at start only)", got, oldSerial)
	}

	// 2. SIGHUP: the hub installs no handler, so the default action terminates it.
	if err := h.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	err := h.waitExit(t, 30*time.Second)
	if !isExitedBySignal(err, syscall.SIGHUP) {
		t.Errorf("hub after SIGHUP: exit = %v, want terminated by SIGHUP (it has no reload)", err)
	}
	if c := httpStatus(fmt.Sprintf("http://127.0.0.1:%d/readyz", h.adminPort)); c != 0 {
		t.Errorf("admin /readyz still answers %d after SIGHUP", c)
	}
	beforeRestart := lastSeen(t, hubPool, "store1")

	// 3. Restart: the new certificate is served and the agent (never restarted)
	// reconnects, because it trusts the same CA.
	h.start(t, "hub-2", true)
	if got := servedSerial(t, h.addr()); got != newSerial {
		t.Errorf("after the restart the hub serves %s, want the renewed certificate %s", got, newSerial)
	}
	waitFor(t, 60*time.Second, "agent hello after the hub restart", func() (bool, string) {
		return lastSeen(t, hubPool, "store1").After(beforeRestart), "no new hello\n" + tailLines(a.logText(), 8)
	})
	if ok, _ := a.exited(); ok {
		t.Errorf("agent exited during the hub restart:\n%s", tailLines(a.logText(), 10))
	}
	if strings.Contains(a.logText(), "x509") {
		t.Errorf("agent logged an x509 error although the CA did not change:\n%s", tailLines(a.logText(), 10))
	}
	h.stop(t)
}

// TestTTLS5b_CARotationNeedsAnAgentRestart: the hub's new certificate comes
// from a new CA. The agent reads agent.tls_ca_file once at start, so replacing
// the file does not help the running agent; restarting it does. While the agent
// fails, it stays up, keeps its database and the captured rows, and pushes them
// after the restart.
func TestTTLS5b_CARotationNeedsAnAgentRestart(t *testing.T) {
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

	// The hub moves to a certificate from a different CA.
	h.stop(t)
	rootB := newRoot(t, "root B")
	writeBundle(t, dir, rootB.issue(t, leafSpec{}), true)
	h.start(t, "hub-B", true)
	beforeFail := lastSeen(t, hubPool, "store1")

	waitFor(t, 30*time.Second, "agent to report the unknown authority", func() (bool, string) {
		return strings.Contains(a.logText(), "x509: certificate signed by unknown authority"), tailLines(a.logText(), 8)
	})
	mustExec(t, spoke, `INSERT INTO public.sale VALUES (7, 1, 1.5, 'kept'), (7, 2, 2.5, 'kept')`)

	// Replacing the CA file while the agent runs is not enough.
	writeFile(t, dir, "ca.pem", append(rootA.certPEM(), rootB.certPEM()...), 0o644)
	time.Sleep(2 * time.Second)
	if lastSeen(t, hubPool, "store1").After(beforeFail) {
		t.Fatal("agent recovered from a replaced tls_ca_file without a restart: update runbook and doctor hints")
	}
	if ok, _ := a.exited(); ok {
		t.Fatalf("agent exited while the hub certificate was untrusted:\n%s", tailLines(a.logText(), 10))
	}
	if n := countRows(t, spoke, `SELECT count(*) FROM hs_outbox`); n == 0 {
		t.Fatal("spoke outbox is empty: captured rows were not kept while the agent could not reach the hub")
	}

	// Restart the agent: it reads the new CA file, reconnects and drains the outbox.
	a.stop(t)
	a.start(t, "agent-B")
	waitFor(t, 60*time.Second, "agent hello with the new CA file", func() (bool, string) {
		return lastSeen(t, hubPool, "store1").After(beforeFail), tailLines(a.logText(), 8)
	})
	waitFor(t, 60*time.Second, "the kept rows to reach the hub", func() (bool, string) {
		sn, ss := saleDigest(t, spoke)
		hn, hs := saleDigest(t, hubPool)
		return sn == 2 && hn == 2 && ss == hs, fmt.Sprintf("spoke %d rows, hub %d rows", sn, hn)
	})
	a.stop(t)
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
