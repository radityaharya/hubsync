//go:build integration

package tlscheck

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"

	"hubsync/internal/testutil"
)

func mTLSClient(t *testing.T, serverRoot *authority, cert *bundle) *http.Client {
	t.Helper()
	cfg := &tls.Config{RootCAs: x509Pool(serverRoot), MinVersion: tls.VersionTLS12}
	if cert != nil {
		cfg.Certificates = []tls.Certificate{cert.tlsCert(true)}
	}
	return &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true},
	}
}

func configRequest(t *testing.T, c *http.Client, hubURL, node, token string) (int, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, hubURL+"/v1/config?since=0", nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", node)
	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

func writeClientFiles(t *testing.T, dir, name string, b *bundle) (certFile, keyFile string) {
	t.Helper()
	return writeFile(t, dir, name+".crt", b.certPEM(false), 0o644),
		writeFile(t, dir, name+".key", b.keyPEM(t), 0o600)
}

func TestMTLS_HubRequiresClientCertAndBindsNode(t *testing.T) {
	hubPool, hubDSN := hubDB(t)
	tok1 := registerNode(t, hubPool, "store1")
	tok2 := registerNode(t, hubPool, "store2")
	dir := t.TempDir()
	serverRoot := newRoot(t, "server root")
	clientRoot := newRoot(t, "client root")
	otherRoot := newRoot(t, "other client root")
	clientCAFile := writeFile(t, dir, "client-ca.pem", clientRoot.certPEM(), 0o644)
	certFile, keyFile := writeBundle(t, dir, serverRoot.issue(t, leafSpec{}), true)
	h := newHubProc(t, dir, hubDSN, certFile, keyFile)
	h.clientCAFile = clientCAFile
	h.consolePort = freePort(t)
	h.start(t, "hub-mtls", true)

	// The operator console listener uses server TLS without agent mTLS.
	consoleClient := mTLSClient(t, serverRoot, nil)
	consoleResp, err := consoleClient.Get(fmt.Sprintf("https://127.0.0.1:%d/console/", h.consolePort))
	if err != nil {
		t.Fatalf("console GET over TLS without client cert: %v", err)
	}
	_ = consoleResp.Body.Close()
	if consoleResp.StatusCode != http.StatusOK {
		t.Errorf("console status without client cert = %d, want 200", consoleResp.StatusCode)
	}
	consoleClient.CloseIdleConnections()

	uri, err := url.Parse("spiffe://hubsync/nodes/store1")
	if err != nil {
		t.Fatal(err)
	}
	certCN1 := clientRoot.issue(t, leafSpec{cn: "store1", client: true})
	certDNS1 := clientRoot.issue(t, leafSpec{cn: "not-the-id", dns: []string{"store1"}, client: true})
	certURI1 := clientRoot.issue(t, leafSpec{cn: "not-the-id", uris: []*url.URL{uri}, client: true})
	certOtherCA := otherRoot.issue(t, leafSpec{cn: "store1", client: true})
	certStore2 := clientRoot.issue(t, leafSpec{cn: "store2", client: true})

	cases := []struct {
		name    string
		cert    *bundle
		node    string
		token   string
		wantErr bool
		want    int
	}{
		{"no client cert rejected at TLS", nil, "store1", tok1, true, 0},
		{"client cert from other CA rejected at TLS", certOtherCA, "store1", tok1, true, 0},
		{"CN store1 with store1 token accepted", certCN1, "store1", tok1, false, 0},
		{"DNS SAN store1 accepted", certDNS1, "store1", tok1, false, 0},
		{"URI SAN store1 accepted", certURI1, "store1", tok1, false, 0},
		{"CN store2 with store1 token rejected by binding", certStore2, "store1", tok1, false, http.StatusUnauthorized},
		{"CN store1 with store2 token rejected by binding", certCN1, "store2", tok2, false, http.StatusUnauthorized},
		{"CN store1 with wrong token rejected", certCN1, "store1", tok2, false, http.StatusUnauthorized},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := mTLSClient(t, serverRoot, tc.cert)
			defer c.CloseIdleConnections()
			status, err := configRequest(t, c, h.url(), tc.node, tc.token)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("request succeeded (status %d), want TLS handshake failure", status)
				}
				return
			}
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			if tc.want != 0 {
				if status != tc.want {
					t.Fatalf("status = %d, want %d", status, tc.want)
				}
				return
			}
			if status != http.StatusOK && status != http.StatusNotModified {
				t.Fatalf("status = %d, want 200 or 304", status)
			}
		})
	}
	logs := h.logText()
	if !strings.Contains(logs, "client certificate does not match node") {
		t.Errorf("missing client certificate mismatch audit log:\n%s", tailLines(logs, 20))
	}
	if strings.Contains(logs, tok1) || strings.Contains(logs, tok2) {
		t.Error("hub log leaked a bearer token")
	}
	h.stop(t)
}

func TestMTLS_AgentSIGHUPAndHubClientCAReload(t *testing.T) {
	hubPool, hubDSN := hubDB(t)
	tok := registerNode(t, hubPool, "store1")
	spoke := newSpokeDB(t, "store1")
	dir := t.TempDir()

	serverRoot := newRoot(t, "server root")
	serverCAFile := writeFile(t, dir, "ca.pem", serverRoot.certPEM(), 0o644)
	certFile, keyFile := writeBundle(t, dir, serverRoot.issue(t, leafSpec{}), true)
	clientRootA := newRoot(t, "client root A")
	clientCAFile := writeFile(t, dir, "client-ca.pem", clientRootA.certPEM(), 0o644)

	h := newHubProc(t, dir, hubDSN, certFile, keyFile)
	h.clientCAFile = clientCAFile
	h.start(t, "hub-mtls", true)

	certA := clientRootA.issue(t, leafSpec{cn: "store1", client: true})
	agentCertFile, agentKeyFile := writeClientFiles(t, dir, "agent-client", certA)
	a := &agentProc{
		dir: dir, nodeID: "store1", dsn: testutil.DSN(t, spoke), hubURL: h.url(),
		tokenFile: writeFile(t, dir, "token", []byte(tok+"\n"), 0o400), caFile: serverCAFile,
		clientCertFile: agentCertFile, clientKeyFile: agentKeyFile, adminPort: freePort(t),
	}
	a.start(t, "agent-mtls")
	waitFor(t, 60*time.Second, "agent mTLS hello", func() (bool, string) {
		return !lastSeen(t, hubPool, "store1").IsZero(), tailLines(a.logText(), 8)
	})

	// SIGHUP reloads the agent's client certificate/key; the agent stays up
	// and keeps syncing.
	renewed := clientRootA.issue(t, leafSpec{cn: "store1", client: true})
	writeClientFiles(t, dir, "agent-client", renewed)
	time.Sleep(300 * time.Millisecond)
	if !strings.Contains(a.logText(), "tls_client_cert reloaded") {
		// Not sent a signal yet: the file replacement alone changes nothing.
		if strings.Contains(a.logText(), "tls_client_cert reloaded") {
			t.Fatal("client cert reloaded without SIGHUP")
		}
	}
	if err := a.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "agent client cert reload log", func() (bool, string) {
		return strings.Contains(a.logText(), "tls_client_cert reloaded"), tailLines(a.logText(), 8)
	})
	before := lastSeen(t, hubPool, "store1")
	waitFor(t, 60*time.Second, "agent hello after SIGHUP", func() (bool, string) {
		return lastSeen(t, hubPool, "store1").After(before), tailLines(a.logText(), 8)
	})
	a.stop(t)

	// Hub client CA reload on SIGHUP: root B is refused before, accepted
	// after, and root A is then refused.
	clientRootB := newRoot(t, "client root B")
	certB := clientRootB.issue(t, leafSpec{cn: "store1", client: true})
	writeFile(t, dir, "client-ca.pem", clientRootB.certPEM(), 0o644)
	time.Sleep(300 * time.Millisecond)
	cB := mTLSClient(t, serverRoot, certB)
	if _, err := configRequest(t, cB, h.url(), "store1", tok); err == nil {
		t.Fatal("root B client cert accepted before SIGHUP/reload")
	}
	if status, err := configRequest(t, mTLSClient(t, serverRoot, renewed), h.url(), "store1", tok); err != nil || (status != 200 && status != 304) {
		t.Fatalf("root A cert before reload: status=%d err=%v", status, err)
	}
	if err := h.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "hub client CA reload log", func() (bool, string) {
		return strings.Contains(h.logText(), "TLS client CA reloaded"), tailLines(h.logText(), 8)
	})
	if status, err := configRequest(t, cB, h.url(), "store1", tok); err != nil || (status != 200 && status != 304) {
		t.Fatalf("root B cert after reload: status=%d err=%v", status, err)
	}
	if _, err := configRequest(t, mTLSClient(t, serverRoot, renewed), h.url(), "store1", tok); err == nil {
		t.Fatal("root A cert accepted after client CA reload")
	}

	// A bad client CA file is refused with ERROR; root B keeps serving.
	writeFile(t, dir, "client-ca.pem", []byte("not a certificate\n"), 0o644)
	if err := h.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "hub client CA reload refused log", func() (bool, string) {
		return strings.Contains(h.logText(), "TLS client CA reload refused"), tailLines(h.logText(), 8)
	})
	mustContain(t, "hub log after bad client CA reload", h.logText(), "level=ERROR", "no certificates found")
	if status, err := configRequest(t, cB, h.url(), "store1", tok); err != nil || (status != 200 && status != 304) {
		t.Fatalf("root B cert after refused reload: status=%d err=%v", status, err)
	}
	if ok, err := h.exited(); ok {
		t.Fatalf("hub exited after bad client CA reload: %v", err)
	}
	h.stop(t)
}
