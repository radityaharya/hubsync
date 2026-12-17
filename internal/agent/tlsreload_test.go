package agent

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

type safeBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *safeBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *safeBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// selfSigned makes a self-signed server certificate for 127.0.0.1.
func selfSigned(t *testing.T, serial int64) (tls.Certificate, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: "ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key},
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func tlsServer(t *testing.T, cert tls.Certificate) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") }))
	srv.EnableHTTP2 = true
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func get(t *testing.T, c *http.Client, url string) error {
	t.Helper()
	resp, err := c.Get(url)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

func TestTTLS5_CAReloader_SwapsPoolForNewConnections(t *testing.T) {
	certA, pemA := selfSigned(t, 1)
	certB, pemB := selfSigned(t, 2)
	srvA, srvB := tlsServer(t, certA), tlsServer(t, certB)
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, pemA, 0o600); err != nil {
		t.Fatal(err)
	}
	buf := &safeBuf{}
	client, rl, err := NewHTTPClientReloadable(caFile, slog.New(slog.NewTextHandler(buf, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()

	if err := get(t, client, srvA.URL); err != nil {
		t.Fatalf("A with CA A: %v", err)
	}
	err = get(t, client, srvB.URL)
	if err == nil || !strings.Contains(err.Error(), "signed by unknown authority") {
		t.Fatalf("B with CA A: err = %v, want unknown authority", err)
	}

	// Replace the file with A+B: reload makes B trusted, A keeps working over
	// a fresh handshake (the idle connection was closed).
	if err := os.WriteFile(caFile, append(append([]byte{}, pemA...), pemB...), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := rl.Reload(); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if err := get(t, client, srvB.URL); err != nil {
		t.Fatalf("B after reload: %v", err)
	}
	if err := get(t, client, srvA.URL); err != nil {
		t.Fatalf("A after reload: %v", err)
	}
	if !strings.Contains(buf.String(), "tls_ca_file reloaded") {
		t.Errorf("no INFO line for the reload:\n%s", buf.String())
	}

	// Dropping A from the file removes trust for A on new connections.
	if err := os.WriteFile(caFile, pemB, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := rl.Reload(); err != nil {
		t.Fatal(err)
	}
	err = get(t, client, srvA.URL)
	if err == nil || !strings.Contains(err.Error(), "signed by unknown authority") {
		t.Fatalf("A after dropping CA A: err = %v, want unknown authority", err)
	}
}

func TestTTLS5_CAReloader_RefusesBadFileKeepsOldPool(t *testing.T) {
	cert, pemA := selfSigned(t, 1)
	srv := tlsServer(t, cert)
	tests := []struct {
		name    string
		content []byte // nil = remove the file
		want    string
	}{
		{"not PEM", []byte("garbage"), "no certificates found"},
		{"empty", []byte{}, "no certificates found"},
		{"missing", nil, "no such file or directory"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			caFile := filepath.Join(t.TempDir(), "ca.pem")
			if err := os.WriteFile(caFile, pemA, 0o600); err != nil {
				t.Fatal(err)
			}
			buf := &safeBuf{}
			client, rl, err := NewHTTPClientReloadable(caFile, slog.New(slog.NewTextHandler(buf, nil)))
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseIdleConnections()
			if tc.content == nil {
				_ = os.Remove(caFile)
			} else if err := os.WriteFile(caFile, tc.content, 0o600); err != nil {
				t.Fatal(err)
			}
			err = rl.Reload()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Reload err = %v, want %q", err, tc.want)
			}
			if !strings.Contains(buf.String(), "level=ERROR") || !strings.Contains(buf.String(), tc.want) {
				t.Errorf("want an ERROR log naming the cause:\n%s", buf.String())
			}
			client.CloseIdleConnections()
			if err := get(t, client, srv.URL); err != nil {
				t.Fatalf("the old pool must still trust the server: %v", err)
			}
		})
	}
}

func TestTTLS5_CAReloader_NoCAFileIsANoOp(t *testing.T) {
	buf := &safeBuf{}
	client, rl, err := NewHTTPClientReloadable("", slog.New(slog.NewTextHandler(buf, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	if err := rl.Reload(); err != nil {
		t.Fatalf("Reload with no CA file: %v", err)
	}
}

func TestTTLS5_CAReloader_KeepsHTTP2AndRedirectRefusal(t *testing.T) {
	cert, pemA := selfSigned(t, 1)
	srv := tlsServer(t, cert)
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, pemA, 0o600); err != nil {
		t.Fatal(err)
	}
	client, _, err := NewHTTPClientReloadable(caFile, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.ProtoMajor != 2 {
		t.Errorf("proto = %s, want HTTP/2 (negotiated through the reloadable dialer)", resp.Proto)
	}
	if client.CheckRedirect == nil {
		t.Fatal("CheckRedirect is nil: the https->http refusal is gone")
	}
	req, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1/x", nil)
	via, _ := http.NewRequest(http.MethodGet, "https://127.0.0.1/x", nil)
	if err := client.CheckRedirect(req, []*http.Request{via}); err == nil {
		t.Error("redirect https -> http was allowed")
	}
}

func TestTTLS5_CAReloader_ReloadOnSignal(t *testing.T) {
	_, pemA := selfSigned(t, 1)
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, pemA, 0o600); err != nil {
		t.Fatal(err)
	}
	buf := &safeBuf{}
	client, rl, err := NewHTTPClientReloadable(caFile, slog.New(slog.NewTextHandler(buf, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	sigs := make(chan os.Signal)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); rl.ReloadOnSignal(ctx, sigs) }()
	sigs <- syscall.SIGHUP
	sigs <- syscall.SIGHUP // accepted only after the first reload returned
	cancel()
	<-done
	if n := strings.Count(buf.String(), "tls_ca_file reloaded"); n < 1 {
		t.Errorf("reload not logged:\n%s", buf.String())
	}
}
