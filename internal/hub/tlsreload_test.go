package hub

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
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// pair is a self-signed certificate and its key as PEM.
type pair struct {
	certPEM, keyPEM []byte
	serial          int64
}

func newPair(t *testing.T, serial int64, dns string) pair {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: dns},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(48 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{dns},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	kd, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pair{
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		keyPEM:  pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kd}),
		serial:  serial,
	}
}

func (p pair) write(t *testing.T, dir string) (certFile, keyFile string) {
	t.Helper()
	certFile, keyFile = filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certFile, p.certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, p.keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

func serialOf(t *testing.T, c *tls.Certificate) int64 {
	t.Helper()
	if c == nil {
		t.Fatal("GetCertificate returned nil")
	}
	leaf, err := x509.ParseCertificate(c.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	return leaf.SerialNumber.Int64()
}

func TestTTLS5_CertReloader_SwapsOnValidPair(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := newPair(t, 11, "old.example").write(t, dir)
	buf := &lockedBuf{}
	r, err := NewCertReloader(certFile, keyFile, slog.New(slog.NewTextHandler(buf, nil)))
	if err != nil {
		t.Fatal(err)
	}
	c, _ := r.GetCertificate(nil)
	if got := serialOf(t, c); got != 11 {
		t.Fatalf("serial = %d, want 11", got)
	}

	newPair(t, 22, "new.example").write(t, dir)
	if err := r.Reload(); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	c, _ = r.GetCertificate(nil)
	if got := serialOf(t, c); got != 22 {
		t.Fatalf("serial after reload = %d, want 22", got)
	}
	if r.Serial() != "16" {
		t.Errorf("Serial() = %s, want 16 (hex of 22)", r.Serial())
	}
	log := buf.String()
	for _, want := range []string{"level=INFO", "hub: TLS certificate reloaded", "serial=16", "not_after=", "new.example", "127.0.0.1"} {
		if !strings.Contains(log, want) {
			t.Errorf("log missing %q:\n%s", want, log)
		}
	}
}

func TestTTLS5_CertReloader_RefusesBadPairKeepsOld(t *testing.T) {
	good := newPair(t, 11, "old.example")
	other := newPair(t, 33, "other.example")

	tests := []struct {
		name     string
		mutate   func(t *testing.T, certFile, keyFile string)
		wantText string
	}{
		{"key of another certificate", func(t *testing.T, _, keyFile string) {
			if err := os.WriteFile(keyFile, other.keyPEM, 0o600); err != nil {
				t.Fatal(err)
			}
		}, "private key does not match public key"},
		{"certificate not PEM", func(t *testing.T, certFile, _ string) {
			if err := os.WriteFile(certFile, []byte("garbage"), 0o600); err != nil {
				t.Fatal(err)
			}
		}, "failed to find any PEM data in certificate input"},
		{"key not PEM", func(t *testing.T, _, keyFile string) {
			if err := os.WriteFile(keyFile, []byte("garbage"), 0o600); err != nil {
				t.Fatal(err)
			}
		}, "failed to find any PEM data in key input"},
		{"certificate file removed", func(t *testing.T, certFile, _ string) {
			if err := os.Remove(certFile); err != nil {
				t.Fatal(err)
			}
		}, "no such file or directory"},
		{"empty files", func(t *testing.T, certFile, keyFile string) {
			for _, f := range []string{certFile, keyFile} {
				if err := os.WriteFile(f, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
		}, "failed to find any PEM data"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			certFile, keyFile := good.write(t, dir)
			buf := &lockedBuf{}
			r, err := NewCertReloader(certFile, keyFile, slog.New(slog.NewTextHandler(buf, nil)))
			if err != nil {
				t.Fatal(err)
			}
			tc.mutate(t, certFile, keyFile)
			err = r.Reload()
			if err == nil || !strings.Contains(err.Error(), tc.wantText) {
				t.Fatalf("Reload err = %v, want it to contain %q", err, tc.wantText)
			}
			c, _ := r.GetCertificate(nil)
			if got := serialOf(t, c); got != 11 {
				t.Errorf("serial after refused reload = %d, want the old 11", got)
			}
			log := buf.String()
			if !strings.Contains(log, "level=ERROR") || !strings.Contains(log, tc.wantText) {
				t.Errorf("want an ERROR log naming %q:\n%s", tc.wantText, log)
			}
		})
	}
}

func TestTTLS5_CertReloader_NewFailsOnBadPair(t *testing.T) {
	dir := t.TempDir()
	if _, err := NewCertReloader(filepath.Join(dir, "a"), filepath.Join(dir, "b"), nil); err == nil {
		t.Fatal("NewCertReloader with missing files: want error")
	}
}

// A handshake started before and one started after the reload each see the
// certificate that was current when they began; the in-flight one is not cut.
func TestTTLS5_CertReloader_HandshakesAndExistingConnections(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := newPair(t, 11, "127.0.0.1").write(t, dir)
	r, err := NewCertReloader(certFile, keyFile, slog.New(slog.NewTextHandler(&lockedBuf{}, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", r.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = c.Close() }()
				buf := make([]byte, 4)
				for {
					n, err := c.Read(buf)
					if err != nil {
						return
					}
					_, _ = c.Write(buf[:n])
				}
			}()
		}
	}()
	dial := func() *tls.Conn {
		c, err := tls.Dial("tcp", ln.Addr().String(), &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12}) //nolint:gosec // test identifies the served certificate only
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	first := dial()
	defer func() { _ = first.Close() }()
	if got := first.ConnectionState().PeerCertificates[0].SerialNumber.Int64(); got != 11 {
		t.Fatalf("first serial = %d", got)
	}

	newPair(t, 22, "127.0.0.1").write(t, dir)
	if err := r.Reload(); err != nil {
		t.Fatal(err)
	}
	second := dial()
	defer func() { _ = second.Close() }()
	if got := second.ConnectionState().PeerCertificates[0].SerialNumber.Int64(); got != 22 {
		t.Errorf("second serial = %d, want 22", got)
	}
	// The old connection still works.
	if _, err := first.Write([]byte("ping")); err != nil {
		t.Fatalf("write on the old connection: %v", err)
	}
	out := make([]byte, 4)
	_ = first.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := first.Read(out); err != nil || string(out) != "ping" {
		t.Fatalf("old connection echo = %q, %v", out, err)
	}
}

func TestTTLS5_CertReloader_ReloadOnSignal(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := newPair(t, 11, "a.example").write(t, dir)
	r, err := NewCertReloader(certFile, keyFile, slog.New(slog.NewTextHandler(&lockedBuf{}, nil)))
	if err != nil {
		t.Fatal(err)
	}
	sigs := make(chan os.Signal)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.ReloadOnSignal(ctx, sigs) }()

	newPair(t, 22, "b.example").write(t, dir)
	sigs <- syscall.SIGHUP
	// A second signal is only accepted once the first reload finished.
	sigs <- syscall.SIGHUP
	if got := r.Serial(); got != "16" {
		t.Errorf("serial = %s, want 16", got)
	}
	cancel()
	<-done
}

func TestTTLS5_ClientCAReloader_ReloadSwapsAndRefusesBad(t *testing.T) {
	dir := t.TempDir()
	caFile := filepath.Join(dir, "client-ca.pem")
	a := newPair(t, 101, "ca-a")
	b := newPair(t, 102, "ca-b")
	if err := os.WriteFile(caFile, a.certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	buf := &lockedBuf{}
	r, err := NewClientCAReloader(caFile, slog.New(slog.NewTextHandler(buf, nil)))
	if err != nil {
		t.Fatal(err)
	}
	first := r.Pool()
	if err := os.WriteFile(caFile, b.certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := r.Reload(); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if r.Pool() == first {
		t.Error("Reload did not swap the client CA pool")
	}
	if !strings.Contains(buf.String(), "TLS client CA reloaded") {
		t.Errorf("reload not logged:\n%s", buf.String())
	}
	good := r.Pool()
	if err := os.WriteFile(caFile, []byte("garbage"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := r.Reload(); err == nil || !strings.Contains(err.Error(), "no certificates found") {
		t.Fatalf("bad Reload err = %v", err)
	}
	if r.Pool() != good {
		t.Error("refused reload changed the client CA pool")
	}
	if !strings.Contains(buf.String(), "level=ERROR") || !strings.Contains(buf.String(), "reload refused") {
		t.Errorf("refused reload not logged as ERROR:\n%s", buf.String())
	}
}
