package hub

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	crand "crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func selfSignedTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), crand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "hub-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(crand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	return &tls.Config{Certificates: []tls.Certificate{{
		Certificate: [][]byte{der},
		PrivateKey:  key,
	}}}
}

func TestHub_HealthzNoDB(t *testing.T) {
	// A Server with no database pool must still answer /healthz.
	s := &Server{
		nodeID: "hub",
		log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		lookup: fakeLookup{},
	}
	h := s.buildHandler()

	for _, path := range []string{"/healthz"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d, want 200", path, rec.Code)
		}
		if rec.Body.String() != "ok" {
			t.Fatalf("%s body = %q, want %q", path, rec.Body.String(), "ok")
		}
	}
}

func TestHub_ReadyzNoPool(t *testing.T) {
	s := &Server{
		nodeID: "hub",
		log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		lookup: fakeLookup{},
	}
	h := s.buildHandler()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if want := `{"error":{"code":"unavailable","message":"unavailable"}}`; rec.Body.String() != want {
		t.Fatalf("body = %q, want %q", rec.Body.String(), want)
	}
}

func TestHub_RunServesBothAndShutsDown(t *testing.T) {
	s := &Server{
		nodeID:   "hub",
		log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		lookup:   fakeLookup{},
		registry: prometheus.NewRegistry(),
	}
	s.handler = s.buildHandler()
	s.admin = s.buildAdminHandler()

	pub, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen public: %v", err)
	}
	adm, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		pub.Close()
		t.Fatalf("listen admin: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- s.Run(ctx, pub, adm, nil) }()

	client := &http.Client{Timeout: 2 * time.Second}
	for _, addr := range []string{pub.Addr().String(), adm.Addr().String()} {
		var resp *http.Response
		deadline := time.Now().Add(5 * time.Second)
		for {
			resp, err = client.Get("http://" + addr + "/healthz")
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("GET %s/healthz: %v", addr, err)
			}
			time.Sleep(10 * time.Millisecond)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s/healthz status = %d, want 200", addr, resp.StatusCode)
		}
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Run returned %v, want nil", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not return after context cancellation")
	}
}

func TestHub_AdminPlaintextWithTLS(t *testing.T) {
	s := &Server{
		nodeID:   "hub",
		log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		lookup:   fakeLookup{},
		registry: prometheus.NewRegistry(),
	}
	s.handler = s.buildHandler()
	s.admin = s.buildAdminHandler()

	pub, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen public: %v", err)
	}
	adm, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		pub.Close()
		t.Fatalf("listen admin: %v", err)
	}

	tlsConf := selfSignedTLSConfig(t)
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- s.Run(ctx, pub, adm, tlsConf) }()
	t.Cleanup(cancel)

	// Public listener answers HTTPS.
	tlsClient := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
	}
	waitForStatus(t, tlsClient, "https://"+pub.Addr().String()+"/healthz", http.StatusOK)

	// Admin listener answers plain HTTP /metrics.
	plainClient := &http.Client{Timeout: 2 * time.Second}
	waitForStatus(t, plainClient, "http://"+adm.Addr().String()+"/metrics", http.StatusOK)

	// A plaintext request to the public listener must not be served as HTTP 200.
	resp, err := plainClient.Get("http://" + pub.Addr().String() + "/healthz")
	if err == nil {
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			t.Fatalf("public listener served plaintext HTTP 200 with TLS configured")
		}
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Run returned %v, want nil", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not return after context cancellation")
	}
}

func waitForStatus(t *testing.T, client *http.Client, url string, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	var lastErr error
	for {
		resp, err := client.Get(url)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == want {
				return
			}
			lastErr = &httpStatusError{url: url, status: resp.StatusCode}
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			t.Fatalf("GET %s: %v", url, lastErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type httpStatusError struct {
	url    string
	status int
}

func (e *httpStatusError) Error() string {
	return e.url + ": unexpected status " + http.StatusText(e.status)
}

func TestHub_RunForceClosesAfterGrace(t *testing.T) {
	entered := make(chan struct{})
	returned := make(chan struct{})
	s := &Server{
		nodeID:        "hub",
		log:           slog.New(slog.NewTextHandler(io.Discard, nil)),
		lookup:        fakeLookup{},
		registry:      prometheus.NewRegistry(),
		shutdownGrace: 100 * time.Millisecond,
	}
	s.handler = http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
		close(returned)
	})
	s.admin = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	pub, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen public: %v", err)
	}
	adm, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		pub.Close()
		t.Fatalf("listen admin: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- s.Run(ctx, pub, adm, nil) }()
	t.Cleanup(cancel)

	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		client := &http.Client{Timeout: 5 * time.Second}
		resp, err := client.Get("http://" + pub.Addr().String() + "/block")
		if err == nil {
			_ = resp.Body.Close()
		}
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("blocking handler was not reached")
	}

	cancel()
	select {
	case err := <-errCh:
		_ = err // forced shutdown may return an error; this test only checks that Run returns
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after the grace period")
	}

	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("blocking handler still running after Run returned")
	}
	select {
	case <-reqDone:
	case <-time.After(2 * time.Second):
		t.Fatal("client request did not finish after Run returned")
	}
}

func TestHub_MaxHeaderBytes(t *testing.T) {
	s := &Server{
		nodeID:   "hub",
		log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		lookup:   fakeLookup{},
		registry: prometheus.NewRegistry(),
	}
	s.handler = s.buildHandler()
	s.admin = s.buildAdminHandler()

	pub, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen public: %v", err)
	}
	adm, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		pub.Close()
		t.Fatalf("listen admin: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- s.Run(ctx, pub, adm, nil) }()
	t.Cleanup(cancel)

	client := &http.Client{Timeout: 2 * time.Second}
	waitForStatus(t, client, "http://"+pub.Addr().String()+"/healthz", http.StatusOK)
	waitForStatus(t, client, "http://"+adm.Addr().String()+"/metrics", http.StatusOK)

	big := strings.Repeat("a", 128<<10)
	for _, url := range []string{
		"http://" + pub.Addr().String() + "/healthz",
		"http://" + adm.Addr().String() + "/metrics",
	} {
		req, err := http.NewRequest(http.MethodGet, url, nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Header.Set("X-Big", big)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("GET %s with oversized header: %v", url, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
			t.Fatalf("GET %s with oversized header status = %d, want 431", url, resp.StatusCode)
		}
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Run returned %v, want nil", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not return after context cancellation")
	}
}

func TestHub_TLSMinVersion(t *testing.T) {
	if c := tlsConfigFor(&tls.Config{}); c.MinVersion != tls.VersionTLS12 {
		t.Fatalf("MinVersion = %x, want TLS 1.2", c.MinVersion)
	}
	if c := tlsConfigFor(&tls.Config{MinVersion: tls.VersionTLS13}); c.MinVersion != tls.VersionTLS13 {
		t.Fatalf("MinVersion = %x, want TLS 1.3 preserved", c.MinVersion)
	}
	if c := tlsConfigFor(nil); c != nil {
		t.Fatalf("nil tls config should stay nil")
	}
}
