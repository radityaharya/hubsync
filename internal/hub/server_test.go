package hub

import (
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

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
