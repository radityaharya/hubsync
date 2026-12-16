package hub

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func quietServer(extra http.Handler) *Server {
	return &Server{
		nodeID:     "hub",
		log:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		lookup:     fakeLookup{},
		registry:   prometheus.NewRegistry(),
		adminExtra: extra,
	}
}

func TestHub_AdminExtraMountsConsoleWithoutChangingAdminRoutes(t *testing.T) {
	extra := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Console-Path", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "console")
	})
	s := quietServer(extra)
	h := s.buildAdminHandler()

	tests := []struct {
		name     string
		method   string
		path     string
		want     int
		wantLoc  string
		wantBody string
	}{
		{name: "healthz unchanged", method: http.MethodGet, path: "/healthz", want: http.StatusOK, wantBody: "ok"},
		{name: "readyz unchanged", method: http.MethodGet, path: "/readyz", want: http.StatusServiceUnavailable},
		{name: "metrics unchanged", method: http.MethodGet, path: "/metrics", want: http.StatusOK},
		{name: "root redirects to console", method: http.MethodGet, path: "/", want: http.StatusFound, wantLoc: "/console/"},
		{name: "console root mounted", method: http.MethodGet, path: "/console/", want: http.StatusOK, wantBody: "console"},
		{name: "console path not stripped", method: http.MethodGet, path: "/console/api/me", want: http.StatusOK, wantBody: "console"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(tc.method, tc.path, nil)
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("%s %s status = %d, want %d", tc.method, tc.path, rec.Code, tc.want)
			}
			if tc.wantLoc != "" && rec.Header().Get("Location") != tc.wantLoc {
				t.Errorf("%s %s Location = %q, want %q", tc.method, tc.path, rec.Header().Get("Location"), tc.wantLoc)
			}
			if tc.wantBody != "" && rec.Body.String() != tc.wantBody {
				t.Errorf("%s %s body = %q, want %q", tc.method, tc.path, rec.Body.String(), tc.wantBody)
			}
		})
	}
}

func TestHub_AdminWithoutConsoleHasNoRedirectOrConsoleMount(t *testing.T) {
	s := quietServer(nil)
	h := s.buildAdminHandler()
	tests := []struct {
		name   string
		method string
		path   string
		want   int
	}{
		{name: "healthz", method: http.MethodGet, path: "/healthz", want: http.StatusOK},
		{name: "readyz", method: http.MethodGet, path: "/readyz", want: http.StatusServiceUnavailable},
		{name: "metrics", method: http.MethodGet, path: "/metrics", want: http.StatusOK},
		{name: "root not redirected", method: http.MethodGet, path: "/", want: http.StatusNotFound},
		{name: "console not mounted", method: http.MethodGet, path: "/console/", want: http.StatusNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(tc.method, tc.path, nil)
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("%s %s status = %d, want %d", tc.method, tc.path, rec.Code, tc.want)
			}
			if tc.path == "/" && rec.Header().Get("Location") != "" {
				t.Errorf("root Location = %q, want empty", rec.Header().Get("Location"))
			}
		})
	}
}

func TestHub_PublicHandlerNeverServesConsole(t *testing.T) {
	extra := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "console")
	})
	s := quietServer(extra)
	// A minimal handler set, equivalent to New, must not mount the console on
	// the public router.
	s.handler = s.buildHandler()
	for _, path := range []string{"/console/", "/console/api/login", "/console/api/me"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		s.handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Errorf("public %s status = %d, want 404 (body=%q)", path, rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), "console") {
			t.Errorf("public %s served console content: %q", path, rec.Body.String())
		}
	}
	// The public /healthz is unchanged.
	rec := httptest.NewRecorder()
	s.handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("public /healthz status = %d, want 200", rec.Code)
	}
}

func TestHub_RunAdminExtraAndPublicSeparation(t *testing.T) {
	extra := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "console")
	})
	s := quietServer(extra)
	s.handler = s.buildHandler()
	s.admin = s.buildAdminHandler()

	pub, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen public: %v", err)
	}
	adm, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = pub.Close()
		t.Fatalf("listen admin: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- s.Run(ctx, pub, adm, nil) }()
	t.Cleanup(cancel)

	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	pubURL := "http://" + pub.Addr().String()
	admURL := "http://" + adm.Addr().String()

	waitForStatus(t, client, admURL+"/healthz", http.StatusOK)
	waitForStatus(t, client, admURL+"/console/", http.StatusOK)
	waitForStatus(t, client, admURL+"/metrics", http.StatusOK)
	waitForStatus(t, client, pubURL+"/console/", http.StatusNotFound)

	noRedirect := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := noRedirect.Get(admURL + "/")
	if err != nil {
		t.Fatalf("GET admin /: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Errorf("GET admin / status = %d, want 302", resp.StatusCode)
	}
	if loc := resp.Header.Get("Location"); loc != "/console/" {
		t.Errorf("GET admin / Location = %q, want /console/", loc)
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
