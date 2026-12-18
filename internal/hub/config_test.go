package hub

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestHubConfig_SinceParsing(t *testing.T) {
	tests := []struct {
		name    string
		target  string
		want    int64
		wantErr bool
	}{
		{"absent", "/v1/config", 0, false},
		{"zero", "/v1/config?since=0", 0, false},
		{"seven", "/v1/config?since=7", 7, false},
		{"empty", "/v1/config?since=", 0, true},
		{"not a number", "/v1/config?since=abc", 0, true},
		{"negative", "/v1/config?since=-1", 0, true},
		{"float", "/v1/config?since=1.5", 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tt.target, nil)
			got, err := parseConfigSince(req)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("parseConfigSince succeeded: %d", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseConfigSince: %v", err)
			}
			if got != tt.want {
				t.Errorf("since = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestHubConfig_RequiresNodeContext(t *testing.T) {
	s := &Server{
		nodeID: "hub",
		log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		lookup: fakeLookup{},
	}
	h := s.buildHandler()
	// Auth middleware rejects missing credentials before the handler runs.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/config", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
}

func TestResolveLWWMaxFutureSkew(t *testing.T) {
	d := 5 * time.Minute
	if got, err := resolveLWWMaxFutureSkew(nil); err != nil || got != 5*time.Minute {
		t.Fatalf("nil = (%v, %v), want 5m", got, err)
	}
	if got, err := resolveLWWMaxFutureSkew(&d); err != nil || got != d {
		t.Fatalf("explicit = (%v, %v), want %v", got, err, d)
	}
	zero := time.Duration(0)
	if got, err := resolveLWWMaxFutureSkew(&zero); err != nil || got != 0 {
		t.Fatalf("zero = (%v, %v), want 0 disabled", got, err)
	}
	neg := -time.Second
	if _, err := resolveLWWMaxFutureSkew(&neg); err == nil || errors.Is(err, nil) {
		t.Fatal("negative skew accepted, want validation error")
	}
}
