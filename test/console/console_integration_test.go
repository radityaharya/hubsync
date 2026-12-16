//go:build integration

package console_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"hubsync/internal/console"
	"hubsync/internal/console/dto"
)

type denyAuth struct{}

func (denyAuth) Login(context.Context, http.ResponseWriter, *http.Request, dto.LoginRequest) error {
	return dto.ErrUnauthorized
}
func (denyAuth) Logout(http.ResponseWriter, *http.Request) {}
func (denyAuth) Require(next http.Handler) http.Handler    { return next }
func (denyAuth) Current(*http.Request) (string, bool, bool) {
	return "", false, false
}
func (denyAuth) ChangeCredentials(context.Context, http.ResponseWriter, *http.Request, dto.CredentialsRequest) error {
	return dto.ErrUnauthorized
}

func TestConsoleWire_EmbeddedSPARootAndAPIEnvelope(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	h := console.New(console.Deps{Auth: denyAuth{}, Log: logger}, console.Options{})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/console/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /console/ status = %d, want 200", rec.Code)
	}
	if !consoleRootBody(rec.Body.String()) {
		t.Errorf("GET /console/ body = %q, want built-in fallback page", rec.Body.String())
	}
	if got := rec.Header().Get("Content-Security-Policy"); got == "" {
		t.Error("GET /console/ missing Content-Security-Policy")
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/console/api/me", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /console/api/me status = %d, want 401", rec.Code)
	}
	var body dto.ErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode ErrorBody %q: %v", rec.Body.String(), err)
	}
	if body.Error.Code != "unauthorized" {
		t.Errorf("unauthorized code = %q, want unauthorized", body.Error.Code)
	}
}

// consoleRootBody reports whether body is a console root page: the built-in
// "not built" page (no web build embedded) or the built SPA shell (after
// `make web`). Tests must pass in both states.
func consoleRootBody(body string) bool {
	return strings.Contains(body, "Hubsync console is not built") || strings.Contains(body, `id="root"`)
}
