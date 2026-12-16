package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
)

type spaStubAuth struct{}

func (spaStubAuth) Login(context.Context, http.ResponseWriter, *http.Request, dto.LoginRequest) error {
	return dto.ErrUnauthorized
}
func (spaStubAuth) Logout(http.ResponseWriter, *http.Request) {}
func (spaStubAuth) Require(next http.Handler) http.Handler    { return next }
func (spaStubAuth) Current(*http.Request) (string, bool, bool) {
	return "", false, false
}
func (spaStubAuth) ChangeCredentials(context.Context, http.ResponseWriter, *http.Request, dto.CredentialsRequest) error {
	return dto.ErrUnauthorized
}

func TestConsoleWire_SPARootAnswersWhenNotBuilt(t *testing.T) {
	h := newConsoleHandler(nil, nil, spaStubAuth{}, slog.New(slog.NewTextHandler(io.Discard, nil)), clock.Real{})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/console/", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /console/ status = %d, want 200 (body=%q)", rec.Code, rec.Body.String())
	}
	if !consoleRootBody(rec.Body.String()) {
		t.Errorf("GET /console/ body = %q, want the not-built page or the built SPA shell", rec.Body.String())
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("GET /console/ Cache-Control = %q, want no-store", got)
	}
	if got := rec.Header().Get("Content-Security-Policy"); got == "" {
		t.Error("GET /console/ missing Content-Security-Policy")
	}
}

// consoleRootBody reports whether body is a console root page: the built-in
// "not built" page (no web build embedded) or the built SPA shell (after
// `make web`). Tests must pass in both states.
func consoleRootBody(body string) bool {
	return strings.Contains(body, "Hubsync console is not built") || strings.Contains(body, `id="root"`)
}
