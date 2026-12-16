package console_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"hubsync/internal/clock"
	"hubsync/internal/console"
	"hubsync/internal/console/dto"
)

const wantCSP = "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'"

// ---- fakes ---------------------------------------------------------------

type fakeReader struct {
	err         error
	calls       []string
	spokeQ      dto.SpokeQuery
	conflictQ   dto.ConflictQuery
	lastRange   dto.Range
	overviewFn  func(context.Context, dto.Range) (dto.Overview, error)
	spokesFn    func(context.Context, dto.SpokeQuery) (dto.SpokesPage, error)
	conflictsFn func(context.Context, dto.ConflictQuery) (dto.ConflictsPage, error)
}

func (f *fakeReader) rec(name string) { f.calls = append(f.calls, name) }
func (f *fakeReader) called(name string) bool {
	for _, c := range f.calls {
		if c == name {
			return true
		}
	}
	return false
}

func (f *fakeReader) Overview(ctx context.Context, r dto.Range) (dto.Overview, error) {
	f.rec("Overview")
	f.lastRange = r
	if f.overviewFn != nil {
		return f.overviewFn(ctx, r)
	}
	return dto.Overview{GeneratedAt: time.Unix(0, 0).UTC(), Range: r}, f.err
}

func (f *fakeReader) Performance(_ context.Context, r dto.Range) (dto.Performance, error) {
	f.rec("Performance")
	f.lastRange = r
	return dto.Performance{Range: r}, f.err
}

func (f *fakeReader) Spokes(ctx context.Context, q dto.SpokeQuery) (dto.SpokesPage, error) {
	f.rec("Spokes")
	f.spokeQ = q
	if f.spokesFn != nil {
		return f.spokesFn(ctx, q)
	}
	return dto.SpokesPage{}, f.err
}

func (f *fakeReader) SpokeDetail(_ context.Context, _ string) (dto.SpokeDetail, error) {
	f.rec("SpokeDetail")
	return dto.SpokeDetail{}, f.err
}

func (f *fakeReader) Errors(_ context.Context) (dto.ErrorsPage, error) {
	f.rec("Errors")
	return dto.ErrorsPage{}, f.err
}

func (f *fakeReader) Conflicts(ctx context.Context, q dto.ConflictQuery) (dto.ConflictsPage, error) {
	f.rec("Conflicts")
	f.conflictQ = q
	if f.conflictsFn != nil {
		return f.conflictsFn(ctx, q)
	}
	return dto.ConflictsPage{}, f.err
}

func (f *fakeReader) Config(_ context.Context) (dto.ConfigState, error) {
	f.rec("Config")
	return dto.ConfigState{}, f.err
}

func (f *fakeReader) Settings(_ context.Context) (dto.SettingsView, error) {
	f.rec("Settings")
	return dto.SettingsView{}, f.err
}

func (f *fakeReader) Build(_ context.Context) (dto.Build, error) {
	f.rec("Build")
	return dto.Build{Version: "test"}, f.err
}

func (f *fakeReader) Health(_ context.Context) dto.Health {
	f.rec("Health")
	return dto.Health{Hub: "ok", Database: "ok"}
}

type fakeWriter struct {
	err          error
	calls        []string
	actor        string
	spokeID      string
	batchID      string
	publicURL    string
	confirm      bool
	newReq       dto.NewSpokeRequest
	planReq      dto.PlanRequest
	createResult dto.NewSpokeResult
	rotateResult dto.RotateResult
	planResult   dto.PlanResult
}

func (f *fakeWriter) rec(name string) { f.calls = append(f.calls, name) }
func (f *fakeWriter) called(name string) bool {
	for _, c := range f.calls {
		if c == name {
			return true
		}
	}
	return false
}

func (f *fakeWriter) CreateSpoke(_ context.Context, actor string, req dto.NewSpokeRequest, publicURL string) (dto.NewSpokeResult, error) {
	f.rec("CreateSpoke")
	f.actor, f.newReq, f.publicURL = actor, req, publicURL
	return f.createResult, f.err
}

func (f *fakeWriter) PauseSpoke(_ context.Context, actor, id string) error {
	f.rec("PauseSpoke")
	f.actor, f.spokeID = actor, id
	return f.err
}

func (f *fakeWriter) ResumeSpoke(_ context.Context, actor, id string) error {
	f.rec("ResumeSpoke")
	f.actor, f.spokeID = actor, id
	return f.err
}

func (f *fakeWriter) ReloadSpoke(_ context.Context, actor, id string) error {
	f.rec("ReloadSpoke")
	f.actor, f.spokeID = actor, id
	return f.err
}

func (f *fakeWriter) RotateToken(_ context.Context, actor, id string) (dto.RotateResult, error) {
	f.rec("RotateToken")
	f.actor, f.spokeID = actor, id
	return f.rotateResult, f.err
}

func (f *fakeWriter) RemoveSpoke(_ context.Context, actor, id string, confirm bool) error {
	f.rec("RemoveSpoke")
	f.actor, f.spokeID, f.confirm = actor, id, confirm
	return f.err
}

func (f *fakeWriter) RetryBatch(_ context.Context, actor, batchID string) error {
	f.rec("RetryBatch")
	f.actor, f.batchID = actor, batchID
	return f.err
}

func (f *fakeWriter) SkipBatch(_ context.Context, actor, batchID string, confirm bool) error {
	f.rec("SkipBatch")
	f.actor, f.batchID, f.confirm = actor, batchID, confirm
	return f.err
}

func (f *fakeWriter) PlanConfig(_ context.Context, req dto.PlanRequest) (dto.PlanResult, error) {
	f.rec("PlanConfig")
	f.planReq = req
	return f.planResult, f.err
}

func (f *fakeWriter) ApplyConfig(_ context.Context, actor string, req dto.PlanRequest) (dto.PlanResult, error) {
	f.rec("ApplyConfig")
	f.actor, f.planReq = actor, req
	return f.planResult, f.err
}

type fakeAuth struct {
	allow        bool
	user         string
	mustChange   bool
	retryAfter   time.Duration
	errLogin     error
	errCred      error
	loginReq     dto.LoginRequest
	credReq      dto.CredentialsRequest
	logoutCalls  int
	requireCalls int
	enforceCSRF  bool
	csrfRejects  int
}

func (a *fakeAuth) Login(_ context.Context, _ http.ResponseWriter, _ *http.Request, req dto.LoginRequest) error {
	a.loginReq = req
	return a.errLogin
}

func (a *fakeAuth) Logout(_ http.ResponseWriter, _ *http.Request) { a.logoutCalls++ }

func (a *fakeAuth) Require(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a.requireCalls++
		if !a.allow {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if a.enforceCSRF && r.Method != http.MethodGet && r.Method != http.MethodHead && r.Header.Get("X-Hubsync-Console") != "1" {
			a.csrfRejects++
			w.WriteHeader(http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *fakeAuth) Current(_ *http.Request) (string, bool, bool) {
	return a.user, a.mustChange, a.allow
}

func (a *fakeAuth) ChangeCredentials(_ context.Context, _ http.ResponseWriter, _ *http.Request, req dto.CredentialsRequest) error {
	a.credReq = req
	return a.errCred
}

func (a *fakeAuth) RetryAfter(_ *http.Request) time.Duration { return a.retryAfter }

// ---- fixture -------------------------------------------------------------

type fixture struct {
	reader *fakeReader
	writer *fakeWriter
	auth   *fakeAuth
	buf    *bytes.Buffer
	h      http.Handler
}

func newFixture(t *testing.T, opts console.Options) *fixture {
	t.Helper()
	r := &fakeReader{}
	w := &fakeWriter{}
	a := &fakeAuth{allow: true, user: "admin"}
	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, nil))
	d := console.Deps{
		Reader: r,
		Writer: w,
		Auth:   a,
		Log:    log,
		Clock:  &clock.Fake{T: time.Unix(1700000000, 0).UTC()},
	}
	return &fixture{reader: r, writer: w, auth: a, buf: &buf, h: console.New(d, opts)}
}

// do sends a request the way the SPA does: state-changing methods carry the
// CSRF header. doRaw sends exactly what the caller gives it.
func (f *fixture) do(method, target, body string) *httptest.ResponseRecorder {
	return f.doRaw(method, target, body, func(r *http.Request) {
		if method != http.MethodGet && method != http.MethodHead {
			r.Header.Set("X-Hubsync-Console", "1")
		}
	})
}

func (f *fixture) doRaw(method, target, body string, mutate func(*http.Request)) *httptest.ResponseRecorder {
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, rd)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if mutate != nil {
		mutate(req)
	}
	rec := httptest.NewRecorder()
	f.h.ServeHTTP(rec, req)
	return rec
}

func decodeError(t *testing.T, rec *httptest.ResponseRecorder) dto.ErrorBody {
	t.Helper()
	var body dto.ErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("error body is not valid JSON (%d): %q: %v", rec.Code, rec.Body.String(), err)
	}
	return body
}

func assertSecurityHeaders(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	if got := rec.Header().Get("Content-Security-Policy"); got != wantCSP {
		t.Errorf("Content-Security-Policy = %q, want %q", got, wantCSP)
	}
	if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("X-Content-Type-Options = %q, want nosniff", got)
	}
	if got := rec.Header().Get("Referrer-Policy"); got != "no-referrer" {
		t.Errorf("Referrer-Policy = %q, want no-referrer", got)
	}
}

// ---- endpoint table ------------------------------------------------------

type endpoint struct {
	name         string
	method       string
	path         string
	body         string
	wantStatus   int
	requiresAuth bool
	needsWriter  bool
}

var endpoints = []endpoint{
	{"login", http.MethodPost, "/console/api/login", `{"username":"u","password":"p"}`, http.StatusNoContent, false, false},
	{"logout", http.MethodPost, "/console/api/logout", "", http.StatusNoContent, true, false},
	{"me", http.MethodGet, "/console/api/me", "", http.StatusOK, true, false},
	{"credentials", http.MethodPost, "/console/api/credentials", `{"current_password":"old","new_password":"newpassword123"}`, http.StatusNoContent, true, false},
	{"overview", http.MethodGet, "/console/api/overview", "", http.StatusOK, true, false},
	{"performance", http.MethodGet, "/console/api/performance", "", http.StatusOK, true, false},
	{"spokes list", http.MethodGet, "/console/api/spokes", "", http.StatusOK, true, false},
	{"spokes create", http.MethodPost, "/console/api/spokes", `{"id":"store1","zone":"z"}`, http.StatusCreated, true, true},
	{"spoke detail", http.MethodGet, "/console/api/spokes/store1", "", http.StatusOK, true, false},
	{"spoke pause", http.MethodPost, "/console/api/spokes/store1/pause", "", http.StatusNoContent, true, true},
	{"spoke resume", http.MethodPost, "/console/api/spokes/store1/resume", "", http.StatusNoContent, true, true},
	{"spoke reload", http.MethodPost, "/console/api/spokes/store1/reload", "", http.StatusNoContent, true, true},
	{"spoke rotate", http.MethodPost, "/console/api/spokes/store1/rotate-token", "", http.StatusOK, true, true},
	{"spoke delete", http.MethodDelete, "/console/api/spokes/store1?confirm=1", "", http.StatusNoContent, true, true},
	{"batch retry", http.MethodPost, "/console/api/batches/b1/retry", "", http.StatusNoContent, true, true},
	{"batch skip", http.MethodPost, "/console/api/batches/b1/skip", `{"confirm":true}`, http.StatusNoContent, true, true},
	{"errors", http.MethodGet, "/console/api/errors", "", http.StatusOK, true, false},
	{"conflicts", http.MethodGet, "/console/api/conflicts", "", http.StatusOK, true, false},
	{"config", http.MethodGet, "/console/api/config", "", http.StatusOK, true, false},
	{"config plan", http.MethodPost, "/console/api/config/plan", `{"yaml":"version: 1"}`, http.StatusOK, true, true},
	{"config apply", http.MethodPost, "/console/api/config/apply", `{"yaml":"version: 1","confirm":true}`, http.StatusOK, true, true},
	{"settings", http.MethodGet, "/console/api/settings", "", http.StatusOK, true, false},
}

// TestConsole_AllRoutes_Success checks every endpoint in the contract table
// answers with its status, JSON content type where it has a body, no-store and
// security headers.
func TestConsole_AllRoutes_Success(t *testing.T) {
	for _, ep := range endpoints {
		t.Run(ep.name, func(t *testing.T) {
			f := newFixture(t, console.Options{})
			rec := f.do(ep.method, ep.path, ep.body)
			if rec.Code != ep.wantStatus {
				t.Fatalf("%s %s: status = %d, want %d (body %q)", ep.method, ep.path, rec.Code, ep.wantStatus, rec.Body.String())
			}
			assertSecurityHeaders(t, rec)
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control = %q, want no-store", got)
			}
			if ep.wantStatus != http.StatusNoContent {
				if got := rec.Header().Get("Content-Type"); got != "application/json" {
					t.Errorf("Content-Type = %q, want application/json", got)
				}
				if !json.Valid(rec.Body.Bytes()) {
					t.Errorf("body is not valid JSON: %q", rec.Body.String())
				}
			}
		})
	}
}

// TestConsole_HandlerPropagatesArguments checks the handlers pass the actor,
// ids, confirm flags and request bodies through to the dto interfaces.
func TestConsole_HandlerPropagatesArguments(t *testing.T) {
	t.Run("create spoke uses actor and public url", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		f.writer.createResult = dto.NewSpokeResult{ID: "store1", Token: "tok"}
		rec := f.do(http.MethodPost, "https://hub.example/console/api/spokes", `{"id":"store1","zone":"east","tags":["a"]}`)
		if rec.Code != http.StatusCreated {
			t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
		}
		if f.writer.actor != "admin" || f.writer.newReq.ID != "store1" || f.writer.newReq.Zone != "east" {
			t.Errorf("writer got actor=%q req=%+v", f.writer.actor, f.writer.newReq)
		}
		if f.writer.publicURL != "https://hub.example" {
			t.Errorf("publicURL = %q, want https://hub.example", f.writer.publicURL)
		}
		var got dto.NewSpokeResult
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || got.Token != "tok" {
			t.Errorf("response = %q, err %v", rec.Body.String(), err)
		}
	})
	t.Run("delete spoke passes confirm=1", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		rec := f.do(http.MethodDelete, "/console/api/spokes/store1?confirm=1", "")
		if rec.Code != http.StatusNoContent {
			t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
		}
		if f.writer.actor != "admin" || f.writer.spokeID != "store1" || !f.writer.confirm {
			t.Errorf("writer got actor=%q id=%q confirm=%v", f.writer.actor, f.writer.spokeID, f.writer.confirm)
		}
	})
	t.Run("skip batch passes confirm", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		rec := f.do(http.MethodPost, "/console/api/batches/b1/skip", `{"confirm":true}`)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
		}
		if f.writer.batchID != "b1" || !f.writer.confirm {
			t.Errorf("writer got batch=%q confirm=%v", f.writer.batchID, f.writer.confirm)
		}
	})
	t.Run("me uses current user build and health", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		f.auth.user = "alice"
		f.auth.mustChange = true
		rec := f.do(http.MethodGet, "/console/api/me", "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
		}
		var me dto.Me
		if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
			t.Fatalf("decode me: %v", err)
		}
		if me.Username != "alice" || !me.MustChange || me.Build.Version != "test" || me.Health.Hub != "ok" {
			t.Errorf("me = %+v", me)
		}
	})
}

// TestConsole_AuthRequiredEverywhereExceptLogin walks the endpoint table and
// asserts that every route except /login goes through Auth.Require. Adding a
// route outside Require fails this test.
func TestConsole_AuthRequiredEverywhereExceptLogin(t *testing.T) {
	for _, ep := range endpoints {
		t.Run(ep.name, func(t *testing.T) {
			f := newFixture(t, console.Options{})
			f.auth.allow = false
			rec := f.do(ep.method, ep.path, ep.body)
			if !ep.requiresAuth {
				if rec.Code != ep.wantStatus {
					t.Fatalf("login without session: status = %d, want %d", rec.Code, ep.wantStatus)
				}
				if f.auth.requireCalls != 0 {
					t.Errorf("login must not go through Require, calls = %d", f.auth.requireCalls)
				}
				return
			}
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("without session: status = %d, want 401", rec.Code)
			}
			if f.auth.requireCalls != 1 {
				t.Errorf("Require calls = %d, want 1", f.auth.requireCalls)
			}
			if len(f.reader.calls) != 0 || len(f.writer.calls) != 0 {
				t.Errorf("reader/writer must not be called when unauthenticated: %v %v", f.reader.calls, f.writer.calls)
			}
		})
	}
}

// TestConsole_RequireWrapsMutatingRoutesLikeReads asserts mutating routes call
// Auth.Require the same way reads do (the CSRF check lives in Auth.Require).
func TestConsole_RequireWrapsMutatingRoutesLikeReads(t *testing.T) {
	for _, ep := range endpoints {
		if ep.requiresAuth == false || (ep.method == http.MethodGet || ep.method == http.MethodHead) {
			continue
		}
		t.Run(ep.name, func(t *testing.T) {
			f := newFixture(t, console.Options{})
			f.auth.enforceCSRF = true
			rec := f.doRaw(ep.method, ep.path, ep.body, nil)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("mutating route without CSRF header: status = %d, want 403 from Require", rec.Code)
			}
			if f.auth.csrfRejects != 1 {
				t.Errorf("Require CSRF rejections = %d, want 1", f.auth.csrfRejects)
			}
		})
	}
}

// TestConsole_MethodNotAllowed asserts wrong methods on API paths answer 405
// with a JSON ErrorBody.
func TestConsole_MethodNotAllowed(t *testing.T) {
	cases := []struct{ method, path string }{
		{http.MethodGet, "/console/api/login"},
		{http.MethodPut, "/console/api/overview"},
		{http.MethodPatch, "/console/api/spokes/store1"},
		{http.MethodPatch, "/console/api/config/plan"},
		{http.MethodPatch, "/console/api/batches/b1/retry"},
	}
	for _, tc := range cases {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			f := newFixture(t, console.Options{})
			rec := f.do(tc.method, tc.path, "")
			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("status = %d, want 405 (body %q)", rec.Code, rec.Body.String())
			}
			body := decodeError(t, rec)
			if body.Error.Code != "bad_request" || body.Error.Message == "" {
				t.Errorf("error = %+v", body.Error)
			}
			assertSecurityHeaders(t, rec)
			if got := rec.Header().Get("Content-Type"); got != "application/json" {
				t.Errorf("Content-Type = %q", got)
			}
		})
	}
}

func TestConsole_UnknownAPIPathIsJSON404(t *testing.T) {
	f := newFixture(t, console.Options{})
	rec := f.do(http.MethodGet, "/console/api/nope", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
	body := decodeError(t, rec)
	if body.Error.Code != "not_found" {
		t.Errorf("code = %q, want not_found", body.Error.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q", got)
	}
}

// TestConsole_SentinelErrorMapping table-tests the one error mapping function.
func TestConsole_SentinelErrorMapping(t *testing.T) {
	cases := []struct {
		name       string
		setup      func(f *fixture)
		method     string
		path       string
		body       string
		wantStatus int
		wantCode   string
		wantMsg    string
		wantRetry  string
	}{
		{"not found", func(f *fixture) { f.reader.err = dto.ErrNotFound }, http.MethodGet, "/console/api/overview", "", 404, "not_found", "not found", ""},
		{"invalid", func(f *fixture) { f.reader.err = dto.ErrInvalid }, http.MethodGet, "/console/api/overview", "", 400, "bad_request", "invalid input", ""},
		{"conflict", func(f *fixture) { f.reader.err = dto.ErrConflict }, http.MethodGet, "/console/api/overview", "", 409, "conflict", "conflict", ""},
		{"confirm", func(f *fixture) { f.reader.err = dto.ErrConfirm }, http.MethodGet, "/console/api/overview", "", 409, "conflict", "confirm", ""},
		{"unauthorized", func(f *fixture) { f.reader.err = dto.ErrUnauthorized }, http.MethodGet, "/console/api/overview", "", 401, "unauthorized", "unauthorized", ""},
		{"throttled reader", func(f *fixture) {
			f.reader.err = dto.ErrThrottled
			f.auth.retryAfter = 9 * time.Second
		}, http.MethodGet, "/console/api/overview", "", 429, "busy", "too many attempts", "9"},
		{"throttled login", func(f *fixture) {
			f.auth.errLogin = dto.ErrThrottled
			f.auth.retryAfter = 7 * time.Second
		}, http.MethodPost, "/console/api/login", `{"username":"u","password":"p"}`, 429, "busy", "too many attempts", "7"},
		{"login unauthorized", func(f *fixture) { f.auth.errLogin = dto.ErrUnauthorized }, http.MethodPost, "/console/api/login", `{"username":"u","password":"p"}`, 401, "unauthorized", "unauthorized", ""},
		{"writer not found", func(f *fixture) { f.writer.err = dto.ErrNotFound }, http.MethodPost, "/console/api/spokes/store1/pause", "", 404, "not_found", "not found", ""},
		{"writer confirm", func(f *fixture) { f.writer.err = dto.ErrConfirm }, http.MethodPost, "/console/api/batches/b1/skip", `{"confirm":false}`, 409, "conflict", "confirm", ""},
		{"credentials invalid", func(f *fixture) { f.auth.errCred = dto.ErrInvalid }, http.MethodPost, "/console/api/credentials", `{"current_password":"a","new_password":"b"}`, 400, "bad_request", "invalid input", ""},
		{"generic reader", func(f *fixture) { f.reader.err = errors.New("secret reader detail") }, http.MethodGet, "/console/api/overview", "", 500, "internal", "internal error", ""},
		{"generic writer", func(f *fixture) { f.writer.err = errors.New("secret writer detail") }, http.MethodPost, "/console/api/spokes", `{"id":"s1"}`, 500, "internal", "internal error", ""},
		{"generic auth", func(f *fixture) { f.auth.errLogin = errors.New("secret auth detail") }, http.MethodPost, "/console/api/login", `{"username":"u","password":"p"}`, 500, "internal", "internal error", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, console.Options{})
			tc.setup(f)
			rec := f.do(tc.method, tc.path, tc.body)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body %q)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			body := decodeError(t, rec)
			if body.Error.Code != tc.wantCode {
				t.Errorf("code = %q, want %q", body.Error.Code, tc.wantCode)
			}
			if body.Error.Message != tc.wantMsg {
				t.Errorf("message = %q, want %q", body.Error.Message, tc.wantMsg)
			}
			if got := rec.Header().Get("Retry-After"); got != tc.wantRetry {
				t.Errorf("Retry-After = %q, want %q", got, tc.wantRetry)
			}
			if tc.wantStatus == 500 {
				if strings.Contains(rec.Body.String(), "secret") {
					t.Errorf("500 body leaked the error: %q", rec.Body.String())
				}
				if !strings.Contains(f.buf.String(), "request_id") || !strings.Contains(f.buf.String(), "secret") {
					t.Errorf("500 log missing request_id or error: %s", f.buf.String())
				}
			}
			assertSecurityHeaders(t, rec)
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control = %q, want no-store", got)
			}
		})
	}
}

// TestConsole_EveryRouteMapsGenericErrorToInternal sets a generic error on the
// reader, writer and auth and asserts every endpoint answers 500 internal.
func TestConsole_EveryRouteMapsGenericErrorToInternal(t *testing.T) {
	for _, ep := range endpoints {
		if ep.name == "logout" {
			continue
		}
		t.Run(ep.name, func(t *testing.T) {
			f := newFixture(t, console.Options{})
			boom := errors.New("boom secret detail")
			f.reader.err = boom
			f.writer.err = boom
			f.auth.errLogin = boom
			f.auth.errCred = boom
			rec := f.do(ep.method, ep.path, ep.body)
			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("status = %d, want 500 (body %q)", rec.Code, rec.Body.String())
			}
			body := decodeError(t, rec)
			if body.Error.Code != "internal" || body.Error.Message != "internal error" {
				t.Errorf("error = %+v", body.Error)
			}
			if strings.Contains(rec.Body.String(), "boom") {
				t.Errorf("body leaked the error: %q", rec.Body.String())
			}
			assertSecurityHeaders(t, rec)
		})
	}
}

func TestConsole_DecodeJSONStrict(t *testing.T) {
	t.Run("unknown field", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		rec := f.do(http.MethodPost, "/console/api/login", `{"username":"u","password":"p","extra":1}`)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
		body := decodeError(t, rec)
		if body.Error.Code != "bad_request" || !strings.Contains(body.Error.Message, "unknown field") {
			t.Errorf("error = %+v", body.Error)
		}
		if f.auth.loginReq != (dto.LoginRequest{}) {
			t.Errorf("Auth.Login was called with %+v", f.auth.loginReq)
		}
	})
	t.Run("malformed json", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		rec := f.do(http.MethodPost, "/console/api/login", `{`)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
		body := decodeError(t, rec)
		if body.Error.Code != "bad_request" || body.Error.Message == "" {
			t.Errorf("error = %+v", body.Error)
		}
	})
	t.Run("trailing json", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		rec := f.do(http.MethodPost, "/console/api/login", `{"username":"u","password":"p"} {}`)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})
	t.Run("required body missing", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		rec := f.do(http.MethodPost, "/console/api/spokes", "")
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
		body := decodeError(t, rec)
		if body.Error.Code != "bad_request" || body.Error.Message == "" {
			t.Errorf("error = %+v", body.Error)
		}
	})
	t.Run("optional body missing is allowed", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		rec := f.do(http.MethodPost, "/console/api/spokes/store1/pause", "")
		if rec.Code != http.StatusNoContent {
			t.Fatalf("status = %d, want 204 (body %q)", rec.Code, rec.Body.String())
		}
	})
	t.Run("optional body unknown field rejected", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		rec := f.do(http.MethodPost, "/console/api/spokes/store1/pause", `{"bogus":true}`)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})
	t.Run("body too large", func(t *testing.T) {
		f := newFixture(t, console.Options{MaxBody: 16})
		rec := f.do(http.MethodPost, "/console/api/login", `{"username":"user","password":"longpassword"}`)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 (body %q)", rec.Code, rec.Body.String())
		}
		body := decodeError(t, rec)
		if body.Error.Code != "bad_request" || !strings.Contains(body.Error.Message, "too large") {
			t.Errorf("error = %+v", body.Error)
		}
	})
}

// TestConsole_NaNIsNeverEmitted asserts a NaN or Inf from the Reader is never
// written as invalid JSON: the answer is a 500 internal ErrorBody.
func TestConsole_NaNIsNeverEmitted(t *testing.T) {
	cases := []struct {
		name string
		val  float64
	}{
		{"nan", math.NaN()},
		{"pos inf", math.Inf(1)},
		{"neg inf", math.Inf(-1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, console.Options{})
			f.reader.overviewFn = func(_ context.Context, r dto.Range) (dto.Overview, error) {
				return dto.Overview{Range: r, Tiles: dto.Tiles{WorstBehindSecond: tc.val}}, nil
			}
			rec := f.do(http.MethodGet, "/console/api/overview", "")
			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("status = %d, want 500 (body %q)", rec.Code, rec.Body.String())
			}
			if !json.Valid(rec.Body.Bytes()) {
				t.Fatalf("body is not valid JSON: %q", rec.Body.String())
			}
			body := decodeError(t, rec)
			if body.Error.Code != "internal" || body.Error.Message != "internal error" {
				t.Errorf("error = %+v", body.Error)
			}
		})
	}
}

func TestConsole_QueryParsing(t *testing.T) {
	t.Run("range default and valid", func(t *testing.T) {
		for _, tc := range []struct {
			query string
			want  dto.Range
		}{
			{"", dto.Range24h},
			{"?range=1h", dto.Range1h},
			{"?range=6h", dto.Range6h},
			{"?range=24h", dto.Range24h},
			{"?range=7d", dto.Range7d},
		} {
			f := newFixture(t, console.Options{})
			rec := f.do(http.MethodGet, "/console/api/overview"+tc.query, "")
			if rec.Code != http.StatusOK {
				t.Fatalf("%q: status = %d", tc.query, rec.Code)
			}
			if f.reader.lastRange != tc.want {
				t.Errorf("%q: range = %q, want %q", tc.query, f.reader.lastRange, tc.want)
			}
		}
	})
	t.Run("range invalid on overview performance conflicts", func(t *testing.T) {
		for _, path := range []string{
			"/console/api/overview?range=2h",
			"/console/api/performance?range=30d",
			"/console/api/conflicts?range=bad",
		} {
			f := newFixture(t, console.Options{})
			rec := f.do(http.MethodGet, path, "")
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s: status = %d, want 400", path, rec.Code)
			}
			body := decodeError(t, rec)
			if body.Error.Code != "bad_request" {
				t.Errorf("%s: code = %q", path, body.Error.Code)
			}
		}
	})
	t.Run("spokes defaults", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		rec := f.do(http.MethodGet, "/console/api/spokes", "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d", rec.Code)
		}
		want := dto.SpokeQuery{Filter: "all", Limit: 50, Offset: 0}
		if f.reader.spokeQ != want {
			t.Errorf("query = %+v, want %+v", f.reader.spokeQ, want)
		}
	})
	t.Run("spokes filters and clamping", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		rec := f.do(http.MethodGet, "/console/api/spokes?filter=failing&q=store&zone=east&limit=9999&offset=-3", "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d (body %q)", rec.Code, rec.Body.String())
		}
		want := dto.SpokeQuery{Filter: "failing", Search: "store", Zone: "east", Limit: 500, Offset: 0}
		if f.reader.spokeQ != want {
			t.Errorf("query = %+v, want %+v", f.reader.spokeQ, want)
		}
	})
	t.Run("spokes bad values", func(t *testing.T) {
		for _, path := range []string{
			"/console/api/spokes?limit=abc",
			"/console/api/spokes?offset=abc",
			"/console/api/spokes?filter=bogus",
		} {
			f := newFixture(t, console.Options{})
			rec := f.do(http.MethodGet, path, "")
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s: status = %d, want 400", path, rec.Code)
			}
		}
	})
	t.Run("conflicts filters and clamping", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		rec := f.do(http.MethodGet, "/console/api/conflicts?table=public.items&origin=store1&limit=999&before=42&range=7d", "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d (body %q)", rec.Code, rec.Body.String())
		}
		want := dto.ConflictQuery{Table: "public.items", Origin: "store1", Limit: 200, Before: 42, Range: dto.Range7d}
		if f.reader.conflictQ != want {
			t.Errorf("query = %+v, want %+v", f.reader.conflictQ, want)
		}
	})
	t.Run("conflicts defaults", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		rec := f.do(http.MethodGet, "/console/api/conflicts", "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d", rec.Code)
		}
		want := dto.ConflictQuery{Limit: 50, Range: dto.Range24h}
		if f.reader.conflictQ != want {
			t.Errorf("query = %+v, want %+v", f.reader.conflictQ, want)
		}
	})
	t.Run("conflicts bad values", func(t *testing.T) {
		for _, path := range []string{
			"/console/api/conflicts?limit=abc",
			"/console/api/conflicts?before=abc",
		} {
			f := newFixture(t, console.Options{})
			rec := f.do(http.MethodGet, path, "")
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s: status = %d, want 400", path, rec.Code)
			}
		}
	})
}

func TestConsole_RequestLogging(t *testing.T) {
	t.Run("logs method path status duration user without query", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		rec := f.do(http.MethodGet, "/console/api/overview?range=1h", "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d", rec.Code)
		}
		lines := strings.Split(strings.TrimSpace(f.buf.String()), "\n")
		if len(lines) == 0 || lines[0] == "" {
			t.Fatal("no log line written")
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(lines[len(lines)-1]), &entry); err != nil {
			t.Fatalf("log line is not JSON: %v: %q", err, lines[len(lines)-1])
		}
		if entry["method"] != "GET" || entry["path"] != "/console/api/overview" {
			t.Errorf("method/path = %v %v", entry["method"], entry["path"])
		}
		if entry["status"] != float64(200) {
			t.Errorf("status = %v", entry["status"])
		}
		if _, ok := entry["duration"]; !ok {
			t.Errorf("missing duration in %v", entry)
		}
		if entry["user"] != "admin" {
			t.Errorf("user = %v, want admin", entry["user"])
		}
		if strings.Contains(f.buf.String(), "range=1h") {
			t.Errorf("log leaked query values: %s", f.buf.String())
		}
	})
	t.Run("login never logs query or body secrets", func(t *testing.T) {
		f := newFixture(t, console.Options{})
		rec := f.do(http.MethodPost, "/console/api/login?password=querysecret", `{"username":"u","password":"bodysecret"}`)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("status = %d", rec.Code)
		}
		logs := f.buf.String()
		for _, secret := range []string{"querysecret", "bodysecret"} {
			if strings.Contains(logs, secret) {
				t.Errorf("log contains %q: %s", secret, logs)
			}
		}
		if !strings.Contains(logs, `"path":"/console/api/login"`) {
			t.Errorf("login path missing from log: %s", logs)
		}
	})
}

// ---- SPA and security headers --------------------------------------------

func spaAssets() fs.FS {
	return fstest.MapFS{
		"index.html":         &fstest.MapFile{Data: []byte("<html>index page</html>")},
		"assets/app-1a2b.js": &fstest.MapFile{Data: []byte("console.log('app')")},
		"favicon.svg":        &fstest.MapFile{Data: []byte("<svg></svg>")},
	}
}

func TestConsole_SPAServing(t *testing.T) {
	t.Run("root serves index with no-store", func(t *testing.T) {
		f := newFixture(t, console.Options{Assets: spaAssets()})
		rec := f.do(http.MethodGet, "/console/", "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d", rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "index page") {
			t.Errorf("body = %q", rec.Body.String())
		}
		if got := rec.Header().Get("Content-Type"); !strings.Contains(got, "text/html") {
			t.Errorf("Content-Type = %q", got)
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("Cache-Control = %q, want no-store", got)
		}
		assertSecurityHeaders(t, rec)
	})
	t.Run("unknown path falls back to index for client routing", func(t *testing.T) {
		f := newFixture(t, console.Options{Assets: spaAssets()})
		rec := f.do(http.MethodGet, "/console/spokes/store1", "")
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "index page") {
			t.Fatalf("status = %d body = %q", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("Cache-Control = %q, want no-store", got)
		}
	})
	t.Run("assets get immutable cache", func(t *testing.T) {
		f := newFixture(t, console.Options{Assets: spaAssets()})
		rec := f.do(http.MethodGet, "/console/assets/app-1a2b.js", "")
		if rec.Code != http.StatusOK || rec.Body.String() != "console.log('app')" {
			t.Fatalf("status = %d body = %q", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Cache-Control"); got != "public, max-age=31536000, immutable" {
			t.Errorf("Cache-Control = %q", got)
		}
		if got := rec.Header().Get("Content-Type"); !strings.Contains(got, "javascript") {
			t.Errorf("Content-Type = %q", got)
		}
		assertSecurityHeaders(t, rec)
	})
	t.Run("directory never listed", func(t *testing.T) {
		f := newFixture(t, console.Options{Assets: spaAssets()})
		rec := f.do(http.MethodGet, "/console/assets/", "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d", rec.Code)
		}
		if strings.Contains(rec.Body.String(), "app-1a2b") || strings.Contains(rec.Body.String(), "console.log") {
			t.Errorf("directory listing leaked: %q", rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "index page") {
			t.Errorf("expected index fallback, got %q", rec.Body.String())
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("Cache-Control = %q, want no-store", got)
		}
	})
	t.Run("HEAD works for index and asset", func(t *testing.T) {
		f := newFixture(t, console.Options{Assets: spaAssets()})
		for _, path := range []string{"/console/", "/console/assets/app-1a2b.js"} {
			rec := f.do(http.MethodHead, path, "")
			if rec.Code != http.StatusOK {
				t.Fatalf("%s: status = %d", path, rec.Code)
			}
			if rec.Body.Len() != 0 {
				t.Errorf("%s: HEAD returned a body %q", path, rec.Body.String())
			}
		}
	})
	t.Run("prefix without slash redirects", func(t *testing.T) {
		f := newFixture(t, console.Options{Assets: spaAssets()})
		rec := f.do(http.MethodGet, "/console", "")
		if rec.Code < 300 || rec.Code >= 400 {
			t.Fatalf("status = %d, want redirect", rec.Code)
		}
		if loc := rec.Header().Get("Location"); loc != "/console/" {
			t.Errorf("Location = %q, want /console/", loc)
		}
		assertSecurityHeaders(t, rec)
	})
	t.Run("custom prefix", func(t *testing.T) {
		f := newFixture(t, console.Options{Prefix: "/admin/console", Assets: spaAssets()})
		rec := f.do(http.MethodGet, "/admin/console", "")
		if rec.Code < 300 || rec.Code >= 400 || rec.Header().Get("Location") != "/admin/console/" {
			t.Fatalf("redirect status=%d loc=%q", rec.Code, rec.Header().Get("Location"))
		}
		rec = f.do(http.MethodGet, "/admin/console/", "")
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "index page") {
			t.Fatalf("status=%d body=%q", rec.Code, rec.Body.String())
		}
	})
}

func TestConsole_BuiltinPageWhenNotBuilt(t *testing.T) {
	f := newFixture(t, console.Options{Assets: fstest.MapFS{}})
	for _, path := range []string{"/console/", "/console/spokes/store1"} {
		rec := f.do(http.MethodGet, path, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: status = %d, want 200", path, rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "Hubsync console is not built. Run scripts/build-web.sh") {
			t.Errorf("%s: body = %q", path, rec.Body.String())
		}
		if got := rec.Header().Get("Content-Type"); !strings.Contains(got, "text/html") {
			t.Errorf("%s: Content-Type = %q", path, got)
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("%s: Cache-Control = %q, want no-store", path, got)
		}
		assertSecurityHeaders(t, rec)
	}
	rec := f.do(http.MethodHead, "/console/", "")
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Errorf("HEAD status=%d body=%q", rec.Code, rec.Body.String())
	}
}

func TestConsole_PathTraversalIsImpossible(t *testing.T) {
	root := t.TempDir()
	dist := filepath.Join(root, "dist")
	if err := os.MkdirAll(dist, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dist, "index.html"), []byte("<html>index page</html>"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "secret.txt"), []byte("TOPSECRET"), 0o644); err != nil {
		t.Fatal(err)
	}
	f := newFixture(t, console.Options{Assets: os.DirFS(dist)})
	for _, path := range []string{
		"/console/..%2fsecret.txt",
		"/console/../../secret.txt",
		"/console/assets/..%2f..%2fsecret.txt",
		"/console/%2e%2e%2f%2e%2e%2fsecret.txt",
	} {
		rec := f.do(http.MethodGet, path, "")
		if strings.Contains(rec.Body.String(), "TOPSECRET") {
			t.Errorf("%s: traversal returned the secret: %q", path, rec.Body.String())
		}
	}
}

func TestConsole_SecurityHeadersOnEveryResponse(t *testing.T) {
	cases := []struct {
		name       string
		assets     fs.FS
		setup      func(f *fixture)
		method     string
		path       string
		wantStatus int
	}{
		{"api success", spaAssets(), nil, http.MethodGet, "/console/api/overview", http.StatusOK},
		{"api error", spaAssets(), func(f *fixture) { f.reader.err = dto.ErrNotFound }, http.MethodGet, "/console/api/overview", http.StatusNotFound},
		{"spa index", spaAssets(), nil, http.MethodGet, "/console/", http.StatusOK},
		{"spa asset", spaAssets(), nil, http.MethodGet, "/console/assets/app-1a2b.js", http.StatusOK},
		{"builtin", fstest.MapFS{}, nil, http.MethodGet, "/console/", http.StatusOK},
		{"redirect", spaAssets(), nil, http.MethodGet, "/console", http.StatusMovedPermanently},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, console.Options{Assets: tc.assets})
			if tc.setup != nil {
				tc.setup(f)
			}
			rec := f.do(tc.method, tc.path, "")
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tc.wantStatus)
			}
			assertSecurityHeaders(t, rec)
		})
	}
}

// TestConsole_ThrottledRetryAfterEndToEnd exercises the optional RetryAfter
// interface on the Auth through login.
func TestConsole_ThrottledRetryAfterEndToEnd(t *testing.T) {
	f := newFixture(t, console.Options{})
	f.auth.errLogin = dto.ErrThrottled
	f.auth.retryAfter = 1500 * time.Millisecond
	rec := f.do(http.MethodPost, "/console/api/login", `{"username":"u","password":"p"}`)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got != "2" {
		t.Errorf("Retry-After = %q, want 2 (ceil of 1.5s)", got)
	}
	body := decodeError(t, rec)
	if body.Error.Code != "busy" {
		t.Errorf("code = %q, want busy", body.Error.Code)
	}
}
