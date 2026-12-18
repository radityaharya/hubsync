//go:build integration

// Package security_test holds black-box attack tests: they start the real
// console handler (real console/auth, real Postgres) and the real hub public
// handler and attack them over HTTP. docs/security.md lists every attack and
// the test that covers it.
package security_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/console"
	"hubsync/internal/console/auth"
	"hubsync/internal/console/dto"
	"hubsync/internal/testutil"
)

const (
	// fixturePassword is the plaintext of a precomputed PBKDF2 hash (600,000
	// iterations) so tests that are not about hashing do not pay for it.
	fixturePassword = "fixture-password-123"
	fixtureSaltHex  = "000102030405060708090a0b0c0d0e0f"
	fixtureHashHex  = "a98b64fcc7285143538de468da759c01b11b1ecbd1b638498a2adb932389a4b9"
	fixtureKeyHex   = "abababababababababababababababababababababababababababababababab"

	cookieName = "hubsync_console"
)

// ---- stub Reader / Writer ---------------------------------------------------

// stubReader answers every read with a zero value. The tests are about who may
// call the handlers, not about the data.
type stubReader struct{}

func (stubReader) Overview(context.Context, dto.Range) (dto.Overview, error) {
	return dto.Overview{}, nil
}
func (stubReader) Performance(context.Context, dto.Range) (dto.Performance, error) {
	return dto.Performance{}, nil
}
func (stubReader) Spokes(context.Context, dto.SpokeQuery) (dto.SpokesPage, error) {
	return dto.SpokesPage{}, nil
}
func (stubReader) SpokeDetail(context.Context, string) (dto.SpokeDetail, error) {
	return dto.SpokeDetail{}, nil
}
func (stubReader) Errors(context.Context) (dto.ErrorsPage, error) { return dto.ErrorsPage{}, nil }
func (stubReader) Conflicts(context.Context, dto.ConflictQuery) (dto.ConflictsPage, error) {
	return dto.ConflictsPage{}, nil
}
func (stubReader) Config(context.Context) (dto.ConfigState, error)    { return dto.ConfigState{}, nil }
func (stubReader) Settings(context.Context) (dto.SettingsView, error) { return dto.SettingsView{}, nil }
func (stubReader) Build(context.Context) (dto.Build, error)           { return dto.Build{}, nil }
func (stubReader) Health(context.Context) dto.Health                  { return dto.Health{} }

// stubWriter counts every state change that reached it.
type stubWriter struct {
	mu    sync.Mutex
	calls []string
}

func (w *stubWriter) rec(n string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls = append(w.calls, n)
	return nil
}

func (w *stubWriter) Calls() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.calls...)
}

func (w *stubWriter) CreateSpoke(context.Context, string, dto.NewSpokeRequest, string) (dto.NewSpokeResult, error) {
	return dto.NewSpokeResult{}, w.rec("CreateSpoke")
}
func (w *stubWriter) PauseSpoke(context.Context, string, string) error  { return w.rec("PauseSpoke") }
func (w *stubWriter) ResumeSpoke(context.Context, string, string) error { return w.rec("ResumeSpoke") }
func (w *stubWriter) ReloadSpoke(context.Context, string, string) error { return w.rec("ReloadSpoke") }
func (w *stubWriter) RotateToken(context.Context, string, string) (dto.RotateResult, error) {
	return dto.RotateResult{}, w.rec("RotateToken")
}
func (w *stubWriter) RemoveSpoke(context.Context, string, string, bool) error {
	return w.rec("RemoveSpoke")
}
func (w *stubWriter) RetryBatch(context.Context, string, string) error { return w.rec("RetryBatch") }
func (w *stubWriter) SkipBatch(context.Context, string, string, bool) error {
	return w.rec("SkipBatch")
}
func (w *stubWriter) PlanConfig(context.Context, dto.PlanRequest) (dto.PlanResult, error) {
	return dto.PlanResult{}, w.rec("PlanConfig")
}
func (w *stubWriter) ApplyConfig(context.Context, string, dto.PlanRequest) (dto.PlanResult, error) {
	return dto.PlanResult{}, w.rec("ApplyConfig")
}

// ---- console fixture --------------------------------------------------------

// lockedBuffer is a log sink safe for concurrent handlers.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func slogTo(w io.Writer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

type consoleEnv struct {
	t      *testing.T
	pool   *pgxpool.Pool
	auth   *auth.Auth
	h      http.Handler
	writer *stubWriter
	logs   *lockedBuffer
}

// newConsole builds the real console handler on a fresh migrated database with
// the fixture credentials seeded. initial=true sets the must-change flag.
func newConsole(t *testing.T, user string, initial bool) *consoleEnv {
	t.Helper()
	return newConsoleWithTrusted(t, user, initial, nil)
}

func newConsoleWithTrusted(t *testing.T, user string, initial bool, trusted []string) *consoleEnv {
	t.Helper()
	pool := testutil.NewMigratedDB(t, "hub")
	logs := &lockedBuffer{}
	log := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	a, err := auth.New(pool, auth.Options{Log: log, TrustedProxies: trusted})
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	seed := [][2]string{
		{"console_admin", "v1|" + user + "|" + fixtureSaltHex + "|600000|" + fixtureHashHex},
		{"console_session_key", fixtureKeyHex},
		{"console_session_epoch", "1"},
	}
	if initial {
		seed = append(seed, [2]string{"console_admin_initial", "1"})
	}
	for _, kv := range seed {
		if _, err := pool.Exec(context.Background(), `INSERT INTO hs_meta (key, value) VALUES ($1, $2)`, kv[0], kv[1]); err != nil {
			t.Fatalf("seed %s: %v", kv[0], err)
		}
	}
	w := &stubWriter{}
	h := console.New(console.Deps{Reader: stubReader{}, Writer: w, Auth: a, Log: log}, console.Options{})
	return &consoleEnv{t: t, pool: pool, auth: a, h: h, writer: w, logs: logs}
}

type reqOpts struct {
	remote  string
	cookie  string
	csrf    bool
	body    string
	headers map[string]string
	host    string
}

func (e *consoleEnv) do(method, target string, o reqOpts) *httptest.ResponseRecorder {
	e.t.Helper()
	var rd io.Reader
	if o.body != "" {
		rd = strings.NewReader(o.body)
	}
	req := httptest.NewRequest(method, target, rd)
	if o.remote == "" {
		o.remote = "203.0.113.10:4000"
	}
	req.RemoteAddr = o.remote
	if o.body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if o.cookie != "" {
		//nolint:gosec // G124: a request cookie; Secure/HttpOnly/SameSite are response attributes.
		req.AddCookie(&http.Cookie{Name: cookieName, Value: o.cookie})
	}
	if o.csrf {
		req.Header.Set("X-Hubsync-Console", "1")
	}
	for k, v := range o.headers {
		req.Header.Set(k, v)
	}
	if o.host != "" {
		req.Host = o.host
	}
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, req)
	return rec
}

func loginBody(user, pass string) string {
	//nolint:gosec // G117: the attack tests send canary passwords on purpose.
	b, _ := json.Marshal(dto.LoginRequest{Username: user, Password: pass})
	return string(b)
}

// login signs in over HTTP and returns the session cookie value.
func (e *consoleEnv) login(remote, user, pass string) string {
	e.t.Helper()
	rec := e.do(http.MethodPost, "/console/api/login", reqOpts{remote: remote, csrf: true, body: loginBody(user, pass)})
	if rec.Code != http.StatusNoContent {
		e.t.Fatalf("login %s from %s: status = %d body = %s", user, remote, rec.Code, rec.Body.String())
	}
	return cookieValue(e.t, rec)
}

func cookieValue(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	for _, c := range rec.Result().Cookies() {
		if c.Name == cookieName {
			return c.Value
		}
	}
	t.Fatalf("no %s cookie in response (headers %v)", cookieName, rec.Header())
	return ""
}

func errCode(t *testing.T, rec *httptest.ResponseRecorder) (code, msg string) {
	t.Helper()
	var b dto.ErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &b); err != nil {
		t.Fatalf("not an ErrorBody (status %d): %q", rec.Code, rec.Body.String())
	}
	return b.Error.Code, b.Error.Message
}

// concretePath fills chi parameters with harmless values.
func concretePath(pattern string) string {
	r := strings.NewReplacer("{id}", "store1", "{batch_id}", "b1")
	return r.Replace(pattern)
}

// apiRoutes returns every route of the console API read from the router.
func apiRoutes(t *testing.T) []console.Route {
	t.Helper()
	all, err := console.Routes(console.Options{})
	if err != nil {
		t.Fatalf("console.Routes: %v", err)
	}
	var out []console.Route
	for _, r := range all {
		if strings.HasPrefix(r.Pattern, "/console/api/") {
			out = append(out, r)
		}
	}
	if len(out) < 20 {
		t.Fatalf("console.Routes returned only %d API routes: %v", len(out), out)
	}
	return out
}
