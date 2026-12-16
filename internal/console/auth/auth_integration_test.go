//go:build integration

package auth

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/testutil"
)

const (
	testRemoteAddr = "203.0.113.10:4321"

	// fixturePassword is the plaintext of the fixed PBKDF2 fixture stored by
	// seedCredentials. Reusing a precomputed 600,000-iteration hash avoids
	// paying PBKDF2 in tests that are not about credential hashing.
	fixturePassword = "fixture-password-123"
	fixtureSaltHex  = "000102030405060708090a0b0c0d0e0f"
	fixtureHashHex  = "a98b64fcc7285143538de468da759c01b11b1ecbd1b638498a2adb932389a4b9"

	fixtureSessionKeyHex = "abababababababababababababababababababababababababababababababab"
)

func fixtureCredentials(username string) string {
	return "v1|" + username + "|" + fixtureSaltHex + "|600000|" + fixtureHashHex
}

func newTestClock() *clock.Fake {
	return &clock.Fake{T: time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)}
}

func testRand(seed byte) io.Reader {
	return bytes.NewReader(bytes.Repeat([]byte{seed}, 16384))
}

func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func newTestAuth(t *testing.T, pool *pgxpool.Pool, clk clock.Clock, seed byte, log *slog.Logger, secure func(*http.Request) bool) *Auth {
	t.Helper()
	a, err := New(pool, Options{Clock: clk, Rand: testRand(seed), Log: log, SecureCookie: secure})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a
}

func newTestAuthErr(pool *pgxpool.Pool, clk clock.Clock, seed byte) (*Auth, error) {
	return New(pool, Options{Clock: clk, Rand: testRand(seed), Log: silentLogger()})
}

func mustEnsure(t *testing.T, a *Auth) Created {
	t.Helper()
	c, err := a.EnsureCredentials(context.Background())
	if err != nil {
		t.Fatalf("EnsureCredentials: %v", err)
	}
	return c
}

// seedCredentials inserts the fixture credentials directly, bypassing PBKDF2.
func seedCredentials(t *testing.T, pool *pgxpool.Pool, username, epoch string, initial bool) {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `DELETE FROM hs_meta
		WHERE key IN ('console_admin', 'console_admin_initial', 'console_session_key', 'console_session_epoch')`); err != nil {
		t.Fatalf("seed cleanup: %v", err)
	}
	rows := [][2]string{
		{metaKeyAdmin, fixtureCredentials(username)},
		{metaKeySessionKey, fixtureSessionKeyHex},
		{metaKeyEpoch, epoch},
	}
	if initial {
		rows = append(rows, [2]string{metaKeyInitial, "1"})
	}
	for _, kv := range rows {
		if _, err := pool.Exec(ctx, `INSERT INTO hs_meta (key, value) VALUES ($1, $2)`, kv[0], kv[1]); err != nil {
			t.Fatalf("seed %s: %v", kv[0], err)
		}
	}
}

// directCookie signs a session cookie without running Login/PBKDF2.
func directCookie(t *testing.T, username, epoch string, exp time.Time, mustChange bool) string {
	t.Helper()
	key, err := hex.DecodeString(fixtureSessionKeyHex)
	if err != nil {
		t.Fatalf("fixture session key: %v", err)
	}
	value, err := signSession(key, sessionPayload{U: username, E: epoch, Exp: exp.Unix(), MC: mustChange})
	if err != nil {
		t.Fatalf("signSession: %v", err)
	}
	return value
}

func loginRequest(a *Auth, user, pass string) (*httptest.ResponseRecorder, error) {
	rec := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/console/api/login", nil)
	r.RemoteAddr = testRemoteAddr
	err := a.Login(context.Background(), rec, r, dto.LoginRequest{Username: user, Password: pass})
	return rec, err
}

func mustLoginCookie(t *testing.T, a *Auth, user, pass string) (*http.Cookie, string) {
	t.Helper()
	rec, err := loginRequest(a, user, pass)
	if err != nil {
		t.Fatalf("Login(%s): %v", user, err)
	}
	resp := rec.Result()
	defer func() { _ = resp.Body.Close() }()
	for _, c := range resp.Cookies() {
		if c.Name == sessionCookieName {
			return c, c.Value
		}
	}
	t.Fatalf("login response has no %s cookie: headers %v", sessionCookieName, resp.Header)
	return nil, ""
}

func cookieRequest(method, target, cookie string, csrf bool) *http.Request {
	r := httptest.NewRequest(method, target, nil)
	r.RemoteAddr = testRemoteAddr
	if cookie != "" {
		r.AddCookie(&http.Cookie{
			Name:     sessionCookieName,
			Value:    cookie,
			Path:     sessionCookiePath,
			HttpOnly: true,
			Secure:   true,
			SameSite: http.SameSiteStrictMode,
		})
	}
	if csrf {
		r.Header.Set("X-Hubsync-Console", "1")
	}
	return r
}

func serveRequire(a *Auth, r *http.Request) (rec *httptest.ResponseRecorder, user string, mustChange, ok bool) {
	rec = httptest.NewRecorder()
	h := a.Require(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, mustChange, ok = a.Current(r)
		w.WriteHeader(http.StatusOK)
	}))
	h.ServeHTTP(rec, r)
	return rec, user, mustChange, ok
}

func decodeErrorBody(t *testing.T, rec *httptest.ResponseRecorder) dto.ErrorBody {
	t.Helper()
	var body dto.ErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("error body is not JSON: %v (%q)", err, rec.Body.String())
	}
	return body
}

func changeRequest(a *Auth, cookie string, csrf bool, req dto.CredentialsRequest) (*httptest.ResponseRecorder, error) {
	rec := httptest.NewRecorder()
	var callErr error
	called := false
	h := a.Require(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		callErr = a.ChangeCredentials(r.Context(), w, r, req)
		if callErr == nil {
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	h.ServeHTTP(rec, cookieRequest(http.MethodPost, "/console/api/credentials", cookie, csrf))
	if !called {
		return rec, nil
	}
	return rec, callErr
}

func responseCookie(t *testing.T, rec *httptest.ResponseRecorder) *http.Cookie {
	t.Helper()
	resp := rec.Result()
	defer func() { _ = resp.Body.Close() }()
	for _, c := range resp.Cookies() {
		if c.Name == sessionCookieName {
			return c
		}
	}
	t.Fatalf("response has no %s cookie: headers %v", sessionCookieName, resp.Header)
	return nil
}

func metaValue(t *testing.T, pool *pgxpool.Pool, key string) (string, bool) {
	t.Helper()
	var v string
	err := pool.QueryRow(context.Background(), `SELECT value FROM hs_meta WHERE key = $1`, key).Scan(&v)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false
		}
		t.Fatalf("read hs_meta %s: %v", key, err)
	}
	return v, true
}

func mustMeta(t *testing.T, pool *pgxpool.Pool, key string) string {
	t.Helper()
	v, ok := metaValue(t, pool, key)
	if !ok {
		t.Fatalf("hs_meta key %s missing", key)
	}
	return v
}

func TestConsoleAuth_RequireAndInitialGate(t *testing.T) {
	t.Parallel()
	pool := testutil.NewMigratedDB(t, "hub")
	clk := newTestClock()
	a := newTestAuth(t, pool, clk, 7, silentLogger(), nil)

	created := mustEnsure(t, a)
	if !created.Created || created.Username != "admin" || len(created.Password) != passwordLength {
		t.Fatalf("EnsureCredentials = %+v, want created admin with 20 char password", created)
	}
	if again := mustEnsure(t, a); again.Created || again.Password != "" || again.Username != "" {
		t.Fatalf("second EnsureCredentials = %+v, want zero Created", again)
	}

	for _, tc := range []struct{ name, user, pass string }{
		{"wrong username", "nobody", created.Password},
		{"wrong password", "admin", "not-the-password"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec, err := loginRequest(a, tc.user, tc.pass)
			if !errors.Is(err, dto.ErrUnauthorized) {
				t.Fatalf("Login error = %v, want ErrUnauthorized", err)
			}
			if len(rec.Result().Cookies()) != 0 {
				t.Fatal("failed login set a cookie")
			}
		})
	}

	cookie, value := mustLoginCookie(t, a, "admin", created.Password)
	if cookie.Path != "/console" || !cookie.HttpOnly || cookie.SameSite != http.SameSiteStrictMode {
		t.Fatalf("cookie attrs = path %q httponly %v samesite %v", cookie.Path, cookie.HttpOnly, cookie.SameSite)
	}
	if cookie.MaxAge != int((12 * time.Hour).Seconds()) {
		t.Fatalf("cookie MaxAge = %d, want %d", cookie.MaxAge, int((12 * time.Hour).Seconds()))
	}
	if cookie.Secure {
		t.Fatal("cookie Secure = true on plaintext request")
	}
	if value == "" {
		t.Fatal("empty cookie value")
	}

	// Missing cookie -> 401 unauthorized JSON.
	rec, _, _, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", "", false))
	if rec.Code != http.StatusUnauthorized || ok {
		t.Fatalf("no cookie status = %d ok = %v, want 401 false", rec.Code, ok)
	}
	if body := decodeErrorBody(t, rec); body.Error.Code != "unauthorized" {
		t.Fatalf("no cookie error body = %+v, want code unauthorized", body)
	}

	// GET /me passes during the initial-password state.
	rec, user, mustChange, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", value, false))
	if rec.Code != http.StatusOK || !ok || user != "admin" || !mustChange {
		t.Fatalf("GET /me = status %d user %q mustChange %v ok %v, want 200 admin true true", rec.Code, user, mustChange, ok)
	}
	// POST /logout with CSRF passes.
	rec = func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h := a.Require(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }))
		h.ServeHTTP(rec, cookieRequest(http.MethodPost, "/console/api/logout", value, true))
		return rec
	}()
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /logout during initial = %d, want 200", rec.Code)
	}

	// Other endpoints are forbidden with the initial password.
	cases := []struct {
		name   string
		method string
		path   string
		csrf   bool
	}{
		{"overview", http.MethodGet, "/console/api/overview", false},
		{"spokes", http.MethodGet, "/console/api/spokes", false},
		{"config apply", http.MethodPost, "/console/api/config/apply", true},
		{"credentials no csrf", http.MethodPost, "/console/api/credentials", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec, _, _, _ := serveRequire(a, cookieRequest(tc.method, tc.path, value, tc.csrf))
			if rec.Code != http.StatusForbidden {
				t.Fatalf("status = %d, want 403", rec.Code)
			}
			body := decodeErrorBody(t, rec)
			if body.Error.Code != "forbidden" {
				t.Fatalf("error code = %q, want forbidden", body.Error.Code)
			}
			if tc.name != "credentials no csrf" && body.Error.Message != "change the initial password" {
				t.Fatalf("error message = %q, want change the initial password", body.Error.Message)
			}
		})
	}

	// POST /credentials with CSRF passes during the initial state.
	rec = func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h := a.Require(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }))
		h.ServeHTTP(rec, cookieRequest(http.MethodPost, "/console/api/credentials", value, true))
		return rec
	}()
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /credentials during initial = %d, want 200", rec.Code)
	}
}

func TestConsoleAuth_TamperedAndExpiredCookie(t *testing.T) {
	t.Parallel()
	pool := testutil.NewMigratedDB(t, "hub")
	clk := newTestClock()
	a := newTestAuth(t, pool, clk, 9, silentLogger(), nil)
	seedCredentials(t, pool, "admin", "1", true)
	now := clk.Now()
	value := directCookie(t, "admin", "1", now.Add(sessionLifetime), true)

	parts := strings.Split(value, ".")
	if len(parts) != 2 {
		t.Fatalf("cookie value = %q, want two parts", value)
	}
	flip := func(s string) string {
		last := s[len(s)-1]
		if last == 'A' {
			return s[:len(s)-1] + "B"
		}
		return s[:len(s)-1] + "A"
	}
	for _, tc := range []struct{ name, cookie string }{
		{"tampered payload", flip(parts[0]) + "." + parts[1]},
		{"tampered signature", parts[0] + "." + flip(parts[1])},
		{"garbage", "not-a-cookie"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec, _, _, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", tc.cookie, false))
			if rec.Code != http.StatusUnauthorized || ok {
				t.Fatalf("status = %d ok = %v, want 401 false", rec.Code, ok)
			}
			if body := decodeErrorBody(t, rec); body.Error.Code != "unauthorized" {
				t.Fatalf("error code = %q, want unauthorized", body.Error.Code)
			}
		})
	}

	// One second before expiry still valid (initial state allows GET /me).
	clk.Advance(12*time.Hour - time.Second)
	rec, _, _, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", value, false))
	if rec.Code != http.StatusOK || !ok {
		t.Fatalf("just before expiry status = %d ok = %v, want 200 true", rec.Code, ok)
	}
	clk.Advance(time.Second)
	rec, _, _, ok = serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", value, false))
	if rec.Code != http.StatusUnauthorized || ok {
		t.Fatalf("at expiry status = %d ok = %v, want 401 false", rec.Code, ok)
	}

	// A cookie for a username that no longer matches is also unauthorized.
	clk2 := newTestClock()
	a2 := newTestAuth(t, pool, clk2, 10, silentLogger(), nil)
	other := directCookie(t, "other", "1", clk2.Now().Add(sessionLifetime), true)
	rec, _, _, ok = serveRequire(a2, cookieRequest(http.MethodGet, "/console/api/me", other, false))
	if rec.Code != http.StatusUnauthorized || ok {
		t.Fatalf("foreign user cookie status = %d ok = %v, want 401 false", rec.Code, ok)
	}
}

func TestConsoleAuth_EpochRotationKillsSession(t *testing.T) {
	t.Parallel()
	pool := testutil.NewMigratedDB(t, "hub")
	clk := newTestClock()
	a := newTestAuth(t, pool, clk, 11, silentLogger(), nil)
	seedCredentials(t, pool, "admin", "1", true)
	oldCookie := directCookie(t, "admin", "1", clk.Now().Add(sessionLifetime), true)

	rec, err := changeRequest(a, oldCookie, true, dto.CredentialsRequest{
		CurrentPassword: fixturePassword,
		NewUsername:     "",
		NewPassword:     "a-brand-new-password",
	})
	if err != nil {
		t.Fatalf("ChangeCredentials: %v", err)
	}
	if rec.Code != http.StatusNoContent {
		t.Fatalf("ChangeCredentials status = %d, want 204", rec.Code)
	}
	newCookie := responseCookie(t, rec)
	if newCookie.Value == oldCookie {
		t.Fatal("ChangeCredentials did not set a fresh cookie")
	}

	if epoch, ok := metaValue(t, pool, "console_session_epoch"); !ok || epoch != "2" {
		t.Fatalf("console_session_epoch = %q ok %v, want 2", epoch, ok)
	}

	rec, _, _, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", oldCookie, false))
	if rec.Code != http.StatusUnauthorized || ok {
		t.Fatalf("old cookie status = %d ok = %v, want 401 false", rec.Code, ok)
	}
	rec, user, mustChange, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", newCookie.Value, false))
	if rec.Code != http.StatusOK || !ok || user != "admin" || mustChange {
		t.Fatalf("new cookie = status %d user %q mustChange %v ok %v", rec.Code, user, mustChange, ok)
	}
}

func TestConsoleAuth_CSRFHeader(t *testing.T) {
	t.Parallel()
	pool := testutil.NewMigratedDB(t, "hub")
	clk := newTestClock()
	a := newTestAuth(t, pool, clk, 13, silentLogger(), nil)
	seedCredentials(t, pool, "admin", "1", false)
	cookie := directCookie(t, "admin", "1", clk.Now().Add(sessionLifetime), false)

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		t.Run(method+" without header", func(t *testing.T) {
			rec, _, _, _ := serveRequire(a, cookieRequest(method, "/console/api/spokes", cookie, false))
			if rec.Code != http.StatusForbidden {
				t.Fatalf("status = %d, want 403", rec.Code)
			}
			if body := decodeErrorBody(t, rec); body.Error.Code != "forbidden" {
				t.Fatalf("error code = %q, want forbidden", body.Error.Code)
			}
		})
		t.Run(method+" with header", func(t *testing.T) {
			rec, _, _, ok := serveRequire(a, cookieRequest(method, "/console/api/spokes", cookie, true))
			if rec.Code != http.StatusOK || !ok {
				t.Fatalf("status = %d ok = %v, want 200 true", rec.Code, ok)
			}
		})
	}
	t.Run("wrong header value", func(t *testing.T) {
		r := cookieRequest(http.MethodPost, "/console/api/spokes", cookie, false)
		r.Header.Set("X-Hubsync-Console", "0")
		rec, _, _, _ := serveRequire(a, r)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
	})
	t.Run("GET without header", func(t *testing.T) {
		rec, _, _, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/overview", cookie, false))
		if rec.Code != http.StatusOK || !ok {
			t.Fatalf("status = %d ok = %v, want 200 true", rec.Code, ok)
		}
	})
	t.Run("unauthenticated POST without header is 401", func(t *testing.T) {
		rec, _, _, _ := serveRequire(a, cookieRequest(http.MethodPost, "/console/api/spokes", "", false))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})
}

func TestConsoleAuth_ChangeFlow(t *testing.T) {
	t.Parallel()
	pool := testutil.NewMigratedDB(t, "hub")
	clk := newTestClock()
	a := newTestAuth(t, pool, clk, 17, silentLogger(), nil)
	seedCredentials(t, pool, "admin", "1", true)
	initialCookie := directCookie(t, "admin", "1", clk.Now().Add(sessionLifetime), true)

	t.Run("wrong current password", func(t *testing.T) {
		_, err := changeRequest(a, initialCookie, true, dto.CredentialsRequest{
			CurrentPassword: "wrong-current-password",
			NewPassword:     "valid-long-password",
		})
		if !errors.Is(err, dto.ErrUnauthorized) {
			t.Fatalf("ChangeCredentials error = %v, want ErrUnauthorized", err)
		}
	})
	for _, tc := range []struct {
		name string
		req  dto.CredentialsRequest
	}{
		{"too short", dto.CredentialsRequest{CurrentPassword: fixturePassword, NewPassword: "short"}},
		{"same as current", dto.CredentialsRequest{CurrentPassword: fixturePassword, NewPassword: fixturePassword}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec, err := changeRequest(a, initialCookie, true, tc.req)
			if !errors.Is(err, dto.ErrInvalid) {
				t.Fatalf("ChangeCredentials error = %v, want ErrInvalid (status %d body %q)", err, rec.Code, rec.Body.String())
			}
		})
	}

	const newPassword = "correct-horse-battery"
	rec, err := changeRequest(a, initialCookie, true, dto.CredentialsRequest{
		CurrentPassword: fixturePassword,
		NewPassword:     newPassword,
	})
	if err != nil || rec.Code != http.StatusNoContent {
		t.Fatalf("ChangeCredentials success = status %d err %v, want 204 nil", rec.Code, err)
	}
	newCookie := responseCookie(t, rec).Value

	if _, ok := metaValue(t, pool, "console_admin_initial"); ok {
		t.Fatal("console_admin_initial still present after ChangeCredentials")
	}
	stored := mustMeta(t, pool, "console_admin")
	creds, err := parseCredentials(stored)
	if err != nil {
		t.Fatalf("stored credentials: %v", err)
	}
	if creds.Username != "admin" {
		t.Fatalf("stored username = %q, want admin", creds.Username)
	}

	if rec, _, _, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", initialCookie, false)); rec.Code != http.StatusUnauthorized || ok {
		t.Fatalf("old cookie status = %d ok = %v, want 401 false", rec.Code, ok)
	}
	rec, user, mustChange, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", newCookie, false))
	if rec.Code != http.StatusOK || !ok || user != "admin" || mustChange {
		t.Fatalf("new cookie = status %d user %q mustChange %v ok %v, want 200 admin false true", rec.Code, user, mustChange, ok)
	}
	// Initial gate is gone: overview passes.
	if rec, _, _, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/overview", newCookie, false)); rec.Code != http.StatusOK || !ok {
		t.Fatalf("overview after change status = %d ok = %v, want 200 true", rec.Code, ok)
	}

	if _, err := loginRequest(a, "admin", fixturePassword); !errors.Is(err, dto.ErrUnauthorized) {
		t.Fatalf("login with old password error = %v, want ErrUnauthorized", err)
	}
	_, loginCookie := mustLoginCookie(t, a, "admin", newPassword)
	if rec, _, mustChange, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", loginCookie, false)); rec.Code != http.StatusOK || !ok || mustChange {
		t.Fatalf("login after change = status %d mustChange %v ok %v", rec.Code, mustChange, ok)
	}
}

func TestConsoleAuth_UsernameChange(t *testing.T) {
	t.Parallel()
	pool := testutil.NewMigratedDB(t, "hub")
	clk := newTestClock()
	a := newTestAuth(t, pool, clk, 19, silentLogger(), nil)
	seedCredentials(t, pool, "admin", "1", true)
	initialCookie := directCookie(t, "admin", "1", clk.Now().Add(sessionLifetime), true)

	const newUser = "ops.admin"
	const newPassword = "a-very-long-password"
	rec, err := changeRequest(a, initialCookie, true, dto.CredentialsRequest{
		CurrentPassword: fixturePassword,
		NewUsername:     newUser,
		NewPassword:     newPassword,
	})
	if err != nil || rec.Code != http.StatusNoContent {
		t.Fatalf("ChangeCredentials = status %d err %v, want 204 nil", rec.Code, err)
	}
	newCookie := responseCookie(t, rec).Value

	rec, user, mustChange, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", newCookie, false))
	if rec.Code != http.StatusOK || !ok || user != newUser || mustChange {
		t.Fatalf("after rename = status %d user %q mustChange %v ok %v, want ops.admin", rec.Code, user, mustChange, ok)
	}
	if _, err := loginRequest(a, "admin", newPassword); !errors.Is(err, dto.ErrUnauthorized) {
		t.Fatalf("login with old username error = %v, want ErrUnauthorized", err)
	}
	_, loginCookie := mustLoginCookie(t, a, newUser, newPassword)
	rec, user, _, ok = serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", loginCookie, false))
	if rec.Code != http.StatusOK || !ok || user != newUser {
		t.Fatalf("login new username = status %d user %q ok %v", rec.Code, user, ok)
	}
}

func TestConsoleAuth_ResetFlow(t *testing.T) {
	t.Parallel()
	t.Run("fresh database", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, "hub")
		clk := newTestClock()
		a := newTestAuth(t, pool, clk, 23, silentLogger(), nil)

		username, password, err := a.ResetPassword(context.Background())
		if err != nil {
			t.Fatalf("ResetPassword: %v", err)
		}
		if username != "admin" || len(password) != passwordLength {
			t.Fatalf("ResetPassword = %q/%q, want admin and 20 char password", username, password)
		}
		if initial, ok := metaValue(t, pool, "console_admin_initial"); !ok || initial != "1" {
			t.Fatalf("console_admin_initial = %q ok %v, want 1", initial, ok)
		}
		if key, ok := metaValue(t, pool, "console_session_key"); !ok || len(key) != 64 {
			t.Fatalf("console_session_key len = %d ok %v, want 64 hex", len(key), ok)
		}
		if _, err := hex.DecodeString(mustMeta(t, pool, "console_session_key")); err != nil {
			t.Fatalf("console_session_key is not hex: %v", err)
		}
		if c := mustEnsure(t, a); c.Created {
			t.Fatalf("EnsureCredentials after reset = %+v, want not created", c)
		}
		_, cookie := mustLoginCookie(t, a, "admin", password)
		rec, user, mustChange, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", cookie, false))
		if rec.Code != http.StatusOK || !ok || user != "admin" || !mustChange {
			t.Fatalf("login after reset = status %d user %q mustChange %v ok %v, want mustChange true", rec.Code, user, mustChange, ok)
		}
		rec, _, _, _ = serveRequire(a, cookieRequest(http.MethodGet, "/console/api/overview", cookie, false))
		if rec.Code != http.StatusForbidden {
			t.Fatalf("overview after reset status = %d, want 403", rec.Code)
		}
	})

	t.Run("existing username", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, "hub")
		clk := newTestClock()
		a := newTestAuth(t, pool, clk, 29, silentLogger(), nil)
		seedCredentials(t, pool, "ops", "5", false)
		oldCookie := directCookie(t, "ops", "5", clk.Now().Add(sessionLifetime), false)

		username, password, err := a.ResetPassword(context.Background())
		if err != nil {
			t.Fatalf("ResetPassword: %v", err)
		}
		if username != "ops" || len(password) != passwordLength {
			t.Fatalf("ResetPassword = %q/%q, want ops and 20 chars", username, password)
		}
		if epoch := mustMeta(t, pool, "console_session_epoch"); epoch != "6" {
			t.Fatalf("console_session_epoch = %q, want 6", epoch)
		}
		if initial, ok := metaValue(t, pool, "console_admin_initial"); !ok || initial != "1" {
			t.Fatalf("console_admin_initial = %q ok %v, want 1", initial, ok)
		}
		if rec, _, _, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", oldCookie, false)); rec.Code != http.StatusUnauthorized || ok {
			t.Fatalf("old session after reset = status %d ok = %v, want 401 false", rec.Code, ok)
		}
		if _, err := loginRequest(a, "ops", fixturePassword); !errors.Is(err, dto.ErrUnauthorized) {
			t.Fatalf("login with pre-reset password error = %v, want ErrUnauthorized", err)
		}
		_, newCookie := mustLoginCookie(t, a, "ops", password)
		rec, user, mustChange, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", newCookie, false))
		if rec.Code != http.StatusOK || !ok || user != "ops" || !mustChange {
			t.Fatalf("login after reset = status %d user %q mustChange %v ok %v", rec.Code, user, mustChange, ok)
		}
	})
}

func TestConsoleAuth_ThrottleLoginAndChange(t *testing.T) {
	t.Parallel()
	pool := testutil.NewMigratedDB(t, "hub")
	clk := newTestClock()
	a := newTestAuth(t, pool, clk, 31, silentLogger(), nil)
	seedCredentials(t, pool, "admin", "1", true)
	now := clk.Now()
	ip := "203.0.113.10"

	for i := 0; i < throttleUserLimit; i++ {
		a.throttle.fail(now, ip, "admin")
	}
	if _, err := loginRequest(a, "admin", fixturePassword); !errors.Is(err, dto.ErrThrottled) {
		t.Fatalf("throttled login error = %v, want ErrThrottled", err)
	}
	r := httptest.NewRequest(http.MethodPost, "/console/api/login", nil)
	r.RemoteAddr = testRemoteAddr
	if got := a.RetryAfter(r); got != throttleWindow {
		t.Fatalf("RetryAfter = %v, want %v", got, throttleWindow)
	}
	clk.Advance(throttleWindow)
	_, cookie := mustLoginCookie(t, a, "admin", fixturePassword)

	// Per-IP overall limit blocks a username with no failures of its own.
	now = clk.Now()
	for i := 0; i < throttleIPLimit; i++ {
		a.throttle.fail(now, ip, fmt.Sprintf("other%d", i))
	}
	if _, err := loginRequest(a, "brand-new", "whatever-password"); !errors.Is(err, dto.ErrThrottled) {
		t.Fatalf("IP-throttled login error = %v, want ErrThrottled", err)
	}

	// ChangeCredentials shares the throttle.
	now = clk.Now()
	for i := 0; i < throttleUserLimit; i++ {
		a.throttle.fail(now, ip, "admin")
	}
	if _, err := changeRequest(a, cookie, true, dto.CredentialsRequest{
		CurrentPassword: fixturePassword,
		NewPassword:     "valid-long-password",
	}); !errors.Is(err, dto.ErrThrottled) {
		t.Fatalf("throttled change error = %v, want ErrThrottled", err)
	}
	clk.Advance(throttleWindow + time.Second)
	if rec, err := changeRequest(a, cookie, true, dto.CredentialsRequest{
		CurrentPassword: fixturePassword,
		NewPassword:     "valid-long-password",
	}); err != nil || rec.Code != http.StatusNoContent {
		t.Fatalf("change after window = status %d err %v, want 204 nil", rec.Code, err)
	}
}

func TestConsoleAuth_LogScrub(t *testing.T) {
	t.Parallel()
	pool := testutil.NewMigratedDB(t, "hub")
	clk := newTestClock()
	var logBuf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	a := newTestAuth(t, pool, clk, 37, log, nil)

	seedCredentials(t, pool, "admin", "1", true)
	initial := fixturePassword
	wrong1 := "wrong-password-one"
	wrong2 := "wrong-password-two"
	if _, err := loginRequest(a, "admin", wrong1); !errors.Is(err, dto.ErrUnauthorized) {
		t.Fatalf("wrong password login = %v", err)
	}
	_, cookie := mustLoginCookie(t, a, "admin", initial)
	if _, err := changeRequest(a, cookie, true, dto.CredentialsRequest{
		CurrentPassword: wrong2,
		NewPassword:     "never-stored-password",
	}); !errors.Is(err, dto.ErrUnauthorized) {
		t.Fatalf("wrong current password = %v", err)
	}
	const newPassword = "brand-new-secret-pw"
	rec, err := changeRequest(a, cookie, true, dto.CredentialsRequest{
		CurrentPassword: initial,
		NewPassword:     newPassword,
	})
	if err != nil || rec.Code != http.StatusNoContent {
		t.Fatalf("change = status %d err %v", rec.Code, err)
	}
	_, resetPassword, err := a.ResetPassword(context.Background())
	if err != nil {
		t.Fatalf("ResetPassword: %v", err)
	}
	_, resetCookie := mustLoginCookie(t, a, "admin", resetPassword)
	if rec, _, _, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", resetCookie, false)); rec.Code != http.StatusOK || !ok {
		t.Fatalf("login after reset cookie status = %d ok = %v", rec.Code, ok)
	}

	logs := logBuf.String()
	for _, secret := range []string{initial, wrong1, wrong2, newPassword, resetPassword, "never-stored-password"} {
		if strings.Contains(logs, secret) {
			t.Fatalf("log output leaked password %q: %s", secret, logs)
		}
	}
}

type concurrentOutcome struct {
	results []Created
	errs    []error
	err     error
}

func TestConsoleAuth_ConcurrentEnsure(t *testing.T) {
	t.Parallel()
	const (
		workerCount = 10
		repeats     = 20
	)
	ctx := context.Background()
	pools := make([]*pgxpool.Pool, workerCount)
	for i := range pools {
		pools[i] = testutil.NewMigratedDB(t, "hub")
	}
	clk := newTestClock()

	var wg sync.WaitGroup
	rounds := repeats / workerCount
	outcomes := make([]concurrentOutcome, workerCount)
	for round := 0; round < rounds; round++ {
		for i := 0; i < workerCount; i++ {
			wg.Add(1)
			go func(i, iteration int) {
				defer wg.Done()
				pool := pools[i]
				if _, err := pool.Exec(ctx, `DELETE FROM hs_meta
					WHERE key IN ('console_admin', 'console_admin_initial', 'console_session_key', 'console_session_epoch')`); err != nil {
					outcomes[i] = concurrentOutcome{err: fmt.Errorf("cleanup: %w", err)}
					return
				}
				a1, err := newTestAuthErr(pool, clk, byte(1+iteration))
				if err != nil {
					outcomes[i] = concurrentOutcome{err: fmt.Errorf("auth1: %w", err)}
					return
				}
				a2, err := newTestAuthErr(pool, clk, byte(2+iteration))
				if err != nil {
					outcomes[i] = concurrentOutcome{err: fmt.Errorf("auth2: %w", err)}
					return
				}
				start := make(chan struct{})
				results := make([]Created, 2)
				errs := make([]error, 2)
				var pair sync.WaitGroup
				for idx, a := range []*Auth{a1, a2} {
					pair.Add(1)
					go func(idx int, a *Auth) {
						defer pair.Done()
						<-start
						results[idx], errs[idx] = a.EnsureCredentials(ctx)
					}(idx, a)
				}
				close(start)
				pair.Wait()
				out := concurrentOutcome{results: results, errs: errs}
				stored, ok := metaQuery(pool, metaKeyAdmin)
				if !ok {
					out.err = errors.New("console_admin missing after EnsureCredentials")
				} else if _, err := parseCredentials(stored); err != nil {
					out.err = fmt.Errorf("stored credentials: %w", err)
				}
				if key, ok := metaQuery(pool, metaKeySessionKey); !ok || len(key) != 64 {
					out.err = fmt.Errorf("console_session_key invalid: %q ok %v", key, ok)
				}
				if epoch, ok := metaQuery(pool, metaKeyEpoch); !ok || epoch != "1" {
					out.err = fmt.Errorf("console_session_epoch = %q ok %v, want 1", epoch, ok)
				}
				if initial, ok := metaQuery(pool, metaKeyInitial); !ok || initial != "1" {
					out.err = fmt.Errorf("console_admin_initial = %q ok %v, want 1", initial, ok)
				}
				outcomes[i] = out
			}(i, round*workerCount+i)
		}
		wg.Wait()
		for i, out := range outcomes {
			if out.err != nil {
				t.Fatalf("repeat %d: %v", round*workerCount+i, out.err)
			}
			for _, err := range out.errs {
				if err != nil {
					t.Fatalf("repeat %d EnsureCredentials: %v", round*workerCount+i, err)
				}
			}
			var createdCount int
			for _, c := range out.results {
				if c.Created {
					createdCount++
					if c.Username != "admin" || len(c.Password) != passwordLength {
						t.Fatalf("repeat %d winner = %+v", round*workerCount+i, c)
					}
				} else if c.Username != "" || c.Password != "" {
					t.Fatalf("repeat %d non-winner returned %+v", round*workerCount+i, c)
				}
			}
			if createdCount != 1 {
				t.Fatalf("repeat %d created count = %d, want exactly 1", round*workerCount+i, createdCount)
			}
		}
	}
}

func metaQuery(pool *pgxpool.Pool, key string) (string, bool) {
	var v string
	err := pool.QueryRow(context.Background(), `SELECT value FROM hs_meta WHERE key = $1`, key).Scan(&v)
	if err != nil {
		return "", false
	}
	return v, true
}
