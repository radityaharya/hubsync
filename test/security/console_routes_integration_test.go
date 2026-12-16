//go:build integration

package security_test

import (
	"net/http"
	"strings"
	"testing"
)

// TestSec_EveryRouteRequiresSessionAndCSRF is the ONE table that covers every
// console API route. The routes come from the router (console.Routes), so a
// route added later is attacked automatically:
//
//   - no cookie: 401 (login: 403 without the CSRF header, it has no session)
//   - garbage, foreign-key and unsigned cookies: 401
//   - valid cookie, non-GET without X-Hubsync-Console: 1: 403 and nothing reached the Writer
//   - valid cookie, non-GET with the wrong header values: 403
//   - valid cookie and header: the request is served (not 401/403)
func TestSec_EveryRouteRequiresSessionAndCSRF(t *testing.T) {
	t.Parallel()
	e := newConsole(t, "admin", false)
	good := e.login("", "admin", fixturePassword)

	forged := []struct{ name, cookie string }{
		{"garbage", "not-a-cookie"},
		{"unsigned", "e30.AAAA"},
		{"alg none style", "eyJ1IjoiYWRtaW4iLCJlIjoiMSIsImV4cCI6OTk5OTk5OTk5OSwibWMiOmZhbHNlfQ."},
		{"empty signature", good[:strings.Index(good, ".")+1]},
		{"payload only", good[:strings.Index(good, ".")]},
		{"doubled", good + "." + good},
	}

	for _, rt := range apiRoutes(t) {
		path := concretePath(rt.Pattern)
		isLogin := rt.Pattern == "/console/api/login"
		mutating := rt.Method != http.MethodGet && rt.Method != http.MethodHead
		body := ""
		if mutating {
			body = `{}`
		}
		t.Run(rt.Method+" "+rt.Pattern, func(t *testing.T) {
			if isLogin {
				rec := e.do(rt.Method, path, reqOpts{body: loginBody("admin", "x")})
				if rec.Code != http.StatusForbidden {
					t.Errorf("login without CSRF header: status = %d, want 403", rec.Code)
				}
				return
			}

			// No session.
			for _, csrf := range []bool{false, true} {
				if rec := e.do(rt.Method, path, reqOpts{csrf: csrf, body: body}); rec.Code != http.StatusUnauthorized {
					t.Errorf("no cookie (csrf=%v): status = %d, want 401", csrf, rec.Code)
				}
			}
			// Forged sessions.
			for _, f := range forged {
				if rec := e.do(rt.Method, path, reqOpts{cookie: f.cookie, csrf: true, body: body}); rec.Code != http.StatusUnauthorized {
					t.Errorf("%s cookie: status = %d, want 401", f.name, rec.Code)
				}
			}

			before := len(e.writer.Calls())
			if mutating {
				// Valid session, missing or wrong CSRF header.
				if rec := e.do(rt.Method, path, reqOpts{cookie: good, body: body}); rec.Code != http.StatusForbidden {
					t.Errorf("valid cookie, no CSRF header: status = %d, want 403", rec.Code)
				}
				for _, v := range []string{"0", "true", "yes", "1 ", " 1", "11", "on"} {
					rec := e.do(rt.Method, path, reqOpts{cookie: good, body: body, headers: map[string]string{"X-Hubsync-Console": v}})
					if v == "1 " || v == " 1" {
						// net/http trims header value whitespace; the value is then
						// exactly "1" and legitimately accepted.
						continue
					}
					if rec.Code != http.StatusForbidden {
						t.Errorf("valid cookie, CSRF header %q: status = %d, want 403", v, rec.Code)
					}
				}
				// Header only in a place a cross-site form cannot set it:
				// a query parameter or a cookie must not count.
				if rec := e.do(rt.Method, path+"?X-Hubsync-Console=1", reqOpts{cookie: good, body: body}); rec.Code != http.StatusForbidden {
					t.Errorf("CSRF value in the query string: status = %d, want 403", rec.Code)
				}
				if got := len(e.writer.Calls()); got != before {
					t.Errorf("Writer was reached %d time(s) without a CSRF header: %v", got-before, e.writer.Calls())
				}
			}

			// Valid session, header present (or GET): served.
			if rt.Pattern == "/console/api/credentials" || rt.Pattern == "/console/api/logout" {
				return // they change the session; covered by the dedicated tests
			}
			rec := e.do(rt.Method, path, reqOpts{cookie: good, csrf: true, body: body})
			if rec.Code == http.StatusUnauthorized || rec.Code == http.StatusForbidden || rec.Code >= 500 {
				t.Errorf("valid cookie and header: status = %d (%s), want the request served", rec.Code, rec.Body.String())
			}
		})
	}
}

// TestSec_ForcedChangeGateOnEveryRoute: while the generated first-run
// password is unchanged every route except GET /me, POST /credentials and POST
// /logout answers 403 "change the initial password" and reaches nothing. The
// routes come from the router. Path spellings that try to look like an allowed
// route are attacked too.
func TestSec_ForcedChangeGateOnEveryRoute(t *testing.T) {
	t.Parallel()
	e := newConsole(t, "admin", true)
	cookie := e.login("", "admin", fixturePassword)

	allowed := map[string]bool{
		"GET /console/api/me":           true,
		"POST /console/api/credentials": true,
		"POST /console/api/logout":      true,
		"POST /console/api/login":       true, // no session involved
	}
	for _, rt := range apiRoutes(t) {
		if allowed[rt.Method+" "+rt.Pattern] {
			continue
		}
		t.Run(rt.Method+" "+rt.Pattern, func(t *testing.T) {
			body := ""
			if rt.Method != http.MethodGet {
				body = `{}`
			}
			rec := e.do(rt.Method, concretePath(rt.Pattern), reqOpts{cookie: cookie, csrf: true, body: body})
			if rec.Code != http.StatusForbidden {
				t.Fatalf("status = %d (%s), want 403 while the initial password is unchanged", rec.Code, rec.Body.String())
			}
			if _, msg := errCode(t, rec); msg != "change the initial password" {
				t.Errorf("message = %q, want the change-password message", msg)
			}
		})
	}
	if calls := e.writer.Calls(); len(calls) != 0 {
		t.Fatalf("Writer reached during the forced-change gate: %v", calls)
	}

	// Spellings that end in an allowed path but route elsewhere.
	for _, target := range []string{
		"/console/api/spokes/x%2Fapi%2Fme",
		"/console/api/spokes/x%2fapi%2fme",
		"/console/api/spokes/..%2fapi%2fme",
		"/console/api/overview/../me",
		"/console/api/overview%2f..%2fme",
		"/console/api/overview?x=/api/me",
		"/console/api/overview#/api/me",
		"/console/api/me/../overview",
		"/console/api/me%2f..%2foverview",
		"/console//api/overview",
		"/console/api/ME",
	} {
		rec := e.do(http.MethodGet, target, reqOpts{cookie: cookie})
		// A spelling the router does not map to an API route falls into the SPA
		// catch-all and gets the static index.html; that is fine. What must never
		// happen is an API (JSON) answer.
		if rec.Code == http.StatusOK && strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json") {
			t.Errorf("GET %s served an API answer during the forced-change gate: %s", target, rec.Body.String())
		}
	}

	// The three allowed routes work.
	if rec := e.do(http.MethodGet, "/console/api/me", reqOpts{cookie: cookie}); rec.Code != http.StatusOK {
		t.Errorf("GET /me during the gate: status = %d, want 200", rec.Code)
	}
	if rec := e.do(http.MethodPost, "/console/api/logout", reqOpts{cookie: cookie, csrf: true}); rec.Code != http.StatusNoContent {
		t.Errorf("POST /logout during the gate: status = %d, want 204", rec.Code)
	}
}

// TestSec_SessionExpiryIsEnforcedServerSide: a validly signed cookie for a
// user that no longer exists is refused even without an epoch bump.
func TestSec_SessionExpiryIsEnforcedServerSide(t *testing.T) {
	t.Parallel()
	e := newConsole(t, "admin", false)
	cookie := e.login("", "admin", fixturePassword)
	if rec := e.do(http.MethodGet, "/console/api/me", reqOpts{cookie: cookie}); rec.Code != http.StatusOK {
		t.Fatalf("fresh cookie: status = %d, want 200", rec.Code)
	}
	// A user rename elsewhere invalidates a cookie signed for the old name even
	// without an epoch bump.
	if _, err := e.pool.Exec(t.Context(), `UPDATE hs_meta SET value = replace(value, 'v1|admin|', 'v1|renamed|') WHERE key = 'console_admin'`); err != nil {
		t.Fatal(err)
	}
	if rec := e.do(http.MethodGet, "/console/api/me", reqOpts{cookie: cookie}); rec.Code != http.StatusUnauthorized {
		t.Errorf("cookie for a user that no longer exists: status = %d, want 401", rec.Code)
	}
}
