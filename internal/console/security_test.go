package console_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"hubsync/internal/console"
	"hubsync/internal/console/dto"
)

// TestSec_LoginRequiresCSRFHeader: POST /login has no session, so Auth.Require
// never sees it. Without the header a cross-site form post could make the
// admin's browser send wrong passwords and fill the admin's throttle bucket
// (lock-out) without any cookie being involved.
func TestSec_LoginRequiresCSRFHeader(t *testing.T) {
	f := newFixture(t, console.Options{})
	rec := f.doRaw(http.MethodPost, "/console/api/login", `{"username":"u","password":"p"}`, nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("login without X-Hubsync-Console: status = %d, want 403", rec.Code)
	}
	if body := decodeError(t, rec); body.Error.Code != "forbidden" {
		t.Errorf("error code = %q, want forbidden", body.Error.Code)
	}
	if f.auth.loginReq != (dto.LoginRequest{}) {
		t.Errorf("Auth.Login ran without the CSRF header: %+v", f.auth.loginReq)
	}
	for _, v := range []string{"", "0", "true", "1 "} {
		rec := f.doRaw(http.MethodPost, "/console/api/login", `{"username":"u","password":"p"}`, func(r *http.Request) {
			r.Header.Set("X-Hubsync-Console", v)
		})
		if rec.Code != http.StatusForbidden {
			t.Errorf("login with header %q: status = %d, want 403", v, rec.Code)
		}
	}
	if rec := f.do(http.MethodPost, "/console/api/login", `{"username":"u","password":"p"}`); rec.Code != http.StatusNoContent {
		t.Errorf("login with header: status = %d, want 204", rec.Code)
	}
}

// TestSec_DecodeErrorsDoNotLeakGoInternals: encoding/json errors name Go
// struct and type names ("Go struct field LoginRequest.username of type
// string"). The client gets the JSON field name only.
func TestSec_DecodeErrorsDoNotLeakGoInternals(t *testing.T) {
	cases := []struct {
		name, body string
	}{
		{"wrong type", `{"username":5,"password":"p"}`},
		{"wrong type nested", `{"username":{"a":1},"password":"p"}`},
		{"truncated", `{"username":"u","pass`},
		{"garbage", `<<<not json>>>`},
		{"huge unknown field", `{"` + strings.Repeat("x", 5000) + `":1}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, console.Options{})
			rec := f.do(http.MethodPost, "/console/api/login", tc.body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", rec.Code)
			}
			msg := decodeError(t, rec).Error.Message
			for _, leak := range []string{"Go struct", "Go value", "dto.", "LoginRequest", "json:", "main.", "hubsync/"} {
				if strings.Contains(msg, leak) {
					t.Errorf("error message %q leaks %q", msg, leak)
				}
			}
			if len(msg) > 200 {
				t.Errorf("error message is %d bytes, want a short fixed-size message", len(msg))
			}
		})
	}
}

// TestSec_CreateSpokeHostHeaderIsSanitised: the Host header ends up inside
// shell, systemd and PowerShell install snippets that also contain the node
// token. Only hostname[:port] may pass through.
func TestSec_CreateSpokeHostHeaderIsSanitised(t *testing.T) {
	cases := []struct {
		host string
		want string
	}{
		{"hub.example", "https://hub.example"},
		{"hub.example:8443", "https://hub.example:8443"},
		{"10.0.0.5:9090", "https://10.0.0.5:9090"},
		{"[2001:db8::1]:8443", "https://[2001:db8::1]:8443"},
		{"hub.example;touch${IFS}/tmp/x", ""},
		{"hub.example`id`", ""},
		{"hub.example$(id)", ""},
		{"hub.example'--", ""},
		{"hub.example\"", ""},
		{"hub.example|x", ""},
		{"user:pw@hub.example", ""},
		{"hub.example/path", ""},
		{"hub.example:80a", ""},
	}
	for _, tc := range cases {
		t.Run(tc.host, func(t *testing.T) {
			f := newFixture(t, console.Options{})
			f.writer.createResult = dto.NewSpokeResult{ID: "store1"}
			rec := f.doRaw(http.MethodPost, "/console/api/spokes", `{"id":"store1"}`, func(r *http.Request) {
				r.Host = tc.host
				r.Header.Set("X-Hubsync-Console", "1")
			})
			if rec.Code != http.StatusCreated {
				t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
			}
			if f.writer.publicURL != tc.want {
				t.Errorf("publicURL for Host %q = %q, want %q", tc.host, f.writer.publicURL, tc.want)
			}
		})
	}
}

// TestSec_SPAPathTraversal serves a real directory with a secret next to dist
// and asks for it every way a path can be spelled.
func TestSec_SPAPathTraversal(t *testing.T) {
	root := t.TempDir()
	dist := filepath.Join(root, "dist")
	if err := os.MkdirAll(filepath.Join(dist, "assets"), 0o755); err != nil {
		t.Fatal(err)
	}
	const secret = "TOPSECRET-OUTSIDE-DIST"
	for path, body := range map[string]string{
		filepath.Join(root, "secret.txt"):         secret,
		filepath.Join(dist, "index.html"):         "<html>spa</html>",
		filepath.Join(dist, "assets", "app.js"):   "console.log(1)",
		filepath.Join(dist, ".env"):               "DOTFILE-" + secret,
		filepath.Join(dist, "assets", "..secret"): "DOTDOT-" + secret,
	} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	f := newFixture(t, console.Options{Assets: os.DirFS(dist)})
	targets := []string{
		"/console/../secret.txt",
		"/console/..%2fsecret.txt",
		"/console/%2e%2e/secret.txt",
		"/console/%2e%2e%2fsecret.txt",
		"/console/%2E%2E%2Fsecret.txt",
		"/console/assets/../../secret.txt",
		"/console/assets/%2e%2e/%2e%2e/secret.txt",
		"/console/assets/..%5c..%5csecret.txt",
		"/console/..%5csecret.txt",
		"/console/%252e%252e/secret.txt",
		"/console/....//secret.txt",
		"/console/..;/secret.txt",
		"/console/assets/..%00/secret.txt",
		"/console/assets/app.js%00.png",
		"/console//etc/passwd",
		"/console/%2fetc%2fpasswd",
		"/console/\\..\\secret.txt",
		"/console/assets/",
		"/console/assets",
		"/console/.env",
		"/console/assets/..secret",
		"/console/api/../secret.txt",
	}
	for _, target := range targets {
		t.Run(target, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, "http://hub.example"+target, nil)
			if err != nil {
				t.Skipf("client cannot even build this request: %v", err)
			}
			rec := httptest.NewRecorder()
			f.h.ServeHTTP(rec, req)
			if strings.Contains(rec.Body.String(), "SECRET") {
				t.Fatalf("GET %s leaked a file outside the SPA allow list: %q", target, rec.Body.String())
			}
			if rec.Code >= 500 {
				t.Errorf("GET %s status = %d, want no server error", target, rec.Code)
			}
		})
	}
}

// TestSec_NoOpenRedirect: the only redirect is /console to /console/, always
// a relative path under the prefix, whatever the request path looks like.
func TestSec_NoOpenRedirect(t *testing.T) {
	f := newFixture(t, console.Options{})
	targets := []string{
		"/console",
		"/console/",
		"//evil.example/console",
		"/console//evil.example",
		"/console/\\evil.example",
		"/console/%2f%2fevil.example",
		"/console/%5cevil.example",
		"/console/api//evil.example",
		"/console/https://evil.example",
		"/console?next=//evil.example",
		"/console/?redirect=https://evil.example",
	}
	for _, target := range targets {
		req, err := http.NewRequest(http.MethodGet, "http://hub.example"+target, nil)
		if err != nil {
			continue
		}
		rec := httptest.NewRecorder()
		f.h.ServeHTTP(rec, req)
		loc := rec.Header().Get("Location")
		if loc == "" {
			continue
		}
		if loc != "/console/" {
			t.Errorf("GET %s redirected to %q, want only /console/", target, loc)
		}
	}
}

// TestSec_SecurityHeadersOnEveryResponse walks every kind of answer the
// console gives (success, redirect, SPA, 4xx, 5xx, HEAD) and demands the
// headers; API answers must also be uncacheable.
func TestSec_SecurityHeadersOnEveryResponse(t *testing.T) {
	cases := []struct {
		name   string
		method string
		target string
		body   string
		setup  func(*fixture)
		api    bool
	}{
		{"spa root", http.MethodGet, "/console/", "", nil, false},
		{"spa deep link", http.MethodGet, "/console/spokes/x", "", nil, false},
		{"spa head", http.MethodHead, "/console/", "", nil, false},
		{"redirect", http.MethodGet, "/console", "", nil, false},
		{"spa post", http.MethodPost, "/console/", "", nil, false},
		{"spa traversal", http.MethodGet, "/console/../x", "", nil, false},
		{"api ok", http.MethodGet, "/console/api/me", "", nil, true},
		{"api 204", http.MethodPost, "/console/api/logout", "", nil, true},
		{"api 404", http.MethodGet, "/console/api/nope", "", nil, true},
		{"api 405", http.MethodPut, "/console/api/overview", "", nil, true},
		{"api 400", http.MethodPost, "/console/api/login", "{", nil, true},
		{"api 401", http.MethodGet, "/console/api/me", "", func(f *fixture) { f.auth.allow = false }, true},
		{"api 500", http.MethodGet, "/console/api/overview", "", func(f *fixture) { f.reader.err = http.ErrAbortHandler }, true},
		{"api 429", http.MethodPost, "/console/api/login", `{"username":"u","password":"p"}`, func(f *fixture) { f.auth.errLogin = dto.ErrThrottled }, true},
		{"outside prefix", http.MethodGet, "/elsewhere", "", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, console.Options{})
			if tc.setup != nil {
				tc.setup(f)
			}
			rec := f.do(tc.method, tc.target, tc.body)
			assertSecurityHeaders(t, rec)
			if tc.api {
				if got := rec.Header().Get("Cache-Control"); got != "no-store" {
					t.Errorf("Cache-Control = %q, want no-store", got)
				}
			}
			if ct := rec.Header().Get("Content-Type"); tc.api && rec.Body.Len() > 0 && !strings.HasPrefix(ct, "application/json") {
				t.Errorf("API Content-Type = %q, want application/json", ct)
			}
		})
	}
}

// TestSec_ErrorBodiesNeverCarryInternals: a failing dependency may produce
// any text (DSN, table names, addresses). The client gets "internal error".
func TestSec_ErrorBodiesNeverCarryInternals(t *testing.T) {
	const leak = "dial tcp 10.9.8.7:5432: password authentication failed for user hubsync, relation hs_node"
	for _, ep := range endpoints {
		if !ep.requiresAuth {
			continue
		}
		t.Run(ep.name, func(t *testing.T) {
			f := newFixture(t, console.Options{})
			f.reader.err = &leakErr{leak}
			f.writer.err = &leakErr{leak}
			rec := f.do(ep.method, ep.path, ep.body)
			if strings.Contains(rec.Body.String(), "hubsync") || strings.Contains(rec.Body.String(), "10.9.8.7") || strings.Contains(rec.Body.String(), "hs_node") {
				t.Fatalf("response leaks internals: %q", rec.Body.String())
			}
		})
	}
}

type leakErr struct{ s string }

func (e *leakErr) Error() string { return e.s }
