//go:build integration

package security_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	"hubsync/internal/console/auth"
	"hubsync/internal/logaudit"
)

const wrongPassword = "definitely-wrong-password"

func (e *consoleEnv) badLogin(remote, user string, hdr map[string]string) int {
	return e.do(http.MethodPost, "/console/api/login", reqOpts{
		remote: remote, csrf: true, body: loginBody(user, wrongPassword), headers: hdr,
	}).Code
}

// TestSec_LoginThrottleBypassAttempts: 5 wrong guesses per client IP and
// username, then 429 with Retry-After. None of the tricks below may earn more
// guesses, and a different real address must not be punished.
func TestSec_LoginThrottleBypassAttempts(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		// guess returns the user, remote address and headers for guess number i
		guess func(i int) (user, remote string, hdr map[string]string)
	}{
		{"rotating X-Forwarded-For", func(i int) (string, string, map[string]string) {
			return "admin", "198.51.100.7:1", map[string]string{"X-Forwarded-For": fmt.Sprintf("10.0.0.%d", i+1)}
		}},
		{"rotating X-Real-IP and Forwarded", func(i int) (string, string, map[string]string) {
			return "admin", "198.51.100.7:1", map[string]string{
				"X-Real-IP": fmt.Sprintf("10.1.0.%d", i+1), "Forwarded": fmt.Sprintf("for=10.2.0.%d", i+1),
				"CF-Connecting-IP": fmt.Sprintf("10.3.0.%d", i+1), "True-Client-IP": fmt.Sprintf("10.4.0.%d", i+1),
			}
		}},
		{"rotating source port", func(i int) (string, string, map[string]string) {
			return "admin", fmt.Sprintf("198.51.100.7:%d", 1000+i), nil
		}},
		{"username case variants", func(i int) (string, string, map[string]string) {
			return []string{"admin", "Admin", "ADMIN", "aDmIn", "adMIN", "ADmin", "admiN", "ADMIn"}[i%8], "198.51.100.7:1", nil
		}},
		{"username padding variants", func(i int) (string, string, map[string]string) {
			return []string{"admin", " admin", "admin ", "\tadmin", "admin\n", "  admin  ", "admin\r", "\vadmin"}[i%8], "198.51.100.7:1", nil
		}},
		{"unique junk usernames per guess", func(i int) (string, string, map[string]string) {
			return fmt.Sprintf("nobody-%d", i), "198.51.100.7:1", nil
		}},
		{"unicode lookalike usernames", func(i int) (string, string, map[string]string) {
			return []string{"admin", "аdmin", "admin\u200b", "ａdmin", "admin\u0301", "ADMİN", "admın", "admin\u00ad"}[i%8], "198.51.100.7:1", nil
		}},
		{"IPv6 address rotation inside one /64", func(i int) (string, string, map[string]string) {
			return "admin", fmt.Sprintf("[2001:db8:77:1::%x]:1", i+1), nil
		}},
		{"IPv4-mapped IPv6 spelling", func(i int) (string, string, map[string]string) {
			return "admin", []string{"198.51.100.7:1", "[::ffff:198.51.100.7]:1"}[i%2], nil
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newConsole(t, "admin", false)
			ok := 0
			var last int
			// Far more attempts than the budget (20 per IP, 5 per user).
			for i := 0; i < 40; i++ {
				user, remote, hdr := tc.guess(i)
				last = e.badLogin(remote, user, hdr)
				if last == http.StatusUnauthorized {
					ok++
				}
			}
			if ok > 20 {
				t.Errorf("%d wrong guesses were evaluated, the per-IP budget is 20", ok)
			}
			if last != http.StatusTooManyRequests {
				t.Errorf("40th guess status = %d, want 429", last)
			}
		})
	}

	t.Run("429 carries Retry-After and the real password is also refused", func(t *testing.T) {
		e := newConsole(t, "admin", false)
		for i := 0; i < 5; i++ {
			if got := e.badLogin("198.51.100.7:1", "admin", nil); got != http.StatusUnauthorized {
				t.Fatalf("guess %d status = %d, want 401", i+1, got)
			}
		}
		rec := e.do(http.MethodPost, "/console/api/login", reqOpts{remote: "198.51.100.7:1", csrf: true, body: loginBody("admin", fixturePassword)})
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("correct password while throttled: status = %d, want 429", rec.Code)
		}
		if rec.Header().Get("Retry-After") == "" {
			t.Error("429 without Retry-After")
		}
		if code, _ := errCode(t, rec); code != "busy" {
			t.Errorf("429 code = %q, want busy", code)
		}
		// The victim's own address is not affected by the attacker's address.
		if cookie := e.login("203.0.113.99:5", "admin", fixturePassword); cookie == "" {
			t.Error("legitimate admin from another address could not log in")
		}
	})

	t.Run("wrong user and wrong password are indistinguishable", func(t *testing.T) {
		e := newConsole(t, "admin", false)
		a := e.do(http.MethodPost, "/console/api/login", reqOpts{csrf: true, body: loginBody("nobody", wrongPassword)})
		b := e.do(http.MethodPost, "/console/api/login", reqOpts{remote: "203.0.113.11:1", csrf: true, body: loginBody("admin", wrongPassword)})
		if a.Code != b.Code || a.Body.String() != b.Body.String() {
			t.Errorf("unknown user answered %d %q, wrong password answered %d %q", a.Code, a.Body.String(), b.Code, b.Body.String())
		}
	})
}

// TestSec_ConcurrentGuessesAreCounted: a burst of parallel wrong guesses must
// not all pass the check before the first failure is recorded.
func TestSec_ConcurrentGuessesAreCounted(t *testing.T) {
	t.Parallel()
	e := newConsole(t, "admin", false)
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		counted = map[int]int{}
		start   = make(chan struct{})
	)
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			code := e.badLogin("198.51.100.7:1", "admin", nil)
			mu.Lock()
			counted[code]++
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()
	if counted[http.StatusUnauthorized] > 5 {
		t.Errorf("%d concurrent wrong guesses evaluated, the per-user budget is 5 (%v)", counted[http.StatusUnauthorized], counted)
	}
	if counted[http.StatusUnauthorized]+counted[http.StatusTooManyRequests] != 30 {
		t.Errorf("unexpected outcomes: %v", counted)
	}
}

// TestSec_LoginDoesNotBurnTheThrottleBudget: a legitimate admin who logs in
// many times must never lock themselves out.
func TestSec_LoginDoesNotBurnTheThrottleBudget(t *testing.T) {
	t.Parallel()
	e := newConsole(t, "admin", false)
	for i := 0; i < 8; i++ {
		if cookie := e.login("203.0.113.50:1", "admin", fixturePassword); cookie == "" {
			t.Fatal("empty cookie")
		}
	}
}

// TestSec_ThrottleMapStaysBounded: an attacker sending unique usernames and
// addresses must not grow server memory without bound, and a huge username
// must not be retained as a map key.
func TestSec_ThrottleMapStaysBounded(t *testing.T) {
	t.Parallel()
	e := newConsole(t, "admin", false)
	huge := strings.Repeat("A", 200_000)
	for i := 0; i < 8; i++ {
		remote := fmt.Sprintf("10.%d.%d.1:1", i/250, i%250)
		if code := e.badLogin(remote, huge, nil); code != http.StatusUnauthorized {
			t.Fatalf("huge username %d: status = %d, want 401", i, code)
		}
	}
	// The unit tests in internal/console/auth pin the bound (4096 keys, keys
	// at most 32 bytes); here the observable property is that the process
	// still answers and still enforces the budget afterwards.
	if code := e.badLogin("10.0.0.1:1", "admin", nil); code != http.StatusUnauthorized && code != http.StatusTooManyRequests {
		t.Fatalf("after the flood: status = %d", code)
	}
}

// TestSec_PasswordChangeKillsOtherSessionsAndOldPassword: every session
// minted before a change (or a reset) is dead at once, including the one that
// made the change, which receives a fresh cookie. A replayed old cookie fails.
func TestSec_PasswordChangeKillsOtherSessionsAndOldPassword(t *testing.T) {
	t.Parallel()
	e := newConsole(t, "admin", false)
	stolen := e.login("203.0.113.1:1", "admin", fixturePassword)
	mine := e.login("203.0.113.2:1", "admin", fixturePassword)

	const newPw = "a-much-better-passphrase"
	rec := e.do(http.MethodPost, "/console/api/credentials", reqOpts{cookie: mine, csrf: true,
		body: fmt.Sprintf(`{"current_password":%q,"new_password":%q}`, fixturePassword, newPw)})
	if rec.Code != http.StatusNoContent {
		t.Fatalf("change password: status = %d: %s", rec.Code, rec.Body.String())
	}
	fresh := cookieValue(t, rec)

	for name, c := range map[string]string{"stolen": stolen, "the changer's own old cookie": mine} {
		if rec := e.do(http.MethodGet, "/console/api/me", reqOpts{cookie: c}); rec.Code != http.StatusUnauthorized {
			t.Errorf("%s cookie after the change: status = %d, want 401 immediately", name, rec.Code)
		}
		if rec := e.do(http.MethodPost, "/console/api/spokes/store1/pause", reqOpts{cookie: c, csrf: true}); rec.Code != http.StatusUnauthorized {
			t.Errorf("%s cookie used for a state change after the change: status = %d, want 401", name, rec.Code)
		}
	}
	if rec := e.do(http.MethodGet, "/console/api/me", reqOpts{cookie: fresh}); rec.Code != http.StatusOK {
		t.Errorf("fresh cookie: status = %d, want 200", rec.Code)
	}
	if rec := e.do(http.MethodPost, "/console/api/login", reqOpts{remote: "203.0.113.3:1", csrf: true, body: loginBody("admin", fixturePassword)}); rec.Code != http.StatusUnauthorized {
		t.Errorf("old password after the change: status = %d, want 401", rec.Code)
	}
	if len(e.writer.Calls()) != 0 {
		t.Errorf("a dead session reached the Writer: %v", e.writer.Calls())
	}
}

// TestSec_ResetPasswordKillsSessionsAcrossProcesses: `hubsync admin console
// reset-password` is another process (as is the second hub of an HA pair), so
// this process learns of it only through the database. The cookie must die at
// once, not after a cache interval.
func TestSec_ResetPasswordKillsSessionsAcrossProcesses(t *testing.T) {
	t.Parallel()
	e := newConsole(t, "admin", false)
	stolen := e.login("", "admin", fixturePassword)
	if rec := e.do(http.MethodGet, "/console/api/me", reqOpts{cookie: stolen}); rec.Code != http.StatusOK {
		t.Fatalf("baseline: status = %d", rec.Code)
	}
	// A separate Auth value = a separate process with its own memory.
	other, err := auth.New(e.pool, auth.Options{})
	if err != nil {
		t.Fatal(err)
	}
	_, newPassword, err := other.ResetPassword(context.Background())
	if err != nil {
		t.Fatalf("ResetPassword: %v", err)
	}
	if rec := e.do(http.MethodGet, "/console/api/me", reqOpts{cookie: stolen}); rec.Code != http.StatusUnauthorized {
		t.Fatalf("cookie after a reset from another process: status = %d, want 401 immediately", rec.Code)
	}
	// The reset password forces a change again.
	cookie := e.login("203.0.113.9:1", "admin", newPassword)
	rec := e.do(http.MethodGet, "/console/api/overview", reqOpts{cookie: cookie})
	if rec.Code != http.StatusForbidden {
		t.Errorf("after reset the forced-change gate must apply: status = %d", rec.Code)
	}
}

// TestSec_CookieAttributesAndForgery: attributes of the Set-Cookie header and
// forgery attempts with a cookie signed by a different key.
func TestSec_CookieAttributesAndForgery(t *testing.T) {
	t.Parallel()
	e := newConsole(t, "admin", false)
	rec := e.do(http.MethodPost, "/console/api/login", reqOpts{csrf: true, body: loginBody("admin", fixturePassword)})
	var found bool
	for _, c := range rec.Result().Cookies() {
		if c.Name != cookieName {
			continue
		}
		found = true
		if !c.HttpOnly || c.SameSite != http.SameSiteStrictMode || c.Path != "/console" || c.MaxAge != 12*3600 {
			t.Errorf("cookie attributes = HttpOnly %v SameSite %v Path %q MaxAge %d", c.HttpOnly, c.SameSite, c.Path, c.MaxAge)
		}
		if c.Secure {
			t.Error("Secure set on a plain-HTTP request with no forwarded proto")
		}
	}
	if !found {
		t.Fatal("no cookie")
	}
	// X-Forwarded-Proto from an untrusted peer is ignored: not Secure.
	rec = e.do(http.MethodPost, "/console/api/login", reqOpts{remote: "203.0.113.20:1", csrf: true,
		body: loginBody("admin", fixturePassword), headers: map[string]string{"X-Forwarded-Proto": "https"}})
	for _, c := range rec.Result().Cookies() {
		if c.Name == cookieName && c.Secure {
			t.Error("untrusted X-Forwarded-Proto: https made the cookie Secure")
		}
	}
	// A configured trusted proxy may assert https through X-Forwarded-Proto.
	te := newConsoleWithTrusted(t, "admin", false, []string{"10.0.0.0/8"})
	rec = te.do(http.MethodPost, "/console/api/login", reqOpts{remote: "10.0.0.2:1", csrf: true,
		body: loginBody("admin", fixturePassword), headers: map[string]string{"X-Forwarded-Proto": "https"}})
	for _, c := range rec.Result().Cookies() {
		if c.Name == cookieName && !c.Secure {
			t.Error("cookie not Secure behind a trusted proxy's X-Forwarded-Proto: https")
		}
	}
	// Logout clears with the same attributes.
	good := cookieValue(t, rec)
	rec = e.do(http.MethodPost, "/console/api/logout", reqOpts{cookie: good, csrf: true})
	for _, c := range rec.Result().Cookies() {
		if c.Name == cookieName && (c.MaxAge >= 0 || c.Value != "") {
			t.Errorf("logout cookie = MaxAge %d value %q, want an expired empty cookie", c.MaxAge, c.Value)
		}
	}
}

// TestSec_LogHygiene: run login, wrong logins, a password change, a reset and
// node-style header abuse with canary passwords at DEBUG; no password may
// appear in the logs in any spelling, and nothing credential-shaped may be
// logged by these flows.
func TestSec_LogHygiene(t *testing.T) {
	t.Parallel()
	e := newConsole(t, "admin", true)

	const (
		wrongA   = "Canary-Wrong-Password-A1"
		wrongB   = "Canary-Wrong-Password-B2"
		newPw    = "Canary-Brand-New-Passphrase-3"
		queryPw  = "Canary-Query-Secret-4"
		headerPw = "Canary-Header-Secret-5"
	)
	e.do(http.MethodPost, "/console/api/login", reqOpts{csrf: true, body: loginBody("admin", wrongA)})
	e.do(http.MethodPost, "/console/api/login?password="+queryPw, reqOpts{remote: "203.0.113.31:1", csrf: true, body: loginBody("admin", wrongB),
		headers: map[string]string{"Authorization": "Bearer " + headerPw, "Cookie": "x=" + headerPw}})
	cookie := e.login("203.0.113.32:1", "admin", fixturePassword)
	e.do(http.MethodPost, "/console/api/credentials", reqOpts{cookie: cookie, csrf: true,
		body: fmt.Sprintf(`{"current_password":%q,"new_password":%q}`, wrongA, newPw)})
	rec := e.do(http.MethodPost, "/console/api/credentials", reqOpts{cookie: cookie, csrf: true,
		body: fmt.Sprintf(`{"current_password":%q,"new_password":%q}`, fixturePassword, newPw)})
	if rec.Code != http.StatusNoContent {
		t.Fatalf("change: status = %d: %s", rec.Code, rec.Body.String())
	}
	other, err := auth.New(e.pool, auth.Options{Log: slogTo(e.logs)})
	if err != nil {
		t.Fatal(err)
	}
	_, resetPw, err := other.ResetPassword(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	logs := e.logs.String()
	if logs == "" {
		t.Fatal("no logs captured: the test would pass vacuously")
	}
	logaudit.AssertNoRowData(t, logs, fixturePassword, wrongA, wrongB, newPw, queryPw, headerPw, resetPw)
	logaudit.AssertNoCredentials(t, logs)
}
