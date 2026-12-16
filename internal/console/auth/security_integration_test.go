//go:build integration

package auth

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"hubsync/internal/console/dto"
	"hubsync/internal/testutil"
)

// TestSec_ConcurrentLoginsCannotOutrunThrottle: the throttle check and the
// failure record used to be separate steps around a slow PBKDF2 verification,
// so a burst of concurrent wrong guesses all passed the check before the first
// failure was recorded. At most throttleUserLimit guesses may be evaluated.
func TestSec_ConcurrentLoginsCannotOutrunThrottle(t *testing.T) {
	t.Parallel()
	pool := testutil.NewMigratedDB(t, "hub")
	a := newTestAuth(t, pool, newTestClock(), 41, silentLogger(), nil)
	seedCredentials(t, pool, "admin", "1", false)

	const burst = 40
	var (
		wg        sync.WaitGroup
		start     = make(chan struct{})
		mu        sync.Mutex
		unauth    int
		throttled int
		other     []error
	)
	for i := 0; i < burst; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := loginRequest(a, "admin", "wrong-guess-password")
			mu.Lock()
			defer mu.Unlock()
			switch {
			case errors.Is(err, dto.ErrUnauthorized):
				unauth++
			case errors.Is(err, dto.ErrThrottled):
				throttled++
			default:
				other = append(other, err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if len(other) != 0 {
		t.Fatalf("unexpected errors: %v", other)
	}
	if unauth > throttleUserLimit {
		t.Fatalf("%d wrong guesses were evaluated in one burst, limit is %d (throttled %d)", unauth, throttleUserLimit, throttled)
	}
	if unauth+throttled != burst {
		t.Fatalf("outcomes = %d unauthorized + %d throttled, want %d", unauth, throttled, burst)
	}
}

// TestSec_SessionDiesImmediatelyWhenEpochBumpedElsewhere: `hubsync admin
// console reset-password` runs in another process (and the other hub in an HA
// pair is another process), so the epoch cache of this process cannot be
// refreshed by the writer. A stolen cookie must not survive the reset.
func TestSec_SessionDiesImmediatelyWhenEpochBumpedElsewhere(t *testing.T) {
	t.Parallel()
	pool := testutil.NewMigratedDB(t, "hub")
	clk := newTestClock()
	a := newTestAuth(t, pool, clk, 42, silentLogger(), nil)
	seedCredentials(t, pool, "admin", "1", false)
	cookie := directCookie(t, "admin", "1", clk.Now().Add(time.Hour), false)

	if rec, _, _, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", cookie, false)); rec.Code != http.StatusOK || !ok {
		t.Fatalf("baseline status = %d ok = %v, want 200", rec.Code, ok)
	}
	if _, err := pool.Exec(context.Background(), `UPDATE hs_meta SET value = '2' WHERE key = 'console_session_epoch'`); err != nil {
		t.Fatalf("bump epoch: %v", err)
	}
	if rec, _, _, ok := serveRequire(a, cookieRequest(http.MethodGet, "/console/api/me", cookie, false)); rec.Code != http.StatusUnauthorized || ok {
		t.Fatalf("stale-epoch cookie status = %d ok = %v, want 401 false immediately after the bump", rec.Code, ok)
	}
}

// TestSec_InitialGateNotBypassedByEncodedSlash: the forced-change gate matched
// the DECODED path by suffix, so GET /spokes/x%2Fapi%2Fme (one path segment for
// the router, "/api/me" suffix after decoding) was treated as GET /me.
func TestSec_InitialGateNotBypassedByEncodedSlash(t *testing.T) {
	t.Parallel()
	pool := testutil.NewMigratedDB(t, "hub")
	clk := newTestClock()
	a := newTestAuth(t, pool, clk, 43, silentLogger(), nil)
	seedCredentials(t, pool, "admin", "1", true)
	cookie := directCookie(t, "admin", "1", clk.Now().Add(time.Hour), true)

	for _, target := range []string{
		"/console/api/spokes/x%2Fapi%2Fme",
		"/console/api/spokes/x%2fapi%2fme",
		"/console/api/overview",
	} {
		rec, _, _, ok := serveRequire(a, cookieRequest(http.MethodGet, target, cookie, false))
		if rec.Code != http.StatusForbidden || ok {
			t.Errorf("GET %s while the initial password is unchanged: status = %d ok = %v, want 403 false", target, rec.Code, ok)
		}
	}
	// The real endpoints stay reachable.
	for _, tc := range []struct{ method, target string }{
		{http.MethodGet, "/console/api/me"},
		{http.MethodPost, "/console/api/logout"},
		{http.MethodPost, "/console/api/credentials"},
	} {
		if rec, _, _, ok := serveRequire(a, cookieRequest(tc.method, tc.target, cookie, true)); rec.Code != http.StatusOK || !ok {
			t.Errorf("%s %s during the initial gate: status = %d ok = %v, want 200", tc.method, tc.target, rec.Code, ok)
		}
	}
}
