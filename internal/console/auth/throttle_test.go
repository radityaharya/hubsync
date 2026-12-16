package auth

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hubsync/internal/clock"
)

func newThrottleClock() (*clock.Fake, time.Time) {
	t0 := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	return &clock.Fake{T: t0}, t0
}

func TestConsoleAuth_ThrottleWindow(t *testing.T) {
	cases := []struct {
		name  string
		limit int
	}{
		{"per user", throttleUserLimit},
		{"per ip overall", throttleIPLimit},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, t0 := newThrottleClock()
			th := newThrottleWithMax(128)

			if tc.limit == throttleUserLimit {
				for i := 0; i < tc.limit; i++ {
					if th.blocked(t0, "203.0.113.5", "alice") {
						t.Fatalf("blocked before %d failures (attempt %d)", tc.limit, i+1)
					}
					th.fail(t0, "203.0.113.5", "alice")
				}
				if !th.blocked(t0, "203.0.113.5", "alice") {
					t.Fatalf("not blocked after %d failures", tc.limit)
				}
				// Another username on the same IP and alice from another IP
				// are under their limits.
				if th.blocked(t0, "203.0.113.5", "bob") {
					t.Fatal("bob blocked by alice's user failures")
				}
				if th.blocked(t0, "198.51.100.7", "alice") {
					t.Fatal("alice blocked from another IP")
				}
			} else {
				for u := 0; u < 4; u++ {
					user := fmt.Sprintf("user%d", u)
					for i := 0; i < throttleUserLimit; i++ {
						th.fail(t0, "203.0.113.5", user)
					}
				}
				if !th.blocked(t0, "203.0.113.5", "fresh") {
					t.Fatalf("not blocked after %d IP-wide failures", tc.limit)
				}
				if th.blocked(t0, "198.51.100.7", "fresh") {
					t.Fatal("other IP blocked by 203.0.113.5 failures")
				}
			}

			// Just inside the window the block holds.
			thNow := t0.Add(throttleWindow - time.Second)
			if !th.blocked(thNow, "203.0.113.5", "alice") {
				t.Fatal("unblocked one second before the window elapsed")
			}
			// At the window boundary the failures are old enough.
			atBoundary := t0.Add(throttleWindow)
			if th.blocked(atBoundary, "203.0.113.5", "alice") {
				t.Fatal("still blocked at the window boundary")
			}
		})
	}
}

func TestConsoleAuth_ThrottleBound(t *testing.T) {
	clk, _ := newThrottleClock()
	th := newThrottleWithMax(8)
	now := clk.Now()

	// 20 failures for one IP/user, then plenty of other entries to force
	// eviction of the oldest key.
	for i := 0; i < throttleIPLimit; i++ {
		th.fail(now, "10.0.0.1", "alice")
	}
	if !th.blocked(now, "10.0.0.1", "alice") {
		t.Fatal("expected initial IP to be blocked")
	}
	for i := 0; i < 40; i++ {
		now = now.Add(time.Second)
		th.fail(now, fmt.Sprintf("10.0.1.%d", i), "user")
	}
	if got := th.size(); got > 8 {
		t.Fatalf("throttle entries = %d, want <= 8", got)
	}
	if th.size() == 0 {
		t.Fatal("throttle entries are empty")
	}
	// The oldest entry was evicted, so the original block no longer holds.
	if th.blocked(now, "10.0.0.1", "alice") {
		t.Fatal("oldest entry was not evicted at the bound")
	}

	// Expired entries are pruned instead of growing the map.
	later := now.Add(throttleWindow + time.Minute)
	if th.blocked(later, "10.0.2.1", "user") {
		t.Fatal("unexpected fresh block")
	}
	if got := th.size(); got > 8 {
		t.Fatalf("throttle entries after prune = %d, want <= 8", got)
	}
	if def := newThrottle(); def.max != throttleMaxEntries {
		t.Fatalf("default throttle bound = %d, want %d", def.max, throttleMaxEntries)
	}
}

func TestConsoleAuth_ThrottleRetryAfter(t *testing.T) {
	_, t0 := newThrottleClock()
	th := newThrottleWithMax(128)
	for i := 0; i < throttleUserLimit; i++ {
		th.fail(t0, "203.0.113.5", "alice")
	}
	at := t0.Add(90 * time.Second)
	want := throttleWindow - 90*time.Second
	if got := th.retryAfter(at, "203.0.113.5"); got != want {
		t.Fatalf("retryAfter = %v, want %v", got, want)
	}
	if got := th.retryAfter(at, "198.51.100.7"); got != 0 {
		t.Fatalf("retryAfter other IP = %v, want 0", got)
	}
	if got := th.retryAfter(t0.Add(throttleWindow), "203.0.113.5"); got != 0 {
		t.Fatalf("retryAfter after window = %v, want 0", got)
	}
}

func TestConsoleAuth_ThrottleSuccessClearsUser(t *testing.T) {
	_, t0 := newThrottleClock()
	th := newThrottleWithMax(128)
	for i := 0; i < throttleUserLimit-1; i++ {
		th.fail(t0, "203.0.113.5", "alice")
	}
	th.succeed(t0, "203.0.113.5", "alice")
	for i := 0; i < throttleUserLimit-1; i++ {
		if th.blocked(t0, "203.0.113.5", "alice") {
			t.Fatalf("user blocked after success cleared failures (attempt %d)", i+1)
		}
		th.fail(t0, "203.0.113.5", "alice")
	}
	if th.blocked(t0, "203.0.113.5", "alice") {
		t.Fatal("blocked after limit-1 failures following a success")
	}
	th.fail(t0, "203.0.113.5", "alice")
	if !th.blocked(t0, "203.0.113.5", "alice") {
		t.Fatal("not blocked after limit failures")
	}
}

func TestConsoleAuth_ThrottleRequestHelpers(t *testing.T) {
	clk, t0 := newThrottleClock()
	a := &Auth{clk: clk, throttle: newThrottleWithMax(32)}
	r := httptest.NewRequest(http.MethodPost, "/console/api/login", nil)
	r.RemoteAddr = "203.0.113.5:5555"
	r.Header.Set("X-Forwarded-For", "198.51.100.9")
	for i := 0; i < throttleUserLimit; i++ {
		a.throttle.fail(t0, clientIP(r), "alice")
	}
	clk.Advance(2 * time.Minute)
	if got := a.RetryAfter(r); got != throttleWindow-2*time.Minute {
		t.Fatalf("RetryAfter = %v, want %v", got, throttleWindow-2*time.Minute)
	}
	other := httptest.NewRequest(http.MethodPost, "/console/api/login", nil)
	other.RemoteAddr = "198.51.100.9:5555"
	if got := a.RetryAfter(other); got != 0 {
		t.Fatalf("RetryAfter other = %v, want 0 (must not trust X-Forwarded-For)", got)
	}
}
