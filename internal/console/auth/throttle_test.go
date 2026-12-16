package auth

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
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

// TestSec_ThrottleUsernameVariantsShareOneBucket: the per-user bucket used the
// raw username, so "admin", "Admin", "ADMIN" and "admin " each got their own 5
// attempts. Case and surrounding space must not create new buckets.
func TestSec_ThrottleUsernameVariantsShareOneBucket(t *testing.T) {
	_, t0 := newThrottleClock()
	th := newThrottleWithMax(128)
	ip := "203.0.113.5"
	for _, u := range []string{"admin", "Admin", "ADMIN", " aDmin", "admin\t"} {
		th.fail(t0, ip, u)
	}
	for _, u := range []string{"admin", "ADMIN", "  Admin  "} {
		if !th.blocked(t0, ip, u) {
			t.Errorf("5 failures spread over case/space variants did not block %q", u)
		}
	}
	if th.blocked(t0, ip, "bob") {
		t.Error("an unrelated username is blocked by the admin variants")
	}
}

// TestSec_ThrottleKeysAreBounded: usernames come from a request body of up to
// 1 MiB. They must not be stored verbatim as map keys (4096 entries of 1 MiB
// is 4 GiB). Names that can never match a stored username share one bucket.
func TestSec_ThrottleKeysAreBounded(t *testing.T) {
	_, t0 := newThrottleClock()
	th := newThrottleWithMax(64)
	huge := strings.Repeat("x", 1<<20)
	th.fail(t0, "203.0.113.5", huge)
	th.fail(t0, "203.0.113.5", "ünï\x00code")
	th.fail(t0, "203.0.113.5", "")
	th.mu.Lock()
	defer th.mu.Unlock()
	for k := range th.entries {
		if len(k.user) > maxUsernameLen {
			t.Fatalf("throttle key holds a %d byte username, want <= %d", len(k.user), maxUsernameLen)
		}
	}
}

// TestSec_ThrottleIPv6RotationWithinPrefix: a client owning a /64 can use 2^64
// source addresses, so a per-address window is no window. IPv6 buckets are per
// /64 and IPv4-mapped addresses equal their IPv4 form.
func TestSec_ThrottleIPv6RotationWithinPrefix(t *testing.T) {
	_, t0 := newThrottleClock()
	th := newThrottleWithMax(256)
	for i := 0; i < throttleIPLimit; i++ {
		th.fail(t0, fmt.Sprintf("2001:db8:1:2::%x", i+1), fmt.Sprintf("user%d", i))
	}
	if !th.blocked(t0, "2001:db8:1:2:ffff:ffff:ffff:ffff", "fresh") {
		t.Error("an address in the same /64 is not blocked")
	}
	if th.blocked(t0, "2001:db8:1:3::1", "fresh") {
		t.Error("an address in another /64 is blocked")
	}

	th2 := newThrottleWithMax(256)
	for i := 0; i < throttleUserLimit; i++ {
		th2.fail(t0, "203.0.113.5", "alice")
	}
	if !th2.blocked(t0, "::ffff:203.0.113.5", "alice") {
		t.Error("IPv4-mapped IPv6 form is a different bucket from the IPv4 address")
	}
}

// TestSec_ThrottleReserveIsAtomic: blocked() followed by fail() leaves a window
// in which concurrent requests all pass the check. reserve() checks and
// records in one critical section.
func TestSec_ThrottleReserveIsAtomic(t *testing.T) {
	_, t0 := newThrottleClock()
	th := newThrottleWithMax(128)
	var granted atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if th.reserve(t0, "203.0.113.5", "admin") {
				granted.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := granted.Load(); got != throttleUserLimit {
		t.Fatalf("reserve granted %d attempts, want exactly %d", got, throttleUserLimit)
	}
	if th.reserve(t0, "203.0.113.5", "admin") {
		t.Fatal("reserve granted an attempt while blocked")
	}
}

// TestSec_ThrottleRefund: a verified login must not keep its reservation, or
// the legitimate admin would burn the per-IP budget by logging in.
func TestSec_ThrottleRefund(t *testing.T) {
	_, t0 := newThrottleClock()
	th := newThrottleWithMax(128)
	for i := 0; i < 3*throttleIPLimit; i++ {
		if !th.reserve(t0, "203.0.113.5", "admin") {
			t.Fatalf("attempt %d refused although every earlier attempt was refunded", i)
		}
		th.refund(t0, "203.0.113.5", "admin")
	}
	if th.size() != 0 {
		t.Fatalf("throttle holds %d entries after refunds, want 0", th.size())
	}
}
