package hub

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hubsync/internal/clock"
)

// A burst of concurrent failed authentications must not all observe a full
// bucket before any failure is charged: checking and consuming the IP and
// (IP, node) budgets happen in one critical section.
func TestSecurity_AuthLimiter_ConcurrentFailuresRespectBudget(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	l := newAuthLimiter(&clock.Fake{T: t0})
	const (
		attempts = 200
		ip       = "203.0.113.9"
		node     = "store1"
	)
	start := make(chan struct{})
	var allowed atomic.Int64
	var rejectedMissingRetry atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ok, retry := l.consumeFailure(t0, ip, node)
			if ok {
				allowed.Add(1)
				return
			}
			if retry <= 0 {
				rejectedMissingRetry.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := allowed.Load(); got != defaultAuthPairCapacity {
		t.Fatalf("concurrent failures allowed = %d, want exactly pair capacity %v", got, defaultAuthPairCapacity)
	}
	if got := rejectedMissingRetry.Load(); got != 0 {
		t.Fatalf("%d rejected failures had no Retry-After duration", got)
	}

	// The pair bucket is empty (30 tokens charged against the 60-token IP
	// bucket), so the same pair is rejected without consuming the IP budget.
	if ok, _ := l.consumeFailure(t0, ip, node); ok {
		t.Fatal("failure allowed after pair budget was exhausted")
	}
	// A different node from the same IP can still spend the remaining 30 IP
	// tokens, after which the IP budget rejects every node.
	for i := 0; i < defaultAuthIPCapacity-defaultAuthPairCapacity; i++ {
		if ok, _ := l.consumeFailure(t0, ip, "store2"); !ok {
			t.Fatalf("IP failure %d rejected early", i+1)
		}
	}
	if ok, _ := l.consumeFailure(t0, ip, "store3"); ok {
		t.Fatal("failure allowed after IP budget was exhausted")
	}
}

// The auth middleware uses the atomic limiter: concurrent wrong-token requests
// from one address for one node produce at most the pair budget of 401s and
// answer the rest 429 channel_busy.
func TestAuth_ConcurrentFailuresCannotOutrunRateLimit(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: t0}
	const (
		node     = "store1"
		good     = "current-token-aaaa"
		attempts = 120
		ip       = "203.0.113.9:4444"
	)
	lookup := fakeLookup{nodes: map[string]fakeNode{node: {hash: HashToken(good), status: "active"}}}
	h := AuthWithClock(lookup, slog.New(slog.NewTextHandler(io.Discard, nil)), clk)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	var unauthorized, limited, other atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
			req.RemoteAddr = ip
			req.Header.Set("Authorization", "Bearer wrong-token")
			req.Header.Set("X-Node-Id", node)
			h.ServeHTTP(rec, req)
			switch rec.Code {
			case http.StatusUnauthorized:
				unauthorized.Add(1)
			case http.StatusTooManyRequests:
				limited.Add(1)
			default:
				other.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := unauthorized.Load(); got != defaultAuthPairCapacity {
		t.Fatalf("401 responses = %d, want exactly pair capacity %v", got, defaultAuthPairCapacity)
	}
	if got := limited.Load(); got != attempts-defaultAuthPairCapacity {
		t.Fatalf("429 responses = %d, want %d", got, attempts-defaultAuthPairCapacity)
	}
	if got := other.Load(); got != 0 {
		t.Fatalf("unexpected response statuses = %d", got)
	}
}
