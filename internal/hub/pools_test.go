package hub

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
)

type recordingLookup struct {
	tokenHash []byte
	status    string
	recorded  atomic.Int64
}

func (r *recordingLookup) TokenHash(context.Context, string) ([]byte, string, error) {
	return r.tokenHash, r.status, nil
}

func (r *recordingLookup) RecordTokenUse(context.Context, string, time.Time) {
	r.recorded.Add(1)
}

func TestDBPools_GaugeReturnsToZeroUnderContention(t *testing.T) {
	reg := prometheus.NewRegistry()
	pools, err := newDBPools(1, 1, 4, 1, reg)
	if err != nil {
		t.Fatalf("newDBPools: %v", err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				if rel, ok := pools.tryAcquire(classControl); ok {
					rel()
				}
			}
		}()
	}
	wg.Wait()
	if got := pools.inUse(classControl); got != 0 {
		t.Fatalf("inUse = %d, want 0", got)
	}
	if got := hubMetricValue(t, reg, "hubsync_db_pool_in_use", map[string]string{"class": "control"}); got != 0 {
		t.Fatalf("hubsync_db_pool_in_use = %v, want 0", got)
	}
}

func TestLimitedLookup_RecordTokenUseDoesNotCountSaturation(t *testing.T) {
	reg := prometheus.NewRegistry()
	pools, err := newDBPools(1, 1, 1, 1, reg)
	if err != nil {
		t.Fatalf("newDBPools: %v", err)
	}
	rel, ok := pools.tryAcquire(classControl)
	if !ok {
		t.Fatal("failed to hold sole control slot")
	}
	defer rel()

	inner := &recordingLookup{tokenHash: HashToken("tok"), status: "active"}
	limited := newLimitedLookup(inner, pools)
	rec, ok := limited.(TokenUsageRecorder)
	if !ok {
		t.Fatal("limitedLookup does not implement TokenUsageRecorder")
	}
	rec.RecordTokenUse(context.Background(), "store1", time.Now())

	if inner.recorded.Load() != 0 {
		t.Fatalf("RecordTokenUse ran while control pool was full")
	}
	if got := hubMetricValue(t, reg, "hubsync_db_pool_saturated_total", map[string]string{"class": "control"}); got != 0 {
		t.Fatalf("hubsync_db_pool_saturated_total = %v, want 0 for best-effort token use telemetry", got)
	}
}

func TestServer_MTLSFailureDoesNotRecordTokenUse(t *testing.T) {
	const token = "valid-bearer-token"
	lookup := &recordingLookup{tokenHash: HashToken(token), status: "active"}
	clk := &clock.Fake{T: time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)}
	s := newPushServer(t, nil, 1, "active")
	s.clock = clk
	s.requireClientCert = true
	s.lookup = lookup
	s.handler = s.buildHandler()
	req := httptest.NewRequest(http.MethodGet, "/v1/config", nil)
	req.Header.Set("X-Node-Id", "store1")
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 when client cert missing", rec.Code)
	}
	if got := lookup.recorded.Load(); got != 0 {
		t.Fatalf("RecordTokenUse called %d times on mTLS failure, want 0", got)
	}
}

func TestDBPools_AcquireWaitTakesASlotFreedWhileWaiting(t *testing.T) {
	pools, err := newDBPools(1, 1, 1, 1, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("newDBPools: %v", err)
	}
	hold, ok := pools.tryAcquire(classControl)
	if !ok {
		t.Fatal("first acquire failed")
	}
	held := make(chan struct{})
	go func() {
		defer close(held)
		time.Sleep(50 * time.Millisecond)
		hold()
	}()
	rel, ok := pools.acquireWait(context.Background(), classControl, 5*time.Second)
	if !ok {
		t.Fatal("acquireWait gave up although the slot was freed")
	}
	rel()
	rel()
	// hold frees the slot before it lowers the counter, so read the counter
	// only once hold has returned.
	<-held
	if got := pools.limits[classControl].inUse.Load(); got != 0 {
		t.Fatalf("in use = %d after release, want 0", got)
	}
}

func TestDBPools_AcquireWaitGivesUpAfterMaxWait(t *testing.T) {
	pools, err := newDBPools(1, 1, 1, 1, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("newDBPools: %v", err)
	}
	hold, _ := pools.tryAcquire(classControl)
	defer hold()
	start := time.Now()
	if _, ok := pools.acquireWait(context.Background(), classControl, 50*time.Millisecond); ok {
		t.Fatal("acquireWait took a slot that is held")
	}
	if d := time.Since(start); d < 40*time.Millisecond || d > 2*time.Second {
		t.Fatalf("acquireWait returned after %v, want about 50ms", d)
	}
}
