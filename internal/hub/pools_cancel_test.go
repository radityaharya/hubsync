package hub

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/wire"
)

// A caller that went away while it waited for a control slot is not a busy
// hub: the lookup must report the cancellation, not a 429 with a retry hint.
func TestLimitedLookup_TokenHashReportsCancellationNotBusy(t *testing.T) {
	pools, err := newDBPools(1, 1, 1, 1, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("newDBPools: %v", err)
	}
	hold, ok := pools.tryAcquire(classControl)
	if !ok {
		t.Fatal("failed to hold the control slot")
	}
	defer hold()
	limited := newLimitedLookup(&recordingLookup{tokenHash: HashToken("tok"), status: "active"}, pools)

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(30*time.Millisecond, cancel)
	_, _, err = limited.TokenHash(ctx, "store1")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("TokenHash after cancel = %v, want context.Canceled", err)
	}
	if status, _ := wire.Status(err); status == http.StatusTooManyRequests {
		t.Fatalf("a cancelled wait was reported as 429")
	}
}
