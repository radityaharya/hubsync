//go:build integration

package hub_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"hubsync/internal/clock"
	"hubsync/internal/hub"
)

func TestPush_ChannelBacklogLimitIsPerStoreAndCached(t *testing.T) {
	fake := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	env := admissionStartHub(t, 1, fake, func(o *hub.Options) {
		o.ChannelBacklogLimit = 100
	})
	ctx := context.Background()
	admissionSeedSchema(t, env.pool, 0, 0)

	const (
		token1 = "backlog-limit-token-store1-0123456789"
		token2 = "backlog-limit-token-store2-0123456789"
	)
	admissionRegisterNode(t, env.pool, "store1", token1)
	admissionRegisterNode(t, env.pool, "store2", token2)

	// One committed hub transaction with 101 rows waiting for store1 (no
	// cursor yet). store2 has already acked it, so its own backlog is 0.
	// The commit-ticket trigger rewrites row_count on insert, so seed the
	// backlog fields with a follow-up update.
	admissionExec(t, env.pool, `INSERT INTO hs_txn (channel) VALUES ('stocktake')`)
	admissionExec(t, env.pool, `UPDATE hs_txn SET commit_no = 999, row_count = 101 WHERE channel = 'stocktake'`)
	admissionExec(t, env.pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store2', 'stocktake', 999)`)

	client := &http.Client{Timeout: 5 * time.Second}

	// A slow store's backlog must not throttle another store's push.
	res, err := admissionPostPush(ctx, client, env.hub.URL, token2, "store2", "stocktake",
		admissionBody(t, "store2", "stocktake", "public.stocktake_line", 2))
	if err != nil {
		t.Fatalf("store2 push: %v", err)
	}
	if res.status != http.StatusOK {
		t.Fatalf("store2 push status = %d, want 200 (body: %s)", res.status, res.raw)
	}

	// store1's own backlog (101) exceeds the limit (100).
	res, err = admissionPostPush(ctx, client, env.hub.URL, token1, "store1", "stocktake",
		admissionBody(t, "store1", "stocktake", "public.stocktake_line", 1))
	if err != nil {
		t.Fatalf("store1 push over backlog limit: %v", err)
	}
	if res.status != http.StatusTooManyRequests {
		t.Fatalf("store1 status = %d, want 429 (body: %s)", res.status, res.raw)
	}
	if res.env.Error.Code != "channel_busy" || res.env.Error.RetryAfterS != 30 {
		t.Fatalf("store1 error = %+v, want channel_busy retry_after_s=30", res.env.Error)
	}
	var applied int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM public.stocktake_line`).Scan(&applied); err != nil {
		t.Fatalf("count stocktake_line: %v", err)
	}
	if applied != 1 {
		t.Fatalf("rows applied = %d, want 1 (only store2)", applied)
	}

	// Ack store1's backlog. The cached rejection holds for the short TTL, so a
	// burst of retries does not query PostgreSQL per push.
	admissionExec(t, env.pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', 'stocktake', 999)`)
	res, err = admissionPostPush(ctx, client, env.hub.URL, token1, "store1", "stocktake",
		admissionBody(t, "store1", "stocktake", "public.stocktake_line", 1))
	if err != nil {
		t.Fatalf("cached store1 push: %v", err)
	}
	if res.status != http.StatusTooManyRequests {
		t.Fatalf("store1 cached status = %d, want 429", res.status)
	}

	fake.Advance(6 * time.Second)
	res, err = admissionPostPush(ctx, client, env.hub.URL, token1, "store1", "stocktake",
		admissionBody(t, "store1", "stocktake", "public.stocktake_line", 1))
	if err != nil {
		t.Fatalf("store1 push after drain: %v", err)
	}
	if res.status != http.StatusOK {
		t.Fatalf("store1 status after drain = %d, want 200 (body: %s)", res.status, res.raw)
	}
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM public.stocktake_line`).Scan(&applied); err != nil {
		t.Fatalf("count stocktake_line after drain: %v", err)
	}
	if applied != 2 {
		t.Fatalf("rows applied after drain = %d, want 2", applied)
	}
}
