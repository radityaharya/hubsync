//go:build integration

package hub_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"hubsync/internal/hub"
)

func TestPush_ChannelBacklogLimitUsesHubOutboxBacklog(t *testing.T) {
	env := admissionStartHub(t, 1, nil, func(o *hub.Options) {
		o.ChannelBacklogLimit = 100
	})
	ctx := context.Background()
	admissionSeedSchema(t, env.pool, 0, 0)

	const token = "backlog-limit-token-store1-0123456789"
	admissionRegisterNode(t, env.pool, "store1", token)

	// One committed hub transaction with 101 rows waiting for the active peer.
	// The commit-ticket trigger rewrites row_count on insert, so seed the
	// backlog fields with a follow-up update.
	admissionExec(t, env.pool, `INSERT INTO hs_txn (channel) VALUES ('stocktake')`)
	admissionExec(t, env.pool, `UPDATE hs_txn SET commit_no = 999, row_count = 101 WHERE channel = 'stocktake'`)
	var backlog int64
	if err := env.pool.QueryRow(ctx, `WITH peers AS (
  SELECT node_id FROM hs_node WHERE node_group = 'store' AND status = 'active'
)
SELECT COALESCE(SUM(t.row_count), 0)::bigint
FROM peers p
LEFT JOIN hs_cursor c ON c.peer = p.node_id AND c.channel = $1
LEFT JOIN hs_txn t ON t.channel = $1 AND t.commit_no IS NOT NULL AND t.commit_no > COALESCE(c.acked_no, 0)`, "stocktake").Scan(&backlog); err != nil {
		t.Fatalf("backlog query: %v", err)
	}
	if backlog != 101 {
		t.Fatalf("seeded backlog = %d, want 101", backlog)
	}

	client := &http.Client{Timeout: 5 * time.Second}
	body := admissionBody(t, "store1", "stocktake", "public.stocktake_line", 1)
	res, err := admissionPostPush(ctx, client, env.hub.URL, token, "store1", "stocktake", body)
	if err != nil {
		t.Fatalf("push over backlog limit: %v", err)
	}
	if res.status != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429 (body: %s)", res.status, res.raw)
	}
	if res.env.Error.Code != "channel_busy" || res.env.Error.RetryAfterS != 2 {
		t.Fatalf("error = %+v, want channel_busy retry_after_s=2", res.env.Error)
	}
	var applied int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM public.stocktake_line`).Scan(&applied); err != nil {
		t.Fatalf("count stocktake_line: %v", err)
	}
	if applied != 0 {
		t.Fatalf("rows applied over backlog limit = %d, want 0", applied)
	}

	// Acking the hub outbox backlog drains the channel below the limit.
	admissionExec(t, env.pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', 'stocktake', 999)`)
	res, err = admissionPostPush(ctx, client, env.hub.URL, token, "store1", "stocktake", body)
	if err != nil {
		t.Fatalf("push after drain: %v", err)
	}
	if res.status != http.StatusOK {
		t.Fatalf("status after drain = %d, want 200 (body: %s)", res.status, res.raw)
	}
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM public.stocktake_line`).Scan(&applied); err != nil {
		t.Fatalf("count stocktake_line after drain: %v", err)
	}
	if applied != 1 {
		t.Fatalf("rows applied after drain = %d, want 1", applied)
	}
}
