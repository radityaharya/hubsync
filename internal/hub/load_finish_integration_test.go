//go:build integration

package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"hubsync/internal/admin"
	"hubsync/internal/hub"
)

// Bug A1: when a previously synced node has an unacked 'sent' (or 'ready')
// hs_batch row and reloads (for example after janitor/outbox marks needs_load),
// POST /v1/load/finish must retire the stale open batches so the next /v1/pull
// never replays pre-snapshot commits over the freshly loaded snapshot.
func TestLoadFinish_RetiresStaleSentBatch(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	setupLoadSchema(t, hubPool)
	registerLoadConfig(t, hubPool)
	loadExec(t, hubPool, `INSERT INTO hs_meta (key, value) VALUES ('schema_version', '11')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	installer := admin.NewCaptureInstaller(hubPool)
	for _, table := range []string{"public.product", "public.price"} {
		if err := installer.Install(ctx, table); err != nil {
			t.Fatalf("capture install %s: %v", table, err)
		}
	}
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store2", "store", loadTestToken2); err != nil {
		t.Fatalf("register store2: %v", err)
	}
	loadExec(t, hubPool, `UPDATE hs_node SET status = 'active' WHERE node_id IN ('store1', 'store2')`)

	// Commit 1: product 1 = v1. Both stores pull it, leaving open 'sent' batches.
	loadExec(t, hubPool, `INSERT INTO public.product (product_id, sku, name) VALUES (1, 'sku-1', 'v1')`)
	resp1 := pullITDo(t, http.MethodGet, hubURL+"/v1/pull?channel=catalog", "store1", loadTestToken, "identity", nil)
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("initial store1 pull status = %d, want 200", resp1.StatusCode)
	}
	staleHdr, _ := pullITDecode(t, resp1)

	resp2 := pullITDo(t, http.MethodGet, hubURL+"/v1/pull?channel=catalog", "store2", loadTestToken2, "identity", nil)
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("initial store2 pull status = %d, want 200", resp2.StatusCode)
	}
	store2Hdr, _ := pullITDecode(t, resp2)

	// Also seed an acked historical batch for store1 (must be preserved) and a
	// stale 'ready' batch on another channel (must be retired too).
	ackedID := uuid.Must(uuid.NewV7())
	loadExec(t, hubPool, `INSERT INTO hs_batch
		(batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, acked_at)
		VALUES ($1, 'store1', 'catalog', 0, 0, 0, 0, 'acked', now())`, ackedID)
	legacyID := uuid.Must(uuid.NewV7())
	loadExec(t, hubPool, `INSERT INTO hs_batch
		(batch_id, peer, channel, from_no, to_no, txn_count, row_count, status)
		VALUES ($1, 'store1', 'legacy', 0, 1, 1, 1, 'ready')`, legacyID)

	// Commit 2: newer state on hub that will be captured in the reload snapshot.
	loadExec(t, hubPool, `UPDATE public.product SET name = 'v2' WHERE product_id = 1`)

	// Simulate janitor/outbox marking store1 needs_load without deleting open batches.
	loadExec(t, hubPool, `UPDATE hs_node SET status = 'needs_load' WHERE node_id = 'store1'`)

	begin := postLoadBegin(t, hubURL, loadTestToken, "store1")
	k := begin.Channels["catalog"]
	if k <= staleHdr.ToNo {
		t.Fatalf("snapshot K = %d, want > stale to_no %d", k, staleHdr.ToNo)
	}
	if code, body := postLoadFinish(t, hubURL, loadTestToken, "store1", begin.LoadID); code != http.StatusOK {
		t.Fatalf("load finish status = %d: %s", code, body)
	}

	// Open batches for store1 must be gone; store1's acked batch and store2's
	// open batch must be untouched.
	var openCount int
	if err := hubPool.QueryRow(ctx, `SELECT count(*) FROM hs_batch
		WHERE peer = 'store1' AND status IN ('ready', 'sent', 'failed')`).Scan(&openCount); err != nil {
		t.Fatalf("count open batches: %v", err)
	}
	if openCount != 0 {
		t.Fatalf("store1 open hs_batch count after load finish = %d, want 0", openCount)
	}
	var ackedCount int
	if err := hubPool.QueryRow(ctx, `SELECT count(*) FROM hs_batch WHERE batch_id = $1`, ackedID).Scan(&ackedCount); err != nil {
		t.Fatalf("count acked batch: %v", err)
	}
	if ackedCount != 1 {
		t.Fatalf("store1 acked hs_batch count = %d, want 1", ackedCount)
	}
	var store2Count int
	if err := hubPool.QueryRow(ctx, `SELECT count(*) FROM hs_batch WHERE batch_id = $1 AND status = 'sent'`, store2Hdr.BatchID).Scan(&store2Count); err != nil {
		t.Fatalf("count store2 batch: %v", err)
	}
	if store2Count != 1 {
		t.Fatalf("store2 open hs_batch count = %d, want 1", store2Count)
	}

	// Immediately after reload finish (no commits > K), pull must return 204,
	// NOT the stale pre-snapshot batch with 'v1'.
	afterEmpty := pullITDo(t, http.MethodGet, hubURL+"/v1/pull?channel=catalog", "store1", loadTestToken, "identity", nil)
	defer func() { _ = afterEmpty.Body.Close() }()
	if afterEmpty.StatusCode != http.StatusNoContent {
		t.Fatalf("pull after reload finish with no new commits status = %d, want 204", afterEmpty.StatusCode)
	}

	// Write commit 3 (> K) and verify pull serves ONLY commit 3.
	loadExec(t, hubPool, `UPDATE public.product SET name = 'v3' WHERE product_id = 1`)
	afterWrite := pullITDo(t, http.MethodGet, hubURL+"/v1/pull?channel=catalog", "store1", loadTestToken, "identity", nil)
	if afterWrite.StatusCode != http.StatusOK {
		t.Fatalf("pull after post-snapshot write status = %d, want 200", afterWrite.StatusCode)
	}
	hdr, rows := pullITDecode(t, afterWrite)
	if hdr.BatchID == staleHdr.BatchID {
		t.Fatalf("pull returned stale pre-reload batch %s", hdr.BatchID)
	}
	if hdr.FromNo != k {
		t.Fatalf("post-reload batch from_no = %d, want K=%d", hdr.FromNo, k)
	}
	if len(rows) != 1 || !strings.Contains(string(rows[0].Row), `"v3"`) {
		t.Fatalf("post-reload batch rows = %+v, want single v3 row", rows)
	}
}

// Bug A2: when a previously synced node had a 'failed' hs_batch row with
// attempts > max_attempts (channel blocked), completing a snapshot reload must
// retire it so post-snapshot commits are served instead of returning 204
// forever.
func TestLoadFinish_RetiresStaleFailedBlockedBatch(t *testing.T) {
	_, hubPool, hubURL := startLoadHub(t, func(o *hub.Options) { o.MaxAttempts = 2 })
	setupLoadSchema(t, hubPool)
	registerLoadConfig(t, hubPool)
	loadExec(t, hubPool, `INSERT INTO hs_meta (key, value) VALUES ('schema_version', '11')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	installer := admin.NewCaptureInstaller(hubPool)
	for _, table := range []string{"public.product", "public.price"} {
		if err := installer.Install(context.Background(), table); err != nil {
			t.Fatalf("capture install %s: %v", table, err)
		}
	}
	if err := admin.RegisterNodeWithToken(context.Background(), hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	loadExec(t, hubPool, `UPDATE hs_node SET status = 'active' WHERE node_id = 'store1'`)

	// Commit 1: pull and fail it 3 times (> max_attempts=2) so the channel blocks.
	loadExec(t, hubPool, `INSERT INTO public.product (product_id, sku, name) VALUES (1, 'sku-1', 'bad-v1')`)
	resp := pullITDo(t, http.MethodGet, hubURL+"/v1/pull?channel=catalog", "store1", loadTestToken, "identity", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("pull status = %d, want 200", resp.StatusCode)
	}
	failedHdr, _ := pullITDecode(t, resp)

	ackPayload, _ := json.Marshal(map[string]string{
		"batch_id": failedHdr.BatchID.String(),
		"result":   "failed",
		"error":    "apply failed",
	})
	for i := 0; i < 3; i++ {
		ackResp := pullITDo(t, http.MethodPost, hubURL+"/v1/ack", "store1", loadTestToken, "identity", ackPayload)
		_ = ackResp.Body.Close()
		if ackResp.StatusCode != http.StatusOK {
			t.Fatalf("failed ack %d status = %d, want 200", i+1, ackResp.StatusCode)
		}
	}
	// Confirm channel is blocked (204) before reload.
	blockedResp := pullITDo(t, http.MethodGet, hubURL+"/v1/pull?channel=catalog", "store1", loadTestToken, "identity", nil)
	_ = blockedResp.Body.Close()
	if blockedResp.StatusCode != http.StatusNoContent {
		t.Fatalf("blocked pull status = %d, want 204", blockedResp.StatusCode)
	}

	// Simulate needs_load (e.g. janitor/outbox) without deleting hs_batch, then reload.
	loadExec(t, hubPool, `UPDATE hs_node SET status = 'needs_load' WHERE node_id = 'store1'`)
	begin := postLoadBegin(t, hubURL, loadTestToken, "store1")
	k := begin.Channels["catalog"]
	if code, body := postLoadFinish(t, hubURL, loadTestToken, "store1", begin.LoadID); code != http.StatusOK {
		t.Fatalf("load finish status = %d: %s", code, body)
	}

	// Write a post-snapshot commit (> K) and verify the channel is unblocked.
	loadExec(t, hubPool, `UPDATE public.product SET name = 'post-reload' WHERE product_id = 1`)
	afterResp := pullITDo(t, http.MethodGet, hubURL+"/v1/pull?channel=catalog", "store1", loadTestToken, "identity", nil)
	if afterResp.StatusCode != http.StatusOK {
		_ = afterResp.Body.Close()
		t.Fatalf("pull after reload finish status = %d, want 200 (channel must not remain locked out)", afterResp.StatusCode)
	}
	hdr, rows := pullITDecode(t, afterResp)
	if hdr.FromNo != k {
		t.Fatalf("post-reload batch from_no = %d, want K=%d", hdr.FromNo, k)
	}
	if len(rows) != 1 || !strings.Contains(string(rows[0].Row), `"post-reload"`) {
		t.Fatalf("post-reload batch rows = %+v, want post-reload row", rows)
	}
}

// Bug B: if an operator transitions a node out of 'loading' while a snapshot
// load is in progress (to disabled, blocked, needs_load, or active),
// POST /v1/load/finish must reject the finish, preserve the operator's status,
// leave cursors untouched, and release the held snapshot session immediately.
func TestLoadFinish_RejectsNonLoadingStatusAndPreservesState(t *testing.T) {
	cases := []struct {
		name       string
		status     string
		wantHTTP   int
		wantCode   string
	}{
		{"disabled", "disabled", http.StatusForbidden, "node_blocked"},
		{"blocked", "blocked", http.StatusForbidden, "node_blocked"},
		{"needs_load", "needs_load", http.StatusConflict, "reload_required"},
		{"active", "active", http.StatusBadRequest, "bad_batch"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			_, hubPool, hubURL := startLoadHub(t, func(o *hub.Options) { o.MaxConcurrentLoads = 1 })
			setupLoadSchema(t, hubPool)
			registerLoadConfig(t, hubPool)
			if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
				t.Fatalf("register store1: %v", err)
			}
			if err := admin.RegisterNodeWithToken(ctx, hubPool, "store2", "store", loadTestToken2); err != nil {
				t.Fatalf("register store2: %v", err)
			}

			begin := postLoadBegin(t, hubURL, loadTestToken, "store1")
			waitForCondition(t, 3*time.Second, "held snapshot after begin", func() bool { return idleInTxnCount(t, hubPool) == 1 })

			// Operator changes node status while the load is running.
			loadExec(t, hubPool, `UPDATE hs_node SET status = $1 WHERE node_id = 'store1'`, tc.status)

			code, body := postLoadFinish(t, hubURL, loadTestToken, "store1", begin.LoadID)
			if code != tc.wantHTTP {
				t.Fatalf("finish status = %d, want %d: %s", code, tc.wantHTTP, body)
			}
			envl := decodeEnvelope(t, body)
			if envl.Error.Code != tc.wantCode {
				t.Fatalf("finish error code = %q, want %q (%s)", envl.Error.Code, tc.wantCode, body)
			}

			// Operator's status must be preserved.
			if got := nodeStatus(t, hubPool, "store1"); got != tc.status {
				t.Fatalf("node status after rejected finish = %q, want %q", got, tc.status)
			}

			// Cursor must not have been written.
			var curCount int
			if err := hubPool.QueryRow(ctx, `SELECT count(*) FROM hs_cursor WHERE peer = 'store1'`).Scan(&curCount); err != nil {
				t.Fatalf("count cursors: %v", err)
			}
			if curCount != 0 {
				t.Fatalf("hs_cursor count after rejected finish = %d, want 0", curCount)
			}

			// Held snapshot must be released cleanly, not leaked until TTL.
			waitForCondition(t, 3*time.Second, "snapshot released after rejected finish", func() bool { return idleInTxnCount(t, hubPool) == 0 })

			// A rejected load must NOT be recorded as finished (idempotency must not turn it into 200).
			if retryCode, retryBody := postLoadFinish(t, hubURL, loadTestToken, "store1", begin.LoadID); retryCode != http.StatusNotFound {
				t.Fatalf("retry rejected finish status = %d, want 404: %s", retryCode, retryBody)
			}

			// MaxConcurrentLoads=1 slot must be free for store2.
			begin2 := postLoadBegin(t, hubURL, loadTestToken2, "store2")
			if begin2.LoadID == "" {
				t.Fatal("store2 begin returned empty load_id after store1 finish rejection")
			}
			if finCode, finBody := postLoadFinish(t, hubURL, loadTestToken2, "store2", begin2.LoadID); finCode != http.StatusOK {
				t.Fatalf("store2 finish status = %d: %s", finCode, finBody)
			}
		})
	}
}

// Verify that an idempotent retry of an already-succeeded POST /v1/load/finish
// still returns 200 without overwriting a subsequent operator status change.
func TestLoadFinish_IdempotentRetryPreservesLaterOperatorStatus(t *testing.T) {
	ctx := context.Background()
	_, hubPool, hubURL := startLoadHub(t, nil)
	setupLoadSchema(t, hubPool)
	registerLoadConfig(t, hubPool)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}

	begin := postLoadBegin(t, hubURL, loadTestToken, "store1")
	if code, body := postLoadFinish(t, hubURL, loadTestToken, "store1", begin.LoadID); code != http.StatusOK {
		t.Fatalf("first finish status = %d: %s", code, body)
	}
	if got := nodeStatus(t, hubPool, "store1"); got != "active" {
		t.Fatalf("status after first finish = %q, want active", got)
	}

	// Operator disables node after load completed.
	loadExec(t, hubPool, `UPDATE hs_node SET status = 'disabled' WHERE node_id = 'store1'`)

	// Retried finish within the 1-minute idempotency window succeeds without
	// touching hs_node.status.
	if code, body := postLoadFinish(t, hubURL, loadTestToken, "store1", begin.LoadID); code != http.StatusOK {
		t.Fatalf("idempotent finish status = %d, want 200: %s", code, body)
	}
	if got := nodeStatus(t, hubPool, "store1"); got != "disabled" {
		t.Fatalf("status after idempotent finish = %q, want disabled", got)
	}
}
