//go:build integration

package restore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/google/uuid"

	"hubsync/internal/admin"
	"hubsync/internal/wire"
)

func saleUnionProblem(ctx context.Context, h *restoreHub, spokes []*restoreSpoke, perSpoke int) (bool, string) {
	total := int64(0)
	for _, s := range spokes {
		storeID := 1
		if s.nodeID == "store2" {
			storeID = 2
		}
		spCount, spSum, err := digestNoFail(ctx, s.pool, "public.sale", "", "store_id, sale_id")
		if err != nil {
			return false, err.Error()
		}
		hbCount, hbSum, err := digestNoFail(ctx, h.pool, "public.sale",
			fmt.Sprintf("WHERE store_id = %d", storeID), "store_id, sale_id")
		if err != nil {
			return false, err.Error()
		}
		if spCount != int64(perSpoke) || hbCount != spCount || hbSum != spSum {
			return false, fmt.Sprintf("%s hub=(%d,%s) spoke=(%d,%s) want rows=%d",
				s.nodeID, hbCount, hbSum, spCount, spSum, perSpoke)
		}
		total += hbCount
	}
	var hubTotal int64
	if err := h.pool.QueryRow(ctx, `SELECT count(*) FROM public.sale`).Scan(&hubTotal); err != nil {
		return false, fmt.Sprintf("read hub sale count: %v", err)
	}
	wantTotal := int64(len(spokes) * perSpoke)
	if hubTotal != wantTotal {
		return false, fmt.Sprintf("hub sale total=%d want %d", hubTotal, wantTotal)
	}
	return true, ""
}

func productEqualityProblem(ctx context.Context, h *restoreHub, spokes []*restoreSpoke) (bool, string) {
	hpCount, hpSum, err := digestNoFail(ctx, h.pool, "public.product", "", "product_id")
	if err != nil {
		return false, err.Error()
	}
	for _, s := range spokes {
		spCount, spSum, err := digestNoFail(ctx, s.pool, "public.product", "", "product_id")
		if err != nil {
			return false, err.Error()
		}
		if spCount != hpCount || spSum != hpSum {
			return false, fmt.Sprintf("%s product=(%d,%s) hub=(%d,%s)",
				s.nodeID, spCount, spSum, hpCount, hpSum)
		}
	}
	return true, ""
}

func waitCondition(t testing.TB, timeout time.Duration, what string, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last string
	for {
		ok, problem := cond()
		if ok {
			return
		}
		last = problem
		if time.Now().After(deadline) {
			t.Fatalf("%s: not satisfied within %s: %s", what, timeout, last)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func pushBatchBody(t testing.TB, batchID uuid.UUID, nodeID, channel string, c, seq int64, table, op, pkJSON, rowJSON string) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	hdr := wire.Header{
		BatchID:       batchID,
		Node:          nodeID,
		Channel:       channel,
		SchemaVersion: 1,
		FromNo:        c - 1,
		ToNo:          c,
		TxnCount:      1,
		RowCount:      1,
	}
	if err := enc.WriteHeader(&hdr); err != nil {
		t.Fatalf("write header: %v", err)
	}
	if err := enc.WriteRow(&wire.Row{
		C:      c,
		Seq:    seq,
		Origin: nodeID,
		T:      table,
		Op:     op,
		PK:     json.RawMessage(pkJSON),
		Row:    json.RawMessage(rowJSON),
	}); err != nil {
		t.Fatalf("write row: %v", err)
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("flush batch: %v", err)
	}
	return buf.Bytes()
}

func postPush(t testing.TB, hubURL, nodeID, token, channel string, body []byte) (int, string, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		hubURL+"/v1/push?channel="+url.QueryEscape(channel), bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new push request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", nodeID)
	req.Header.Set("Content-Type", "application/x-ndjson")
	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("post push: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read push response: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, "", string(raw)
	}
	var parsed struct {
		Result string `json:"result"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("decode push response %q: %v", raw, err)
	}
	return resp.StatusCode, parsed.Result, string(raw)
}

func assertHubLacksPhaseBSpokes(t testing.TB, ctx context.Context, h *restoreHub, spokes []*restoreSpoke) {
	t.Helper()
	if got := restoreQueryInt(t, ctx, h.pool,
		`SELECT count(*) FROM public.sale WHERE sale_id >= 1001`); got != 0 {
		t.Fatalf("restored hub has %d Phase B spoke rows, want 0", got)
	}
	if got := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.sale`); got != 500 {
		t.Fatalf("restored hub sale rows = %d, want Phase A 500", got)
	}
	for _, s := range spokes {
		if got := restoreQueryInt(t, ctx, s.pool, `SELECT count(*) FROM public.sale`); got != 500 {
			t.Fatalf("%s sale rows after hub restore = %d, want 500", s.nodeID, got)
		}
	}
}

func TestRestore1_RewindThenConverge(t *testing.T) {
	ctx := context.Background()
	h := newRestoreHub(t)
	spokes := []*restoreSpoke{
		newRestoreSpoke(t, ctx, h, "store1"),
		newRestoreSpoke(t, ctx, h, "store2"),
	}
	h.start(t)
	for _, s := range spokes {
		s.startAgent(t, h.url)
	}
	for _, s := range spokes {
		restoreWaitSpokeReady(t, ctx, h, s, restoreLoadTimeout)
	}

	// Phase A: spoke-owned sales on both spokes and hub-owned catalog changes.
	writeSales(t, ctx, spokes[0].pool, 1, 1, restoreRowsPerSpokePerPhase)
	writeSales(t, ctx, spokes[1].pool, 2, 1, restoreRowsPerSpokePerPhase)
	writeCatalogPhaseA(t, ctx, h.pool)
	waitClusterQuiesced(t, ctx, h, spokes, 2, restoreRowsPerSpokePerPhase, 20,
		restoreQuiesceTimeout, "phase A")

	// Snapshot point timestamp from the hub database clock, after quiescence.
	// Small sleeps bound Phase B transaction start times strictly after it.
	time.Sleep(150 * time.Millisecond)
	var snapTS time.Time
	if err := h.pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&snapTS); err != nil {
		t.Fatalf("read snapshot timestamp: %v", err)
	}
	snapTS = snapTS.UTC()
	phaseAProductCount, phaseAProductSum := restoreDigest(t, ctx, h.pool, "public.product", "", "product_id")
	phaseASaleCount := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.sale`)
	phaseAHubApplied := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM hs_applied_batch`)
	phaseAHubCursor := map[string]int64{}
	phaseASpokeCursor := map[string]int64{}
	for _, s := range spokes {
		phaseAHubCursor[s.nodeID] = restoreQueryInt(t, ctx, h.pool,
			`SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = 'catalog'), 0)`, s.nodeID)
		phaseASpokeCursor[s.nodeID] = restoreQueryInt(t, ctx, s.pool,
			`SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = 'trading'), 0)`)
	}
	if phaseASaleCount != 500 {
		t.Fatalf("phase A hub sale count = %d, want 500", phaseASaleCount)
	}

	// Snapshot the hub database at the end of Phase A. The snapshot is a
	// same-server database copy (CREATE DATABASE ... TEMPLATE) taken with the
	// hub and its pool stopped. It is not a PITR base backup + WAL replay
	// because the shared test server runs with fsync=off and no WAL archive,
	// and testcontainers has no portable pg_basebackup path; the template copy
	// reproduces the exact state at the snapshot point for the rewind/reload
	// semantics under test. See the report: PITR with WAL replay: not run.
	snapName := h.dbName + "_snap"
	restoreDropDatabaseQuiet(h.adminDSN, snapName)
	t.Cleanup(func() { restoreDropDatabaseQuiet(h.adminDSN, snapName) })
	for _, s := range spokes {
		s.stopAgent(t, true)
	}
	h.snapshot(t, ctx, snapName)
	helloAfter := time.Now().UTC()
	for _, s := range spokes {
		s.startAgent(t, h.url)
	}
	waitFor(t, restoreQuiesceTimeout, "agents hello after snapshot", func() (bool, error) {
		for _, s := range spokes {
			var seen bool
			if err := h.pool.QueryRow(ctx,
				`SELECT last_seen > $2 FROM hs_node WHERE node_id = $1`, s.nodeID, helloAfter).Scan(&seen); err != nil {
				return false, err
			}
			if !seen {
				return false, nil
			}
		}
		return true, nil
	})
	time.Sleep(150 * time.Millisecond)

	// Phase B: more spoke rows and hub catalog changes; all acked and synced.
	writeSales(t, ctx, spokes[0].pool, 1, 1001, restoreRowsPerSpokePerPhase)
	writeSales(t, ctx, spokes[1].pool, 2, 1001, restoreRowsPerSpokePerPhase)
	writeCatalogPhaseB(t, ctx, h.pool)
	waitClusterQuiesced(t, ctx, h, spokes, 2, 2*restoreRowsPerSpokePerPhase, 40,
		restoreQuiesceTimeout, "phase B")
	_, phaseBProductSum := restoreDigest(t, ctx, h.pool, "public.product", "", "product_id")
	phaseBHubSaleCount := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.sale`)
	if phaseBHubSaleCount != 1000 {
		t.Fatalf("phase B hub sale count = %d, want 1000", phaseBHubSaleCount)
	}
	for _, s := range spokes {
		phaseBCursor := restoreQueryInt(t, ctx, s.pool,
			`SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = 'trading'), 0)`)
		if phaseBCursor <= phaseASpokeCursor[s.nodeID] {
			t.Fatalf("%s push cursor after phase B = %d, want > phase A %d",
				s.nodeID, phaseBCursor, phaseASpokeCursor[s.nodeID])
		}
	}

	// Phase C: stop the hub, replace its database with the Phase A snapshot.
	for _, s := range spokes {
		s.stopAgent(t, true)
	}
	h.restoreFromSnapshot(t, ctx, snapName)

	// The expected post-restore state: the hub lost Phase B spoke rows and
	// Phase B catalog rows; the spokes still have both and their push cursors
	// are ahead of what the restored hub holds.
	assertHubLacksPhaseBSpokes(t, ctx, h, spokes)
	if got := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.product`); got != phaseAProductCount {
		t.Fatalf("restored hub product rows = %d, want Phase A %d", got, phaseAProductCount)
	}
	if _, got := restoreDigest(t, ctx, h.pool, "public.product", "", "product_id"); got != phaseAProductSum {
		t.Fatalf("restored hub product digest = %s, want Phase A %s", got, phaseAProductSum)
	}
	if got := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM hs_applied_batch`); got != phaseAHubApplied {
		t.Fatalf("restored hub hs_applied_batch rows = %d, want Phase A %d", got, phaseAHubApplied)
	}
	for _, s := range spokes {
		if got := restoreQueryInt(t, ctx, h.pool,
			`SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = 'catalog'), 0)`,
			s.nodeID); got != phaseAHubCursor[s.nodeID] {
			t.Fatalf("restored hub catalog cursor for %s = %d, want Phase A %d",
				s.nodeID, got, phaseAHubCursor[s.nodeID])
		}
		if got := restoreQueryInt(t, ctx, s.pool,
			`SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = 'trading'), 0)`); got <= phaseASpokeCursor[s.nodeID] {
			t.Fatalf("%s push cursor after hub restore = %d, want > Phase A %d",
				s.nodeID, got, phaseASpokeCursor[s.nodeID])
		}
	}

	// Phase D: refusals, then rewind each spoke's push cursor locally
	// (--local) and the hub's send cursor per node (--node) to the snapshot TS.
	refusals := []struct {
		name    string
		node    string
		to      time.Time
		wantErr error
	}{
		{"forward target", "store1", time.Now().UTC().Add(time.Hour), admin.ErrRewindForward},
		{"unknown node", "store-unknown", snapTS, admin.ErrNodeNotFound},
		{"hub node", "hub", snapTS, admin.ErrNodeNotFound},
	}
	for _, tc := range refusals {
		_, err := admin.Rewind(ctx, h.pool, tc.node, tc.to, "restore-rehearsal")
		restoreRequireErrIs(t, err, tc.wantErr, tc.name)
	}
	_, err := admin.RewindLocal(ctx, spokes[0].pool, time.Now().UTC().Add(time.Hour), "restore-rehearsal")
	restoreRequireErrIs(t, err, admin.ErrRewindForward, "local forward target")
	_, err = admin.RewindLocal(ctx, h.pool, snapTS, "restore-rehearsal")
	restoreRequireErrIs(t, err, admin.ErrNotSpoke, "local against hub database")

	for _, s := range spokes {
		res, err := admin.Rewind(ctx, h.pool, s.nodeID, snapTS, "restore-rehearsal")
		if err != nil {
			t.Fatalf("admin.Rewind(%s, %s): %v", s.nodeID, snapTS.Format(time.RFC3339), err)
		}
		t.Logf("hub rewind --node %s to %s: batches_reset=%d cursor_changes=%v",
			s.nodeID, snapTS.Format(time.RFC3339), res.BatchesReset, res.Channels)
	}
	for _, s := range spokes {
		res, err := admin.RewindLocal(ctx, s.pool, snapTS, "restore-rehearsal")
		if err != nil {
			t.Fatalf("admin.RewindLocal(%s, %s): %v", s.nodeID, snapTS.Format(time.RFC3339), err)
		}
		t.Logf("local rewind %s to %s: batches_reset=%d truncated=%v cursor_changes=%v",
			s.nodeID, snapTS.Format(time.RFC3339), res.BatchesReset, res.Truncated, res.Channels)
		if res.Truncated {
			t.Fatalf("local rewind %s unexpectedly truncated channels=%v", s.nodeID, res.TruncatedChannels)
		}
		rc, ok := res.Channels[restoreChannelTrading]
		if !ok {
			t.Fatalf("local rewind %s did not move trading cursor: %+v", s.nodeID, res)
		}
		if rc.To != phaseASpokeCursor[s.nodeID] || rc.From <= rc.To {
			t.Fatalf("local rewind %s trading cursor = %d -> %d, want -> Phase A %d from higher",
				s.nodeID, rc.From, rc.To, phaseASpokeCursor[s.nodeID])
		}
	}

	// Hub-origin Phase B changes were lost by the restore. The operator
	// re-applies those writes on the restored hub; they must reach the spokes.
	writeCatalogPhaseB(t, ctx, h.pool)
	if got := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.product`); got != 40 {
		t.Fatalf("hub product rows after operator re-apply = %d, want 40", got)
	}
	if _, got := restoreDigest(t, ctx, h.pool, "public.product", "", "product_id"); got != phaseBProductSum {
		t.Fatalf("hub product digest after operator re-apply = %s, want original Phase B %s",
			got, phaseBProductSum)
	}

	// Let agents reconnect and resend/apply. Start them after the operator
	// actions so every queued batch is retried normally.
	for _, s := range spokes {
		s.startAgent(t, h.url)
	}
	waitCondition(t, restoreQuiesceTimeout, "hub-origin Phase B re-applied to spokes",
		func() (bool, string) { return productEqualityProblem(ctx, h, spokes) })

	// Local rewind reset each spoke's push cursor to the Phase A boundary and
	// deleted its later batches, so the spoke agents re-push Phase B sales and
	// the restored hub regains the full spoke-owned union.
	waitCondition(t, restoreQuiesceTimeout, "hub regains Phase B spoke-owned rows after local rewind",
		func() (bool, string) { return saleUnionProblem(ctx, h, spokes, 2*restoreRowsPerSpokePerPhase) })
	t.Logf("local rewind on each spoke re-pushed Phase B rows; hub converged to the union")

	// Final convergence assertions: exact row counts and checksums, no loss,
	// duplicates absorbed.
	if got := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.sale`); got != 1000 {
		t.Errorf("final hub sale rows = %d, want 1000 (no loss, no duplicate rows)", got)
	}
	if ok, problem := saleUnionProblem(ctx, h, spokes, 2*restoreRowsPerSpokePerPhase); !ok {
		t.Errorf("final hub != union of spoke-owned sales: %s", problem)
	}
	if ok, problem := productEqualityProblem(ctx, h, spokes); !ok {
		t.Errorf("final hub-origin product not equal on spokes: %s", problem)
	}
	if _, sum := restoreDigest(t, ctx, h.pool, "public.product", "", "product_id"); sum != phaseBProductSum {
		t.Errorf("final hub product digest = %s, want Phase B %s", sum, phaseBProductSum)
	}
	for _, s := range spokes {
		if got := restoreQueryInt(t, ctx, s.pool, `SELECT count(*) FROM public.sale`); got != 500 {
			t.Errorf("%s final sale rows = %d, want 500", s.nodeID, got)
		}
	}
	restoreWaitSpokePushDrained(t, ctx, spokes[0], restoreQuiesceTimeout)
	restoreWaitSpokePushDrained(t, ctx, spokes[1], restoreQuiesceTimeout)
	waitFor(t, restoreQuiesceTimeout, "final hub cursors caught up", func() (bool, error) {
		var maxNo int64
		if err := h.pool.QueryRow(ctx, `
			SELECT coalesce(max(commit_no), 0) FROM hs_txn
			 WHERE channel = 'catalog' AND commit_no IS NOT NULL`).Scan(&maxNo); err != nil {
			return false, err
		}
		for _, s := range spokes {
			var cur int64
			if err := h.pool.QueryRow(ctx, `
				SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = 'catalog'), 0)`,
				s.nodeID).Scan(&cur); err != nil {
				return false, err
			}
			if cur != maxNo {
				return false, nil
			}
		}
		return true, nil
	})
	restoreAssertNoDuplicateApplied(t, ctx, h.pool, "hub")
	for _, s := range spokes {
		restoreAssertNoDuplicateApplied(t, ctx, s.pool, s.nodeID)
		if got := restoreQueryInt(t, ctx, s.pool,
			`SELECT count(*) FROM hs_applied_batch WHERE peer = 'hub'`); got < 1 {
			t.Errorf("%s hs_applied_batch rows for hub = %d, want >= 1", s.nodeID, got)
		}
	}
	for _, s := range spokes {
		if got := restoreQueryInt(t, ctx, h.pool,
			`SELECT count(*) FROM hs_applied_batch WHERE peer = $1`, s.nodeID); got < 1 {
			t.Errorf("hub hs_applied_batch rows for %s = %d, want >= 1", s.nodeID, got)
		}
	}

	// Duplicate batch id delivered twice: second push must be harmless and
	// hs_applied_batch must hold one row for the pair.
	store1 := spokes[0]
	pkJSON := restoreQueryString(t, ctx, store1.pool,
		`SELECT jsonb_build_object('store_id', store_id, 'sale_id', sale_id)::text
		   FROM public.sale WHERE store_id = 1 AND sale_id = 1`)
	rowJSON := restoreQueryString(t, ctx, store1.pool,
		`SELECT to_jsonb(s)::text FROM public.sale s WHERE store_id = 1 AND sale_id = 1`)
	dupBatch := uuid.Must(uuid.NewV7())
	dupBody := pushBatchBody(t, dupBatch, store1.nodeID, restoreChannelTrading,
		1, 1, "public.sale", "I", pkJSON, rowJSON)
	status, result, raw := postPush(t, h.url, store1.nodeID, store1.token, restoreChannelTrading, dupBody)
	if status != http.StatusOK || result != "applied" {
		t.Fatalf("first duplicate push = (%d, %q), want (200, applied): %s", status, result, raw)
	}
	status, result, raw = postPush(t, h.url, store1.nodeID, store1.token, restoreChannelTrading, dupBody)
	if status != http.StatusOK || result != "duplicate" {
		t.Fatalf("second duplicate push = (%d, %q), want (200, duplicate): %s", status, result, raw)
	}
	if got := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.sale`); got != 1000 {
		t.Errorf("hub sale rows after duplicate batch = %d, want 1000", got)
	}
	if got := restoreQueryInt(t, ctx, h.pool,
		`SELECT count(*) FROM hs_applied_batch WHERE peer = $1 AND batch_id = $2`,
		store1.nodeID, dupBatch); got != 1 {
		t.Errorf("hs_applied_batch rows for replayed batch = %d, want 1", got)
	}
	restoreAssertNoDuplicateApplied(t, ctx, h.pool, "hub after duplicate replay")
}
