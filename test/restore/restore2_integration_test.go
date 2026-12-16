//go:build integration

package restore

import (
	"context"
	"strconv"
	"testing"
	"time"

	"hubsync/internal/verify"
)

func waitDigestSame(
	t testing.TB,
	ctx context.Context,
	timeout time.Duration,
	what string,
	pair func() (countA int64, sumA string, countB int64, sumB string, err error),
) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last string
	for {
		aCount, aSum, bCount, bSum, err := pair()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if aCount == bCount && aSum == bSum {
			return
		}
		last = "side A=(" + strconv.FormatInt(aCount, 10) + "," + aSum + ") side B=(" +
			strconv.FormatInt(bCount, 10) + "," + bSum + ")"
		if time.Now().After(deadline) {
			t.Fatalf("%s: not equal within %s: %s", what, timeout, last)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestRestore2_SpokeRestoredFromBackup(t *testing.T) {
	ctx := context.Background()
	h := newRestoreHub(t)
	s := newRestoreSpoke(t, ctx, h, "store1")
	h.start(t)
	s.startAgent(t, h.url)
	restoreWaitSpokeReady(t, ctx, h, s, restoreLoadTimeout)

	// Phase A: establish hub-owned catalog and spoke-owned sales history.
	writeSales(t, ctx, s.pool, 1, 1, restoreRowsPerSpokePerPhase)
	writeCatalogPhaseA(t, ctx, h.pool)
	spokes := []*restoreSpoke{s}
	waitClusterQuiesced(t, ctx, h, spokes, 1, restoreRowsPerSpokePerPhase, 20,
		restoreQuiesceTimeout, "phase A")
	phaseAProductCount, phaseAProductSum := restoreDigest(t, ctx, s.pool, "public.product", "", "product_id")

	// Snapshot the spoke database at the end of Phase A with the agent and
	// its pool stopped, using the same-server database copy explained in
	// TestRestore1 (not PITR; PITR with WAL replay: not run).
	snapName := s.dbName + "_snap"
	restoreDropDatabaseQuiet(s.adminDSN, snapName)
	t.Cleanup(func() { restoreDropDatabaseQuiet(s.adminDSN, snapName) })
	s.stopAgent(t, true)
	s.snapshot(t, ctx, snapName)
	helloAfter := time.Now().UTC()
	s.startAgent(t, h.url)
	waitFor(t, restoreQuiesceTimeout, "agent hello after spoke snapshot", func() (bool, error) {
		var seen bool
		if err := h.pool.QueryRow(ctx,
			`SELECT last_seen > $2 FROM hs_node WHERE node_id = $1`, s.nodeID, helloAfter).Scan(&seen); err != nil {
			return false, err
		}
		return seen, nil
	})
	time.Sleep(150 * time.Millisecond)

	// Phase B: hub gains hub-owned rows and the spoke gains more sales; all
	// acked and synced before the spoke is restored from its older backup.
	writeSales(t, ctx, s.pool, 1, 1001, restoreRowsPerSpokePerPhase)
	writeCatalogPhaseB(t, ctx, h.pool)
	waitClusterQuiesced(t, ctx, h, spokes, 1, 2*restoreRowsPerSpokePerPhase, 40,
		restoreQuiesceTimeout, "phase B")
	hubProductSumBefore := func() string {
		_, sum := restoreDigest(t, ctx, h.pool, "public.product", "", "product_id")
		return sum
	}()
	hubSaleSumBefore := func() string {
		_, sum := restoreDigest(t, ctx, h.pool, "public.sale", "", "store_id, sale_id")
		return sum
	}()
	if got := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.sale`); got != 500 {
		t.Fatalf("phase B hub sale rows = %d, want 500", got)
	}
	if got := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.sale WHERE sale_id >= 1001`); got != 250 {
		t.Fatalf("phase B hub has %d late spoke sale rows, want 250", got)
	}

	// Restore the spoke from the Phase A snapshot. The restored spoke is
	// stale for both hub-owned tables and its own later sales.
	s.restoreFromSnapshot(t, ctx, snapName)
	if got := restoreQueryInt(t, ctx, s.pool, `SELECT count(*) FROM public.product`); got != phaseAProductCount {
		t.Fatalf("restored spoke product rows = %d, want Phase A %d", got, phaseAProductCount)
	}
	if _, sum := restoreDigest(t, ctx, s.pool, "public.product", "", "product_id"); sum != phaseAProductSum {
		t.Fatalf("restored spoke product digest = %s, want Phase A %s", sum, phaseAProductSum)
	}
	if got := restoreQueryInt(t, ctx, s.pool, `SELECT count(*) FROM public.sale`); got != 250 {
		t.Fatalf("restored spoke sale rows = %d, want Phase A 250", got)
	}
	if got := restoreQueryInt(t, ctx, s.pool, `SELECT count(*) FROM public.sale WHERE sale_id >= 1001`); got != 0 {
		t.Fatalf("restored spoke has %d Phase B sale rows, want 0", got)
	}
	if got := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.sale`); got != 500 {
		t.Fatalf("hub sale rows after spoke restore = %d, want 500 (hub keeps history)", got)
	}

	// Operator runs admin node reload on the hub. On the next hello the agent
	// snapshot-loads hub-owned tables and ends active.
	restoreRunNodeReload(t, ctx, h, s.nodeID)
	s.startAgent(t, h.url)
	restoreWaitNodeActive(t, ctx, h.pool, s.nodeID, restoreLoadTimeout)
	restoreWaitNodeActive(t, ctx, s.pool, s.nodeID, restoreLoadTimeout)
	waitDigestSame(t, ctx, restoreLoadTimeout, "reloaded spoke product == hub",
		func() (int64, string, int64, string, error) {
			hc, hs, err := digestNoFail(ctx, h.pool, "public.product", "", "product_id")
			if err != nil {
				return 0, "", 0, "", err
			}
			sc, ss, err := digestNoFail(ctx, s.pool, "public.product", "", "product_id")
			if err != nil {
				return 0, "", 0, "", err
			}
			return hc, hs, sc, ss, nil
		})
	rep, err := verify.Compare(ctx, h.pool, s.pool, verify.Options{Tables: []string{"public.product"}})
	if err != nil {
		t.Fatalf("verify Compare product after reload: %v", err)
	}
	if !rep.Equal() {
		t.Fatalf("verify product after reload not equal: %+v", rep.Tables)
	}
	if _, sum := restoreDigest(t, ctx, h.pool, "public.product", "", "product_id"); sum != hubProductSumBefore {
		t.Fatalf("hub product digest after reload = %s, want %s", sum, hubProductSumBefore)
	}

	// Reload must not touch the hub's spoke-owned history: the hub still has
	// all 500 sales including the 250 the restored spoke no longer has.
	if got := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.sale`); got != 500 {
		t.Fatalf("hub sale rows after reload = %d, want 500", got)
	}
	if got := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.sale WHERE sale_id >= 1001`); got != 250 {
		t.Fatalf("hub lost spoke-owned Phase B history after reload: late rows = %d, want 250", got)
	}
	if got := restoreQueryInt(t, ctx, s.pool, `SELECT count(*) FROM public.sale`); got != 250 {
		t.Fatalf("reloaded spoke sale rows = %d, want own 250 (load only replaces hub-owned tables)", got)
	}

	// Backfill from the restored spoke re-emits the 250 rows it still has.
	// The hub absorbs the duplicates (upserts) and keeps its full history.
	hubAppliedBefore := restoreQueryInt(t, ctx, h.pool,
		`SELECT count(*) FROM hs_applied_batch WHERE peer = $1`, s.nodeID)
	res := restoreRunBackfill(t, ctx, s, "public.sale")
	if res.Rows != 250 || res.Chunks != 1 {
		t.Fatalf("backfill public.sale = %+v, want rows=250 chunks=1", res)
	}
	waitFor(t, restoreQuiesceTimeout, "backfill batch applied on hub", func() (bool, error) {
		var n int64
		if err := h.pool.QueryRow(ctx,
			`SELECT count(*) FROM hs_applied_batch WHERE peer = $1`, s.nodeID).Scan(&n); err != nil {
			return false, err
		}
		return n > hubAppliedBefore, nil
	})
	restoreWaitSpokePushDrained(t, ctx, s, restoreQuiesceTimeout)

	if got := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.sale`); got != 500 {
		t.Fatalf("hub sale rows after backfill = %d, want 500 (duplicates absorbed)", got)
	}
	if got := restoreQueryInt(t, ctx, h.pool, `SELECT count(*) FROM public.sale WHERE sale_id >= 1001`); got != 250 {
		t.Fatalf("hub late sale rows after backfill = %d, want 250", got)
	}
	if _, sum := restoreDigest(t, ctx, h.pool, "public.sale", "", "store_id, sale_id"); sum != hubSaleSumBefore {
		t.Fatalf("hub sale digest changed after backfill duplicate rows: got %s want %s", sum, hubSaleSumBefore)
	}
	if got := restoreQueryInt(t, ctx, s.pool, `SELECT count(*) FROM public.sale`); got != 250 {
		t.Fatalf("spoke sale rows after backfill = %d, want 250", got)
	}
	restoreAssertNoDuplicateApplied(t, ctx, h.pool, "hub")
	restoreAssertNoDuplicateApplied(t, ctx, s.pool, s.nodeID)
}
