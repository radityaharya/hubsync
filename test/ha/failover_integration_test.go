//go:build integration

package ha

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TestHA1_FailoverNoLossNoDuplicate runs a real streaming-replication pair
// (async, docker kill of the primary, promote the standby), restarts the
// stateless in-process hub on the standby DSN and checks that unchanged
// in-process agents recover on their own.
//
// The primary is killed while both spokes are writing sales and the hub is
// locked out of synced tables, so every write after the pre-kill sync point is
// unacked on the spokes and must be resent. Hub-origin catalog writes are
// committed only before the sync point: with async replication, hub-origin
// writes committed after the standby's last replayed LSN are lost by design.
func TestHA1_FailoverNoLossNoDuplicate(t *testing.T) {
	p := startHAPair(t)
	stores := []string{haStore1, haStore2}
	tokens := p.bootstrapHub(stores)
	p.cloneStandby()

	hub := startHAHub(t, p.primaryHubDSN, p.hubPublicAddr(), p.hubAdminAddr())
	spokes := []*haSpoke{
		newHASpoke(t, haStore1, tokens[haStore1]),
		newHASpoke(t, haStore2, tokens[haStore2]),
	}
	for _, s := range spokes {
		s.start(t, p.hubURL())
	}
	waitSpokesConfigured(t, hub.pool, spokes, 3*time.Minute)

	// Continuous spoke traffic from before the sync point through the kill.
	writers := make(map[string]*saleWriter, len(spokes))
	for _, s := range spokes {
		writers[s.nodeID] = startSaleWriter(t, s, 5*time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond)

	// Hub-origin catalog changes, completed before the sync point.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	cw, err := writeCatalog(ctx, hub.pool, 1, 10)
	cancel()
	if err != nil {
		t.Fatalf("write hub catalog: %v", err)
	}

	// Freeze synced-table commits on the primary, then wait until the standby
	// has replayed every commit up to the primary's current LSN. Spoke writes
	// keep arriving but stay unacked on the spokes (the hub apply blocks on
	// the table lock), so they cannot be lost by an async ack.
	p.lockSyncedTables()
	p.syncReplication(t, 3*time.Minute)
	time.Sleep(500 * time.Millisecond)

	// Kill the primary in the middle of continuous spoke traffic.
	p.killPrimary()
	hub.stop(t)

	// Promote the standby and restart the stateless hub on the standby DSN at
	// the same addresses. The agents are untouched and keep the same URL.
	p.promote()
	recoveredSince := time.Now().UTC()
	newHub := startHAHub(t, p.standbyHubDSN, p.hubPublicAddr(), p.hubAdminAddr())
	waitAgentsRecovered(t, spokes, recoveredSince, 4*time.Minute)

	// Keep writing after recovery, then stop and let everything drain.
	time.Sleep(500 * time.Millisecond)
	expectedSales := make(map[string]int64, len(spokes))
	for _, s := range spokes {
		ids := writers[s.nodeID].stopAndCollect(t)
		expectedSales[s.nodeID] = int64(len(ids))
	}

	waitConverged(t, 5*time.Minute, newHub.pool, spokes, expectedSales, cw)

	// Every row exists identically and per-table checksums match (same logic
	// as `hubsync admin verify`).
	assertChecksumsEqual(t, newHub.pool, spokes)

	// Row counts equal the distinct committed writes: no duplicate effects.
	for _, s := range spokes {
		want := expectedSales[s.nodeID]
		assertRowCount(t, newHub.pool, fmt.Sprintf("hub sale rows for %s", s.nodeID),
			`SELECT count(*) FROM public.sale WHERE site_id = $1`, want, s.nodeID)
		assertRowCount(t, s.pool, fmt.Sprintf("%s local sale rows", s.nodeID),
			`SELECT count(*) FROM public.sale WHERE site_id = $1`, want, s.nodeID)
		assertRowCount(t, s.pool, fmt.Sprintf("%s product rows", s.nodeID),
			`SELECT count(*) FROM public.product`, int64(len(cw.productIDs)))
		assertRowCount(t, s.pool, fmt.Sprintf("%s price rows", s.nodeID),
			`SELECT count(*) FROM public.price WHERE store_id = $1`, int64(len(cw.priceIDs[s.nodeID])), s.nodeID)
	}
	assertRowCount(t, newHub.pool, "hub product rows",
		`SELECT count(*) FROM public.product`, int64(len(cw.productIDs)))
	assertRowCount(t, newHub.pool, "hub price rows",
		`SELECT count(*) FROM public.price`, int64(len(cw.productIDs)*2))
	assertRowCount(t, newHub.pool, "hub sale rows",
		`SELECT count(*) FROM public.sale`, expectedSales[haStore1]+expectedSales[haStore2])

	pools := map[string]*pgxpool.Pool{
		"hub":    newHub.pool,
		haStore1: spokes[0].pool,
		haStore2: spokes[1].pool,
	}
	assertNoOpenBatches(t, pools)
	assertNoDuplicateApplied(t, pools)
}

func mergeCatalog(a, b catalogWrites) catalogWrites {
	out := catalogWrites{
		productIDs: append(append([]int(nil), a.productIDs...), b.productIDs...),
		priceIDs:   make(map[string][]int),
	}
	for _, store := range []string{haStore1, haStore2} {
		out.priceIDs[store] = append(append([]int(nil), a.priceIDs[store]...), b.priceIDs[store]...)
	}
	return out
}

func haMaxCommitByChannel(t testing.TB, ctx context.Context, pool *pgxpool.Pool) map[string]int64 {
	t.Helper()
	rows, err := pool.Query(ctx,
		`SELECT channel, max(commit_no) FROM hs_txn WHERE commit_no IS NOT NULL GROUP BY channel`)
	if err != nil {
		t.Fatalf("max commit by channel: %v", err)
	}
	defer rows.Close()
	out := make(map[string]int64)
	for rows.Next() {
		var channel string
		var n int64
		if err := rows.Scan(&channel, &n); err != nil {
			t.Fatalf("scan max commit: %v", err)
		}
		out[channel] = n
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read max commit: %v", err)
	}
	return out
}

// haCommitListByChannel returns every non-null commit_no per channel in
// ascending order.
func haCommitListByChannel(t testing.TB, ctx context.Context, pool *pgxpool.Pool) map[string][]int64 {
	t.Helper()
	rows, err := pool.Query(ctx,
		`SELECT channel, commit_no FROM hs_txn WHERE commit_no IS NOT NULL ORDER BY channel, commit_no`)
	if err != nil {
		t.Fatalf("commit list by channel: %v", err)
	}
	defer rows.Close()
	out := make(map[string][]int64)
	for rows.Next() {
		var channel string
		var n int64
		if err := rows.Scan(&channel, &n); err != nil {
			t.Fatalf("scan commit list: %v", err)
		}
		out[channel] = append(out[channel], n)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read commit list: %v", err)
	}
	return out
}

func haCursors(t testing.TB, ctx context.Context, pool *pgxpool.Pool) map[string]int64 {
	t.Helper()
	rows, err := pool.Query(ctx, `SELECT peer, channel, acked_no FROM hs_cursor`)
	if err != nil {
		t.Fatalf("cursor list: %v", err)
	}
	defer rows.Close()
	out := make(map[string]int64)
	for rows.Next() {
		var peer, channel string
		var n int64
		if err := rows.Scan(&peer, &channel, &n); err != nil {
			t.Fatalf("scan cursor: %v", err)
		}
		out[peer+"|"+channel] = n
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read cursors: %v", err)
	}
	return out
}

func haNextval(t testing.TB, ctx context.Context, pool *pgxpool.Pool) int64 {
	t.Helper()
	var v int64
	if err := pool.QueryRow(ctx, `SELECT nextval('hs_commit_seq')`).Scan(&v); err != nil {
		t.Fatalf("nextval(hs_commit_seq): %v", err)
	}
	return v
}

func maxInt64(m map[string]int64) int64 {
	var max int64
	for _, v := range m {
		if v > max {
			max = v
		}
	}
	return max
}

func assertCommitListMonotonic(t testing.TB, what string, got []int64) {
	t.Helper()
	seen := make(map[int64]bool, len(got))
	for i, n := range got {
		if seen[n] {
			t.Fatalf("%s reuses commit_no %d", what, n)
		}
		seen[n] = true
		if i > 0 && n <= got[i-1] {
			t.Fatalf("%s commit_no went backwards: %d after %d", what, n, got[i-1])
		}
	}
}

// assertHubBatchRangesMonotonic checks that hub-sent batches for each
// (peer, channel) never go backwards, never overlap and never reuse a range.
func assertHubBatchRangesMonotonic(t testing.TB, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	rows, err := pool.Query(ctx,
		`SELECT peer, channel, from_no, to_no FROM hs_batch ORDER BY peer, channel, to_no, from_no`)
	if err != nil {
		t.Fatalf("batch ranges: %v", err)
	}
	defer rows.Close()
	type key struct{ peer, channel string }
	prevTo := make(map[key]int64)
	for rows.Next() {
		var peer, channel string
		var fromNo, toNo int64
		if err := rows.Scan(&peer, &channel, &fromNo, &toNo); err != nil {
			t.Fatalf("scan batch range: %v", err)
		}
		k := key{peer, channel}
		if prev, ok := prevTo[k]; ok {
			if fromNo < prev {
				t.Fatalf("hub batch range %s/%s goes backwards: from_no=%d previous to_no=%d", peer, channel, fromNo, prev)
			}
			if toNo <= prev {
				t.Fatalf("hub batch range %s/%s reuses or rewinds to_no=%d previous to_no=%d", peer, channel, toNo, prev)
			}
		}
		prevTo[k] = toNo
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read batch ranges: %v", err)
	}
}

// TestHA2_CommitSeqGapAfterPromotion creates a commit-number gap on the
// primary, replicates it, promotes the standby and starts a new hub. It
// asserts nextval continues past the gap without reusing any acked number,
// no channel's commit numbers go backwards, and hub cursors pass the gap.
func TestHA2_CommitSeqGapAfterPromotion(t *testing.T) {
	p := startHAPair(t)
	stores := []string{haStore1, haStore2}
	tokens := p.bootstrapHub(stores)
	p.cloneStandby()

	hub := startHAHub(t, p.primaryHubDSN, p.hubPublicAddr(), p.hubAdminAddr())
	spokes := []*haSpoke{
		newHASpoke(t, haStore1, tokens[haStore1]),
		newHASpoke(t, haStore2, tokens[haStore2]),
	}
	for _, s := range spokes {
		s.start(t, p.hubURL())
	}
	waitSpokesConfigured(t, hub.pool, spokes, 3*time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	cw1, err := writeCatalog(ctx, hub.pool, 1, 5)
	if err != nil {
		cancel()
		t.Fatalf("write hub catalog: %v", err)
	}
	sales1, err := writeSales(ctx, spokes[0].pool, haStore1, 1, 10)
	if err != nil {
		cancel()
		t.Fatalf("write store1 sales: %v", err)
	}
	sales2, err := writeSales(ctx, spokes[1].pool, haStore2, 1, 10)
	cancel()
	if err != nil {
		t.Fatalf("write store2 sales: %v", err)
	}
	expectedSales := map[string]int64{
		haStore1: int64(len(sales1)),
		haStore2: int64(len(sales2)),
	}
	waitConverged(t, 5*time.Minute, hub.pool, spokes, expectedSales, cw1)

	// Everything is acked and committed; record the pre-failover state.
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Minute)
	oldCommits := haCommitListByChannel(t, ctx, hub.pool)
	oldSpokeCommits := make([]map[string][]int64, len(spokes))
	for i, s := range spokes {
		oldSpokeCommits[i] = haCommitListByChannel(t, ctx, s.pool)
	}
	oldCursors := haCursors(t, ctx, hub.pool)
	oldMaxAll := maxInt64(haMaxCommitByChannel(t, ctx, hub.pool))
	maxAcked := maxInt64(oldCursors)
	cancel()

	p.syncReplication(t, 3*time.Minute)

	// Create a gap by taking commit numbers directly on the primary (as an
	// aborted/crashed commit would) and let the standby replicate them.
	ctx, cancel = context.WithTimeout(context.Background(), time.Minute)
	gapVals := make([]int64, 0, 5)
	for i := 0; i < 5; i++ {
		gapVals = append(gapVals, haNextval(t, ctx, hub.pool))
	}
	cancel()
	gapMin, gapMax := gapVals[0], gapVals[len(gapVals)-1]
	if gapMin <= oldMaxAll {
		t.Fatalf("gap starts at %d, want > pre-failover max commit %d", gapMin, oldMaxAll)
	}
	if gapMax <= maxAcked {
		t.Fatalf("gap max %d, want > max acked cursor %d", gapMax, maxAcked)
	}
	p.syncReplication(t, 3*time.Minute)

	// Kill the primary, promote the standby, restart the stateless hub.
	p.killPrimary()
	hub.stop(t)
	p.promote()

	ctx, cancel = context.WithTimeout(context.Background(), time.Minute)
	conn, err := pgx.Connect(ctx, p.standbyHubDSN)
	if err != nil {
		cancel()
		t.Fatalf("connect promoted hub db: %v", err)
	}
	var seqVal int64
	var isCalled bool
	if err := conn.QueryRow(ctx, `SELECT last_value, is_called FROM hs_commit_seq`).Scan(&seqVal, &isCalled); err != nil {
		_ = conn.Close(ctx)
		cancel()
		t.Fatalf("read promoted hs_commit_seq: %v", err)
	}
	_ = conn.Close(ctx)
	// PostgreSQL pre-logs sequence values to WAL in small batches, so after
	// promotion last_value may be ahead of the pre-failover value. It must not
	// be behind the replicated gap (a peek was already consumed there).
	if !isCalled || seqVal < gapMax {
		cancel()
		t.Fatalf("promoted hs_commit_seq last_value=%d is_called=%v, want >= %d true", seqVal, isCalled, gapMax)
	}

	recoveredSince := time.Now().UTC()
	newHub := startHAHub(t, p.standbyHubDSN, p.hubPublicAddr(), p.hubAdminAddr())
	waitAgentsRecovered(t, spokes, recoveredSince, 4*time.Minute)

	// nextval on the promoted primary continues after the gap and never
	// reuses a number that was already acked by a peer.
	ctx, cancel = context.WithTimeout(context.Background(), time.Minute)
	postVal := haNextval(t, ctx, newHub.pool)
	if postVal <= gapMax {
		t.Fatalf("nextval after promotion = %d, want > gap max %d (commit sequence went backwards)", postVal, gapMax)
	}
	if postVal <= maxAcked {
		t.Fatalf("nextval after promotion = %d, want > max acked cursor %d (reused acked commit number)", postVal, maxAcked)
	}
	if postVal <= oldMaxAll {
		t.Fatalf("nextval after promotion = %d, want > pre-failover max commit %d", postVal, oldMaxAll)
	}
	cancel()

	// New hub-origin catalog and new spoke sales after promotion.
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Minute)
	cw2, err := writeCatalog(ctx, newHub.pool, 100, 3)
	if err != nil {
		cancel()
		t.Fatalf("write post-promotion hub catalog: %v", err)
	}
	sales3, err := writeSales(ctx, spokes[0].pool, haStore1, 11, 5)
	if err != nil {
		cancel()
		t.Fatalf("write post-promotion store1 sales: %v", err)
	}
	sales4, err := writeSales(ctx, spokes[1].pool, haStore2, 11, 5)
	cancel()
	if err != nil {
		t.Fatalf("write post-promotion store2 sales: %v", err)
	}
	expectedSales[haStore1] += int64(len(sales3))
	expectedSales[haStore2] += int64(len(sales4))
	cwAll := mergeCatalog(cw1, cw2)

	waitConverged(t, 5*time.Minute, newHub.pool, spokes, expectedSales, cwAll)

	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// No commit number went backwards or was reused on any channel: the old
	// list is an exact prefix of the new list and every new number is above
	// the gap.
	newCommits := haCommitListByChannel(t, ctx, newHub.pool)
	for channel, oldList := range oldCommits {
		assertCommitListMonotonic(t, "hub "+channel, oldList)
		newList, ok := newCommits[channel]
		if !ok {
			t.Fatalf("hub channel %s disappeared after promotion", channel)
		}
		if len(newList) <= len(oldList) {
			t.Fatalf("hub channel %s has no post-promotion commits: old=%d new=%d", channel, len(oldList), len(newList))
		}
		if !slices.Equal(newList[:len(oldList)], oldList) {
			t.Fatalf("hub channel %s old commit numbers changed:\nold=%v\nnew=%v", channel, oldList, newList[:len(oldList)])
		}
		prev := oldList[len(oldList)-1]
		for _, n := range newList[len(oldList):] {
			if n <= prev {
				t.Fatalf("hub channel %s commit_no went backwards/reused: %d after %d", channel, n, prev)
			}
			if n <= gapMax {
				t.Fatalf("hub channel %s new commit_no %d did not pass gap max %d", channel, n, gapMax)
			}
			prev = n
		}
		if prev < postVal+1 {
			t.Fatalf("hub channel %s max commit_no %d, want > post-promotion nextval %d", channel, prev, postVal)
		}
		for _, g := range gapVals {
			if slices.Contains(newList, g) {
				t.Fatalf("hub channel %s reused gap commit_no %d", channel, g)
			}
		}
	}
	nGapRows, err := haQueryInt(ctx, newHub.pool,
		`SELECT count(*) FROM hs_txn WHERE commit_no BETWEEN $1 AND $2`, gapMin, gapMax)
	if err != nil {
		t.Fatalf("gap hs_txn query: %v", err)
	}
	if nGapRows != 0 {
		t.Fatalf("hs_txn has %d rows with gap commit numbers %d..%d", nGapRows, gapMin, gapMax)
	}

	// Spoke-origin channels also never went backwards across the failover.
	for i, s := range spokes {
		now := haCommitListByChannel(t, ctx, s.pool)
		for channel, oldList := range oldSpokeCommits[i] {
			assertCommitListMonotonic(t, s.nodeID+" "+channel, oldList)
			newList, ok := now[channel]
			if !ok {
				t.Fatalf("%s channel %s disappeared after failover", s.nodeID, channel)
			}
			if len(newList) <= len(oldList) {
				t.Fatalf("%s channel %s has no post-failover commits", s.nodeID, channel)
			}
			if !slices.Equal(newList[:len(oldList)], oldList) {
				t.Fatalf("%s channel %s old commit numbers changed", s.nodeID, channel)
			}
			if newList[len(oldList)] <= oldList[len(oldList)-1] {
				t.Fatalf("%s channel %s commit_no went backwards: %d after %d",
					s.nodeID, channel, newList[len(oldList)], oldList[len(oldList)-1])
			}
		}
	}

	// Cursors pass the gap: the catalog cursor advanced from below the gap to
	// above it, to the new catalog commit max.
	newCursors := haCursors(t, ctx, newHub.pool)
	catalogMax := newCommits["catalog"]
	if len(catalogMax) == 0 {
		t.Fatal("no catalog commits after promotion")
	}
	lastCatalog := catalogMax[len(catalogMax)-1]
	for _, s := range spokes {
		k := s.nodeID + "|catalog"
		oldC, ok := oldCursors[k]
		if !ok {
			t.Fatalf("missing pre-failover cursor %s", k)
		}
		newC, ok := newCursors[k]
		if !ok {
			t.Fatalf("missing post-failover cursor %s", k)
		}
		if oldC >= gapMin {
			t.Fatalf("pre-failover cursor %s=%d, want < gap min %d", k, oldC, gapMin)
		}
		if newC <= gapMax {
			t.Fatalf("post-failover cursor %s=%d did not pass gap max %d", k, newC, gapMax)
		}
		if newC != lastCatalog {
			t.Fatalf("post-failover cursor %s=%d, want catalog max commit %d", k, newC, lastCatalog)
		}
		if newC < oldC {
			t.Fatalf("cursor %s went backwards: %d < %d", k, newC, oldC)
		}
	}
	assertHubBatchRangesMonotonic(t, ctx, newHub.pool)

	// Remaining HA invariants: identity, checksums, no stuck batch, no
	// duplicate applied effects and exact row counts.
	assertChecksumsEqual(t, newHub.pool, spokes)
	for _, s := range spokes {
		want := expectedSales[s.nodeID]
		assertRowCount(t, newHub.pool, fmt.Sprintf("hub sale rows for %s", s.nodeID),
			`SELECT count(*) FROM public.sale WHERE site_id = $1`, want, s.nodeID)
		assertRowCount(t, s.pool, fmt.Sprintf("%s product rows", s.nodeID),
			`SELECT count(*) FROM public.product`, int64(len(cwAll.productIDs)))
		assertRowCount(t, s.pool, fmt.Sprintf("%s price rows", s.nodeID),
			`SELECT count(*) FROM public.price WHERE store_id = $1`, int64(len(cwAll.priceIDs[s.nodeID])), s.nodeID)
	}
	assertRowCount(t, newHub.pool, "hub product rows",
		`SELECT count(*) FROM public.product`, int64(len(cwAll.productIDs)))
	assertRowCount(t, newHub.pool, "hub price rows",
		`SELECT count(*) FROM public.price`, int64(len(cwAll.productIDs)*2))

	pools := map[string]*pgxpool.Pool{
		"hub":    newHub.pool,
		haStore1: spokes[0].pool,
		haStore2: spokes[1].pool,
	}
	assertNoOpenBatches(t, pools)
	assertNoDuplicateApplied(t, pools)

}
