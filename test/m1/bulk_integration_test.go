//go:build integration

// The spec's example domain is retail POS; stocktake = a store counting its
// stock, a bulk write of 100k+ rows in one transaction. The engine itself is
// domain-agnostic.

package m1_test

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/testutil"
)

const (
	bulkSiteID     = 1
	bulkTradingTxn = 200
)

type arrivalTracker struct {
	pool        *pgxpool.Pool
	wantBulk    int64
	wantTrading int
	ctx         context.Context
	cancel      context.CancelFunc
	done        chan struct{}
	stopOnce    sync.Once

	mu          sync.Mutex
	commitAt    map[int64]time.Time
	arrivalAt   map[int64]time.Time
	bulkArrival time.Time
	err         error
}

func newArrivalTracker(t testing.TB, pool *pgxpool.Pool, wantBulk int64, wantTrading int) *arrivalTracker {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	tr := &arrivalTracker{
		pool:        pool,
		wantBulk:    wantBulk,
		wantTrading: wantTrading,
		ctx:         ctx,
		cancel:      cancel,
		done:        make(chan struct{}),
		commitAt:    make(map[int64]time.Time),
		arrivalAt:   make(map[int64]time.Time),
	}
	go tr.run()
	t.Cleanup(tr.stop)
	return tr
}

func (tr *arrivalTracker) stop() {
	tr.stopOnce.Do(func() {
		tr.cancel()
		<-tr.done
	})
}

func (tr *arrivalTracker) recordCommit(saleID int64) {
	tr.mu.Lock()
	if _, ok := tr.commitAt[saleID]; !ok {
		tr.commitAt[saleID] = time.Now()
	}
	tr.mu.Unlock()
}

func (tr *arrivalTracker) setErr(err error) {
	if err == nil || tr.ctx.Err() != nil {
		return
	}
	tr.mu.Lock()
	if tr.err == nil {
		tr.err = err
	}
	tr.mu.Unlock()
}

func (tr *arrivalTracker) run() {
	defer close(tr.done)
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		tr.poll()
		select {
		case <-tr.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (tr *arrivalTracker) poll() {
	tr.pollTrading()
	tr.pollBulk()
}

func (tr *arrivalTracker) pollTrading() {
	rows, err := tr.pool.Query(tr.ctx, `
		SELECT DISTINCT s.sale_id
		  FROM public.sale s
		  JOIN public.sale_line l ON l.site_id = s.site_id AND l.sale_id = s.sale_id
		 WHERE s.site_id = $1 AND s.sale_id BETWEEN 1 AND $2`,
		bulkSiteID, int64(tr.wantTrading))
	if err != nil {
		tr.setErr(fmt.Errorf("poll trading arrivals: %w", err))
		return
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			tr.setErr(fmt.Errorf("scan trading arrival: %w", err))
			return
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		tr.setErr(fmt.Errorf("trading arrival rows: %w", err))
		return
	}
	rows.Close()

	now := time.Now()
	tr.mu.Lock()
	for _, id := range ids {
		if _, seen := tr.arrivalAt[id]; seen {
			continue
		}
		// Only record once the writer has timestamped its commit, so the
		// latency is never negative if the hub is faster than our observation.
		if commit, ok := tr.commitAt[id]; ok && !commit.IsZero() {
			tr.arrivalAt[id] = now
		}
	}
	tr.mu.Unlock()
}

func (tr *arrivalTracker) pollBulk() {
	tr.mu.Lock()
	need := tr.bulkArrival.IsZero()
	tr.mu.Unlock()
	if !need {
		return
	}
	var n int64
	if err := tr.pool.QueryRow(tr.ctx, `SELECT count(*) FROM public.stocktake_line`).Scan(&n); err != nil {
		tr.setErr(fmt.Errorf("poll bulk rows: %w", err))
		return
	}
	if n == tr.wantBulk {
		tr.mu.Lock()
		if tr.bulkArrival.IsZero() {
			tr.bulkArrival = time.Now()
		}
		tr.mu.Unlock()
	}
}

type arrivalSnapshot struct {
	commitAt    map[int64]time.Time
	arrivalAt   map[int64]time.Time
	bulkArrival time.Time
	err         error
}

func (tr *arrivalTracker) snapshot() arrivalSnapshot {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	s := arrivalSnapshot{
		commitAt:    make(map[int64]time.Time, len(tr.commitAt)),
		arrivalAt:   make(map[int64]time.Time, len(tr.arrivalAt)),
		bulkArrival: tr.bulkArrival,
		err:         tr.err,
	}
	for k, v := range tr.commitAt {
		s.commitAt[k] = v
	}
	for k, v := range tr.arrivalAt {
		s.arrivalAt[k] = v
	}
	return s
}

func testInsertBulkLines(ctx context.Context, pool *pgxpool.Pool, rows int) error {
	if _, err := pool.Exec(ctx, `
		INSERT INTO public.stocktake_line (store_id, stocktake_id, line_no, item_id, counted_qty)
		SELECT $1, 1, g, (g % 10000) + 1, g % 97
		  FROM generate_series(1, $2::int) AS g`,
		bulkSiteID, rows); err != nil {
		return fmt.Errorf("insert %d stocktake lines: %w", rows, err)
	}
	return nil
}

func testRunTradingWriter(ctx context.Context, pool *pgxpool.Pool, tracker *arrivalTracker) error {
	for i := 1; i <= bulkTradingTxn; i++ {
		tx, err := pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin sale %d: %w", i, err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO public.sale (site_id, sale_id, total, note)
			VALUES ($1, $2, $3, $4)`,
			bulkSiteID, int64(i), int64(i)*100, fmt.Sprintf("sale-%d", i)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("insert sale %d: %w", i, err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO public.sale_line (site_id, sale_id, line_no, item_id, qty)
			VALUES ($1, $2, 1, $3, 1)`,
			bulkSiteID, int64(i), i); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("insert sale line %d: %w", i, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit sale %d: %w", i, err)
		}
		tracker.recordCommit(int64(i))
	}
	return nil
}

func TestM1Stocktake_100kLinesOneStatement(t *testing.T) {
	rows := envPositiveInt(t, "HS_STOCKTAKE_ROWS", 100000)
	ctx := context.Background()

	h := testutil.StartHub(t)
	a := testutil.StartAgents(t, h, 1)[0]
	setupSpokeAndHub(t, a.Pool, h.Pool)
	execSQL(t, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, a.NodeID)
	waitAgentHelloStatus(t, a.Agent, "active", 10*time.Second)

	tracker := newArrivalTracker(t, h.Pool, int64(rows), bulkTradingTxn)

	insertStart := time.Now()
	if err := testInsertBulkLines(ctx, a.Pool, rows); err != nil {
		t.Fatalf("bulk insert: %v", err)
	}
	insertCommit := time.Now()

	// Wait until the agent has actually started sending the bulk batch, then
	// commit the trading transactions while that batch is in flight. This
	// tests that the trading channel does not wait for the bulk channel
	// instead of racing the agent's poll tick.
	waitFor(t, 30*time.Second, "bulk batch being sent", func() (bool, error) {
		var n int64
		if err := a.Pool.QueryRow(ctx, `
			SELECT count(*) FROM hs_batch
			 WHERE peer = 'hub' AND channel = $1 AND status = 'sent'`,
			stocktakeChannel).Scan(&n); err != nil {
			return false, err
		}
		return n > 0, nil
	})

	tradeDone := make(chan error, 1)
	go func() {
		tradeDone <- testRunTradingWriter(ctx, a.Pool, tracker)
	}()

	select {
	case err := <-tradeDone:
		if err != nil {
			t.Fatalf("trading writer: %v", err)
		}
	case <-time.After(5 * time.Minute):
		t.Fatal("trading writer did not finish within 5m")
	}

	bulkConverted := waitTableConverged(t, ctx, a.Pool, h.Pool,
		"public.stocktake_line", stocktakeLineOrderBy, int64(rows), 10*time.Minute)
	bulkElapsed := time.Since(insertStart)
	bulkAfterCommit := time.Since(insertCommit)
	t.Logf("bulk rows=%d insert_duration=%s elapsed=%s after_commit=%s converge_poll=%s",
		rows, insertCommit.Sub(insertStart), bulkElapsed, bulkAfterCommit, bulkConverted)

	// Wait until the tracker has observed all trading arrivals and the moment
	// the bulk table reached its full row count on the hub.
	waitFor(t, 2*time.Minute, "trading and bulk arrival observation", func() (bool, error) {
		s := tracker.snapshot()
		if s.err != nil {
			return false, s.err
		}
		return len(s.arrivalAt) == bulkTradingTxn && !s.bulkArrival.IsZero(), nil
	})
	snap := tracker.snapshot()
	if snap.err != nil {
		t.Fatalf("arrival tracker: %v", snap.err)
	}

	// Every trading transaction must be visible on the hub before the bulk
	// transaction finishes arriving; the trading channel must not wait for the
	// bulk channel.
	var latencies []time.Duration
	var maxTradeArrival time.Time
	for i := 1; i <= bulkTradingTxn; i++ {
		id := int64(i)
		arr, ok := snap.arrivalAt[id]
		if !ok {
			t.Fatalf("sale %d never became visible on the hub", id)
		}
		commit, ok := snap.commitAt[id]
		if !ok {
			t.Fatalf("sale %d has no recorded commit time", id)
		}
		lat := arr.Sub(commit)
		if lat < 0 {
			lat = 0
		}
		latencies = append(latencies, lat)
		if arr.After(maxTradeArrival) {
			maxTradeArrival = arr
		}
		if !arr.Before(snap.bulkArrival) {
			t.Errorf("trading txn %d arrived on the hub at %s, not before the bulk table finished at %s (latency %s)",
				id, arr.Format(time.RFC3339Nano), snap.bulkArrival.Format(time.RFC3339Nano), lat)
		}
	}
	slices.Sort(latencies)
	idx := (95*len(latencies)+99)/100 - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(latencies) {
		idx = len(latencies) - 1
	}
	p95 := latencies[idx]
	maxLat := latencies[len(latencies)-1]
	minLat := latencies[0]
	t.Logf("trading txns=%d latency p95=%s min=%s max=%s; last_trading_arrival_before_bulk=%s",
		bulkTradingTxn, p95, minLat, maxLat, snap.bulkArrival.Sub(maxTradeArrival))
	if p95 >= 30*time.Second {
		t.Errorf("trading p95 commit-to-visible latency = %s, want < 30s (spec T-CHAN-1 target)", p95)
	}

	// Trading tables also converged, and the spoke acknowledged the batches.
	sn, ss, err := tableDigest(ctx, a.Pool, "public.sale", saleOrderBy)
	if err != nil {
		t.Fatal(err)
	}
	hn, hs, err := tableDigest(ctx, h.Pool, "public.sale", saleOrderBy)
	if err != nil {
		t.Fatal(err)
	}
	if sn != bulkTradingTxn || hn != bulkTradingTxn || ss != hs {
		t.Fatalf("public.sale not converged: spoke rows=%d md5=%s, hub rows=%d md5=%s, want %d",
			sn, ss, hn, hs, bulkTradingTxn)
	}
	sn, ss, err = tableDigest(ctx, a.Pool, "public.sale_line", saleLineOrderBy)
	if err != nil {
		t.Fatal(err)
	}
	hn, hs, err = tableDigest(ctx, h.Pool, "public.sale_line", saleLineOrderBy)
	if err != nil {
		t.Fatal(err)
	}
	if sn != bulkTradingTxn || hn != bulkTradingTxn || ss != hs {
		t.Fatalf("public.sale_line not converged: spoke rows=%d md5=%s, hub rows=%d md5=%s, want %d",
			sn, ss, hn, hs, bulkTradingTxn)
	}

	waitFor(t, 2*time.Minute, "spoke acked cursor", func() (bool, error) {
		var pending int64
		if err := a.Pool.QueryRow(ctx, `SELECT count(*) FROM hs_batch WHERE peer='hub' AND status <> 'acked'`).Scan(&pending); err != nil {
			return false, err
		}
		if pending != 0 {
			return false, nil
		}
		for _, ch := range []string{stocktakeChannel, tradingChannel} {
			var maxNo, acked int64
			if err := a.Pool.QueryRow(ctx, `
				SELECT coalesce((SELECT max(commit_no) FROM hs_txn WHERE channel=$1 AND commit_no IS NOT NULL), 0),
				       coalesce((SELECT acked_no FROM hs_cursor WHERE peer='hub' AND channel=$1), 0)`,
				ch).Scan(&maxNo, &acked); err != nil {
				return false, err
			}
			if acked != maxNo {
				return false, nil
			}
		}
		return true, nil
	})

	// The bulk transaction was captured once and sent as exactly one batch,
	// even though its row count is larger than the channel's max_rows.
	var txnCount, txnRows, openTxns int64
	if err := a.Pool.QueryRow(ctx, `
		SELECT count(*), coalesce(sum(row_count), 0),
		       count(*) FILTER (WHERE commit_no IS NULL)
		  FROM hs_txn WHERE channel = $1`, stocktakeChannel).Scan(&txnCount, &txnRows, &openTxns); err != nil {
		t.Fatal(err)
	}
	if txnCount != 1 || txnRows != int64(rows) || openTxns != 0 {
		t.Errorf("spoke hs_txn for stocktake = count %d rows %d open %d, want exactly 1 txn with %d rows and no open registration",
			txnCount, txnRows, openTxns, rows)
	}
	batches := queryInt(t, a.Pool, `SELECT count(*) FROM hs_batch WHERE peer = 'hub' AND channel = $1`, stocktakeChannel)
	if batches != 1 {
		t.Errorf("spoke hs_batch rows for stocktake = %d, want 1 (a transaction is never split)", batches)
	}
	hubRows := queryInt(t, h.Pool, `SELECT count(*) FROM public.stocktake_line`)
	if hubRows != int64(rows) {
		t.Errorf("hub stocktake_line rows = %d, want %d", hubRows, rows)
	}

	metrics, merr := scrapeHubMetrics(ctx, h.AdminURL)
	if merr != nil {
		t.Logf("hub metrics unavailable: %v", merr)
	} else {
		sum, ok := metricSum(metrics, "hubsync_push_duration_seconds_sum", `channel="stocktake"`)
		cnt, ok2 := metricSum(metrics, "hubsync_push_duration_seconds_count", `channel="stocktake"`)
		if ok && ok2 && cnt > 0 {
			t.Logf("hub apply stocktake batches=%d total_apply=%ss avg_apply=%s",
				int64(cnt), fmt.Sprintf("%.3f", sum), time.Duration(sum/cnt*float64(time.Second)))
		} else {
			t.Logf("hub apply duration metric not found")
		}
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.Logf("hub test process heap_alloc=%dMB heap_sys=%dMB total_alloc=%dMB after bulk apply",
		ms.HeapAlloc>>20, ms.HeapSys>>20, ms.TotalAlloc>>20)
}
