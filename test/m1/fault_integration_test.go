//go:build integration

package m1_test

import (
	"cmp"
	"context"
	crand "crypto/rand"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

const (
	faultWriterCount  = 4
	faultWriterPacing = 75 * time.Millisecond

	faultCutAll       = "cut_all"
	faultCutAfter     = "cut_after_bytes"
	faultRestartAgent = "restart_agent"
	faultPauseProxy   = "pause_proxy"
)

type faultEvent struct {
	OffsetMS int64
	Kind     string
	Detail   string
}

func formatSchedule(events []faultEvent) string {
	if len(events) == 0 {
		return "(none)"
	}
	parts := make([]string, 0, len(events))
	for _, e := range events {
		if e.Detail == "" {
			parts = append(parts, fmt.Sprintf("%dms:%s", e.OffsetMS, e.Kind))
		} else {
			parts = append(parts, fmt.Sprintf("%dms:%s[%s]", e.OffsetMS, e.Kind, e.Detail))
		}
	}
	return strings.Join(parts, ", ")
}

// faultRNG returns a deterministic PCG stream for a seed and stream id.
func faultRNG(seed, stream uint64) *rand.Rand {
	return rand.New(rand.NewPCG(
		seed^0x9e3779b97f4a7c15,
		stream*0xbf58476d1ce4e5b9+0x94d049bb133111eb,
	))
}

func waitUntilDeadline(d time.Duration, deadline time.Time) bool {
	rem := time.Until(deadline)
	if rem <= 0 {
		return false
	}
	if d > rem {
		d = rem
	}
	timer := time.NewTimer(d)
	<-timer.C
	return time.Now().Before(deadline)
}

// managedAgent owns the current agent process (goroutine, HTTP client and
// pool). stop cancels Run and waits for it, without any graceful drain of the
// outbox; restart builds a fresh agent.New, and for a third of restarts closes
// the agent's pool abruptly and opens a new pool on the same DSN.
type managedAgent struct {
	nodeID string
	token  string
	hubURL string
	dsn    string

	pool  *pgxpool.Pool
	pools []*pgxpool.Pool

	current *agent.Agent
	cancel  context.CancelFunc
	done    chan error
	client  *http.Client
}

func newManagedAgent(nodeID, token, hubURL, dsn string, initialPool *pgxpool.Pool) *managedAgent {
	return &managedAgent{
		nodeID: nodeID,
		token:  token,
		hubURL: hubURL,
		dsn:    dsn,
		pool:   initialPool,
		pools:  []*pgxpool.Pool{initialPool},
	}
}

func (m *managedAgent) start() error {
	client, err := agent.NewHTTPClient("")
	if err != nil {
		return fmt.Errorf("agent HTTP client: %w", err)
	}
	ag, err := agent.New(agent.Options{
		NodeID:       m.nodeID,
		HubURL:       m.hubURL,
		Token:        m.token,
		HTTPClient:   client,
		Pool:         m.pool,
		Logger:       discardLogger(),
		Version:      "test",
		PollInterval: 100 * time.Millisecond,
		Registry:     prometheus.NewRegistry(),
	})
	if err != nil {
		client.CloseIdleConnections()
		return fmt.Errorf("agent.New: %w", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ag.Run(runCtx) }()
	m.current = ag
	m.cancel = cancel
	m.done = done
	m.client = client
	return nil
}

func (m *managedAgent) stop() error {
	if m.current == nil {
		return nil
	}
	cancel := m.cancel
	done := m.done
	client := m.client
	m.current = nil
	m.cancel = nil
	m.done = nil
	m.client = nil

	cancel()
	var runErr error
	timedOut := false
	select {
	case err := <-done:
		runErr = err
	case <-time.After(15 * time.Second):
		timedOut = true
	}
	if client != nil {
		client.CloseIdleConnections()
	}
	if timedOut {
		return errors.New("agent.Run did not return within 15s of cancel")
	}
	if runErr != nil {
		return fmt.Errorf("agent.Run: %w", runErr)
	}
	return nil
}

func (m *managedAgent) restart(abruptPool bool) error {
	if err := m.stop(); err != nil {
		return err
	}
	if abruptPool {
		m.pool.Close()
		p, err := db.NewPool(context.Background(), m.dsn, db.PoolOptions{})
		if err != nil {
			return fmt.Errorf("reopen agent pool: %w", err)
		}
		m.pool = p
		m.pools = append(m.pools, p)
	}
	return m.start()
}

func (m *managedAgent) cleanup() error {
	err := m.stop()
	for _, p := range m.pools {
		p.Close()
	}
	return err
}

func TestM1Fault_SeededKillRestart(t *testing.T) {
	seeds := envSeeds(t, "HS_FAULT_SEEDS", []uint64{1, 2, 3})
	duration := envDuration(t, "HS_FAULT_DURATION", 20*time.Second)
	for _, seed := range seeds {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			runFaultSeed(t, seed, duration)
		})
	}
}

func runFaultSeed(t *testing.T, seed uint64, duration time.Duration) {
	t.Helper()
	var schedule []faultEvent
	var firstMismatch string
	defer func() {
		if t.Failed() {
			t.Logf("reproduce: HS_FAULT_SEEDS=%d", seed)
			t.Logf("fault schedule (%d events): %s", len(schedule), formatSchedule(schedule))
			if firstMismatch != "" {
				t.Logf("first mismatching key: %s", firstMismatch)
			}
		}
	}()

	seedStart := time.Now()
	ctx := context.Background()
	const nodeID = "store1"

	h := testutil.StartHub(t)
	token, err := admin.RegisterNode(ctx, h.Pool, nodeID, "store", crand.Reader)
	if err != nil {
		t.Fatalf("register node: %v", err)
	}
	spoke := testutil.NewMigratedDB(t, nodeID)
	execSQL(t, spoke, `INSERT INTO hs_node (node_id, node_group, token_hash, status)
		VALUES ($1, 'store', NULL, 'active') ON CONFLICT (node_id) DO NOTHING`, nodeID)
	setupSpokeAndHub(t, spoke, h.Pool)
	execSQL(t, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, nodeID)
	dsn := testutil.DSN(t, spoke)

	writerPool, err := db.NewPool(ctx, dsn, db.PoolOptions{})
	if err != nil {
		t.Fatalf("writer pool: %v", err)
	}
	t.Cleanup(writerPool.Close)

	proxy := newChaosProxy(t, h.URL)
	mgr := newManagedAgent(nodeID, token, proxy.URL(), dsn, spoke)
	if err := mgr.start(); err != nil {
		t.Fatalf("start agent: %v", err)
	}
	t.Cleanup(func() {
		if err := mgr.cleanup(); err != nil {
			t.Errorf("fault agent cleanup: %v", err)
		}
	})
	waitFor(t, 15*time.Second, "initial agent hello", func() (bool, error) {
		if mgr.current == nil {
			return false, errors.New("no current agent")
		}
		resp, _, ok := mgr.current.LastHello()
		return ok && resp.NodeStatus == "active", nil
	})

	writers := make([]*faultWriter, faultWriterCount)
	for i := range writers {
		writers[i] = newFaultWriter(i, writerPool, faultRNG(seed, uint64(i+1)))
	}
	stopWriters := make(chan struct{})
	var writerWG sync.WaitGroup
	for _, w := range writers {
		writerWG.Add(1)
		go func(w *faultWriter) {
			defer writerWG.Done()
			w.run(ctx, stopWriters, faultWriterPacing)
		}(w)
	}

	// Fault loop.
	faultRng := faultRNG(seed, 0)
	faultStart := time.Now()
	deadline := faultStart.Add(duration)
	restarts := 0
	var faultErr error
	for {
		wait := time.Duration(50+faultRng.Int64N(751)) * time.Millisecond
		if !waitUntilDeadline(wait, deadline) {
			break
		}
		offset := time.Since(faultStart).Milliseconds()
		switch faultRng.IntN(4) {
		case 0:
			schedule = append(schedule, faultEvent{OffsetMS: offset, Kind: faultCutAll})
			proxy.CutAll()
		case 1:
			budget := 1 + faultRng.Int64N(64*1024)
			schedule = append(schedule, faultEvent{
				OffsetMS: offset,
				Kind:     faultCutAfter,
				Detail:   fmt.Sprintf("bytes=%d", budget),
			})
			proxy.CutAfterBytes(budget)
		case 2:
			abrupt := restarts%3 == 0
			restarts++
			detail := "pool=same"
			if abrupt {
				detail = "pool=abrupt"
			}
			schedule = append(schedule, faultEvent{
				OffsetMS: offset,
				Kind:     faultRestartAgent,
				Detail:   detail,
			})
			if err := mgr.restart(abrupt); err != nil {
				faultErr = fmt.Errorf("restart at %dms: %w", offset, err)
			}
		case 3:
			schedule = append(schedule, faultEvent{
				OffsetMS: offset,
				Kind:     faultPauseProxy,
				Detail:   "duration=300ms",
			})
			proxy.Pause()
			_ = waitUntilDeadline(300*time.Millisecond, deadline)
			proxy.Unpause()
		}
		if faultErr != nil {
			break
		}
	}
	proxy.Unpause()
	proxy.DisarmCut()

	close(stopWriters)
	writersDone := make(chan struct{})
	go func() {
		writerWG.Wait()
		close(writersDone)
	}()
	select {
	case <-writersDone:
	case <-time.After(30 * time.Second):
		t.Fatal("writers did not stop within 30s")
	}
	if faultErr != nil {
		t.Fatalf("fault loop: %v", faultErr)
	}
	for _, w := range writers {
		if w.err != nil {
			t.Fatalf("writer %d: %v", w.idx, w.err)
		}
	}

	// Stop faults and let the agent drain the spoke on a clean proxy.
	drainStart := time.Now()
	drainTimeout := duration * 2
	if drainTimeout < 3*time.Minute {
		drainTimeout = 3 * time.Minute
	}
	waitFor(t, drainTimeout, "spoke drained on a clean proxy", func() (bool, error) {
		var pending int64
		if err := writerPool.QueryRow(ctx,
			`SELECT count(*) FROM hs_batch WHERE peer = 'hub' AND status <> 'acked'`).Scan(&pending); err != nil {
			return false, err
		}
		if pending != 0 {
			return false, nil
		}
		var drained bool
		if err := writerPool.QueryRow(ctx, `
			SELECT coalesce(bool_and(coalesce(c.acked_no, 0) = m.max_no), true)
			  FROM (SELECT channel, max(commit_no) AS max_no
			          FROM hs_txn
			         WHERE commit_no IS NOT NULL
			         GROUP BY channel) m
			  LEFT JOIN hs_cursor c ON c.peer = 'hub' AND c.channel = m.channel`).Scan(&drained); err != nil {
			return false, err
		}
		return drained, nil
	})
	drainElapsed := time.Since(drainStart)

	// Digest equality between spoke and hub for all three tables.
	tableDigestSpecs := []struct {
		table   string
		orderBy string
	}{
		{"public.sale", saleOrderBy},
		{"public.sale_line", saleLineOrderBy},
		{"public.stocktake_line", stocktakeLineOrderBy},
	}
	for _, spec := range tableDigestSpecs {
		sn, ss, err := tableDigest(ctx, writerPool, spec.table, spec.orderBy)
		if err != nil {
			t.Fatalf("spoke digest: %v", err)
		}
		hn, hs, err := tableDigest(ctx, h.Pool, spec.table, spec.orderBy)
		if err != nil {
			t.Fatalf("hub digest: %v", err)
		}
		if sn != hn || ss != hs {
			t.Errorf("digest mismatch for %s: spoke rows=%d md5=%s, hub rows=%d md5=%s",
				spec.table, sn, ss, hn, hs)
		}
	}

	// Expected state from the writers (committed transactions only).
	expected := buildExpectedState(writers)
	checks := []struct {
		table    string
		expected map[string]string
		actual   func(context.Context, *pgxpool.Pool) (map[string]string, error)
	}{
		{"public.sale", expected.sale, actualSales},
		{"public.sale_line", expected.saleLine, actualSaleLines},
		{"public.stocktake_line", expected.stocktakeLine, actualStocktakeLines},
	}
	for _, c := range checks {
		for _, node := range []struct {
			label string
			pool  *pgxpool.Pool
		}{
			{"hub", h.Pool},
			{"spoke", writerPool},
		} {
			actual, err := c.actual(ctx, node.pool)
			if err != nil {
				t.Fatalf("read %s %s: %v", node.label, c.table, err)
			}
			if mismatch := compareExpected(node.label, c.table, actual, c.expected); mismatch != "" {
				if firstMismatch == "" {
					firstMismatch = mismatch
				}
				t.Errorf("%s", mismatch)
			}
		}
	}

	// Batch and apply invariants on the spoke.
	var failedBatches int64
	if err := writerPool.QueryRow(ctx,
		`SELECT count(*) FROM hs_batch WHERE peer = 'hub' AND status = 'failed'`).Scan(&failedBatches); err != nil {
		t.Fatalf("query failed batches: %v", err)
	}
	if failedBatches != 0 {
		t.Errorf("hs_batch has %d batch(es) stuck in failed, want 0", failedBatches)
	}

	var batchTotal, batchDistinct int64
	if err := writerPool.QueryRow(ctx,
		`SELECT count(*), count(DISTINCT batch_id::text) FROM hs_batch WHERE peer = 'hub'`).Scan(&batchTotal, &batchDistinct); err != nil {
		t.Fatalf("query batch ids: %v", err)
	}
	if batchTotal != batchDistinct {
		t.Errorf("hs_batch has %d rows but %d distinct batch_id values (duplicate batch ids)", batchTotal, batchDistinct)
	}

	// No transaction appears in two batches: overlap join on (from_no, to_no]
	// ranges of the same peer and channel.
	var overlapping int64
	if err := writerPool.QueryRow(ctx, `
		SELECT count(*)
		  FROM hs_batch a
		  JOIN hs_batch b
		    ON a.peer = b.peer
		   AND a.channel = b.channel
		   AND a.batch_id <> b.batch_id
		 WHERE a.from_no < b.to_no AND b.from_no < a.to_no
		   AND a.peer = 'hub'`).Scan(&overlapping); err != nil {
		t.Fatalf("query overlapping batches: %v", err)
	}
	if overlapping != 0 {
		t.Errorf("found %d overlapping hs_batch range pair(s): a transaction may be in two batches", overlapping)
	}

	rows, err := writerPool.Query(ctx, `
		SELECT channel, batch_id::text, from_no, to_no
		  FROM hs_batch
		 WHERE peer = 'hub'
		 ORDER BY channel, from_no, batch_id`)
	if err != nil {
		t.Fatalf("query batch ranges: %v", err)
	}
	type rangeState struct{ from, to int64 }
	prevByChannel := make(map[string]rangeState)
	for rows.Next() {
		var ch, id string
		var fromNo, toNo int64
		if err := rows.Scan(&ch, &id, &fromNo, &toNo); err != nil {
			rows.Close()
			t.Fatalf("scan batch range: %v", err)
		}
		if fromNo >= toNo {
			t.Errorf("batch %s channel %s has empty/inverted range (%d, %d]", id, ch, fromNo, toNo)
		}
		if prev, ok := prevByChannel[ch]; ok {
			if fromNo < prev.to {
				t.Errorf("batch %s channel %s range (%d, %d] overlaps previous ending at %d",
					id, ch, fromNo, toNo, prev.to)
			}
			if fromNo <= prev.from || toNo <= prev.to {
				t.Errorf("batch %s channel %s range (%d, %d] is not increasing after (%d, %d]",
					id, ch, fromNo, toNo, prev.from, prev.to)
			}
		}
		prevByChannel[ch] = rangeState{from: fromNo, to: toNo}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		t.Fatalf("batch range rows: %v", err)
	}
	rows.Close()

	// Applied batches on the hub: no repeated batch_id and the same set as the
	// spoke's acked non-empty batches.
	var appliedTotal, appliedDistinct int64
	if err := h.Pool.QueryRow(ctx, `
		SELECT count(*), count(DISTINCT batch_id::text)
		  FROM hs_applied_batch WHERE peer = $1`, nodeID).Scan(&appliedTotal, &appliedDistinct); err != nil {
		t.Fatalf("query hub applied batches: %v", err)
	}
	if appliedTotal != appliedDistinct {
		t.Errorf("hub hs_applied_batch has %d rows but %d distinct batch_id values (duplicate batch ids)", appliedTotal, appliedDistinct)
	}
	appliedRows, err := h.Pool.Query(ctx, `
		SELECT batch_id::text FROM hs_applied_batch WHERE peer = $1`, nodeID)
	if err != nil {
		t.Fatalf("query hub applied ids: %v", err)
	}
	hubApplied := make(map[string]struct{})
	for appliedRows.Next() {
		var id string
		if err := appliedRows.Scan(&id); err != nil {
			appliedRows.Close()
			t.Fatalf("scan applied id: %v", err)
		}
		if _, dup := hubApplied[id]; dup {
			t.Errorf("hub hs_applied_batch contains batch_id %s more than once", id)
		}
		hubApplied[id] = struct{}{}
	}
	if err := appliedRows.Err(); err != nil {
		appliedRows.Close()
		t.Fatalf("applied id rows: %v", err)
	}
	appliedRows.Close()

	type spokeBatchInfo struct {
		status   string
		rowCount int64
	}
	spokeRows, err := writerPool.Query(ctx, `
		SELECT batch_id::text, status, row_count FROM hs_batch WHERE peer = 'hub'`)
	if err != nil {
		t.Fatalf("query spoke batches: %v", err)
	}
	spokeBatches := make(map[string]spokeBatchInfo)
	var ackedNonEmpty, ackedTotal, ackedRows int64
	for spokeRows.Next() {
		var id, status string
		var rowCount int64
		if err := spokeRows.Scan(&id, &status, &rowCount); err != nil {
			spokeRows.Close()
			t.Fatalf("scan spoke batch: %v", err)
		}
		if _, dup := spokeBatches[id]; dup {
			t.Errorf("spoke hs_batch contains batch_id %s more than once", id)
		}
		spokeBatches[id] = spokeBatchInfo{status: status, rowCount: rowCount}
		if status == "acked" {
			ackedTotal++
			ackedRows += rowCount
			if rowCount > 0 {
				ackedNonEmpty++
			}
		}
	}
	if err := spokeRows.Err(); err != nil {
		spokeRows.Close()
		t.Fatalf("spoke batch rows: %v", err)
	}
	spokeRows.Close()

	for id := range hubApplied {
		info, ok := spokeBatches[id]
		if !ok {
			t.Errorf("hub applied batch %s is not present in spoke hs_batch", id)
			continue
		}
		if info.status != "acked" {
			t.Errorf("hub applied batch %s has spoke status %q, want acked", id, info.status)
		}
	}
	for id, info := range spokeBatches {
		if info.status != "acked" || info.rowCount == 0 {
			continue
		}
		if _, ok := hubApplied[id]; !ok {
			t.Errorf("spoke acked non-empty batch %s (rows=%d) is missing from hub hs_applied_batch", id, info.rowCount)
		}
	}
	// We assert set equality between hub applied batch ids and spoke acked
	// non-empty batch ids. An acked batch with row_count == 0 is an empty batch
	// the agent acks without sending (outbox.Next may return empty content), so
	// it is allowed to be absent from the hub.
	if int64(len(hubApplied)) != ackedNonEmpty {
		t.Errorf("hub applied batches = %d, spoke acked non-empty batches = %d (acked total %d, rows %d)",
			len(hubApplied), ackedNonEmpty, ackedTotal, ackedRows)
	}

	// Per-seed summary.
	counts := make(map[string]int)
	for _, e := range schedule {
		counts[e.Kind]++
	}
	kinds := make([]string, 0, len(counts))
	for k := range counts {
		kinds = append(kinds, k)
	}
	slices.Sort(kinds)
	countParts := make([]string, 0, len(kinds))
	for _, k := range kinds {
		countParts = append(countParts, fmt.Sprintf("%s=%d", k, counts[k]))
	}
	faultSummary := "none"
	if len(countParts) > 0 {
		faultSummary = strings.Join(countParts, " ")
	}
	duplicateSummary := "unavailable"
	if metrics, err := scrapeHubMetrics(ctx, h.AdminURL); err != nil {
		duplicateSummary = fmt.Sprintf("unavailable (%v), skipped", err)
	} else if dup, ok := metricSum(metrics, "hubsync_push_batches_total", `result="duplicate"`); ok {
		duplicateSummary = fmt.Sprintf("%d", int64(dup))
	} else {
		duplicateSummary = "0 (no duplicate result metric series)"
	}
	t.Logf("seed=%d faults: %s | batches=%d acked=%d acked_non_empty=%d rows=%d hub_applied=%d duplicate_answers=%s | drain=%s elapsed=%s",
		seed, faultSummary, len(spokeBatches), ackedTotal, ackedNonEmpty, ackedRows,
		len(hubApplied), duplicateSummary, drainElapsed, time.Since(seedStart))
}

// --- chaos helpers and writers -------------------------------------------

type saleKey struct {
	SiteID int
	SaleID int64
}

type saleLineKey struct {
	SiteID int
	SaleID int64
	LineNo int
}

type stocktakeLineKey struct {
	StoreID     int
	StocktakeID int
	LineNo      int
}

type saleRow struct {
	SiteID int
	SaleID int64
	Total  int64
	Note   *string
}

type saleLineRow struct {
	SiteID int
	SaleID int64
	LineNo int
	ItemID int
	Qty    int
}

type stocktakeLineRow struct {
	StoreID     int
	StocktakeID int
	LineNo      int
	ItemID      int
	CountedQty  int
}

func saleKeyString(k saleKey) string {
	return fmt.Sprintf("sale(site_id=%d,sale_id=%d)", k.SiteID, k.SaleID)
}

func saleLineKeyString(k saleLineKey) string {
	return fmt.Sprintf("sale_line(site_id=%d,sale_id=%d,line_no=%d)", k.SiteID, k.SaleID, k.LineNo)
}

func stocktakeLineKeyString(k stocktakeLineKey) string {
	return fmt.Sprintf("stocktake_line(store_id=%d,stocktake_id=%d,line_no=%d)", k.StoreID, k.StocktakeID, k.LineNo)
}

func canonicalSale(r saleRow) string {
	note := "<NULL>"
	if r.Note != nil {
		note = "s:" + *r.Note
	}
	return fmt.Sprintf("%d|%d|%d|%s", r.SiteID, r.SaleID, r.Total, note)
}

func canonicalSaleLine(r saleLineRow) string {
	return fmt.Sprintf("%d|%d|%d|%d|%d", r.SiteID, r.SaleID, r.LineNo, r.ItemID, r.Qty)
}

func canonicalStocktakeLine(r stocktakeLineRow) string {
	return fmt.Sprintf("%d|%d|%d|%d|%d", r.StoreID, r.StocktakeID, r.LineNo, r.ItemID, r.CountedQty)
}

type expectedState struct {
	sale          map[string]string
	saleLine      map[string]string
	stocktakeLine map[string]string
}

func buildExpectedState(writers []*faultWriter) expectedState {
	out := expectedState{
		sale:          make(map[string]string),
		saleLine:      make(map[string]string),
		stocktakeLine: make(map[string]string),
	}
	for _, w := range writers {
		for k, r := range w.model.sales {
			out.sale[saleKeyString(k)] = canonicalSale(r)
		}
		for k, r := range w.model.saleLines {
			out.saleLine[saleLineKeyString(k)] = canonicalSaleLine(r)
		}
		for k, r := range w.model.stockLines {
			out.stocktakeLine[stocktakeLineKeyString(k)] = canonicalStocktakeLine(r)
		}
	}
	return out
}

func actualSales(ctx context.Context, pool *pgxpool.Pool) (map[string]string, error) {
	rows, err := pool.Query(ctx, `SELECT site_id, sale_id, total, note FROM public.sale`)
	if err != nil {
		return nil, fmt.Errorf("query sale: %w", err)
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var r saleRow
		var note *string
		if err := rows.Scan(&r.SiteID, &r.SaleID, &r.Total, &note); err != nil {
			return nil, fmt.Errorf("scan sale: %w", err)
		}
		r.Note = note
		out[saleKeyString(saleKey{SiteID: r.SiteID, SaleID: r.SaleID})] = canonicalSale(r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sale rows: %w", err)
	}
	return out, nil
}

func actualSaleLines(ctx context.Context, pool *pgxpool.Pool) (map[string]string, error) {
	rows, err := pool.Query(ctx, `SELECT site_id, sale_id, line_no, item_id, qty FROM public.sale_line`)
	if err != nil {
		return nil, fmt.Errorf("query sale_line: %w", err)
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var r saleLineRow
		if err := rows.Scan(&r.SiteID, &r.SaleID, &r.LineNo, &r.ItemID, &r.Qty); err != nil {
			return nil, fmt.Errorf("scan sale_line: %w", err)
		}
		k := saleLineKey{SiteID: r.SiteID, SaleID: r.SaleID, LineNo: r.LineNo}
		out[saleLineKeyString(k)] = canonicalSaleLine(r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sale_line rows: %w", err)
	}
	return out, nil
}

func actualStocktakeLines(ctx context.Context, pool *pgxpool.Pool) (map[string]string, error) {
	rows, err := pool.Query(ctx, `SELECT store_id, stocktake_id, line_no, item_id, counted_qty FROM public.stocktake_line`)
	if err != nil {
		return nil, fmt.Errorf("query stocktake_line: %w", err)
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var r stocktakeLineRow
		if err := rows.Scan(&r.StoreID, &r.StocktakeID, &r.LineNo, &r.ItemID, &r.CountedQty); err != nil {
			return nil, fmt.Errorf("scan stocktake_line: %w", err)
		}
		k := stocktakeLineKey{StoreID: r.StoreID, StocktakeID: r.StocktakeID, LineNo: r.LineNo}
		out[stocktakeLineKeyString(k)] = canonicalStocktakeLine(r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("stocktake_line rows: %w", err)
	}
	return out, nil
}

func compareExpected(label, table string, actual, expected map[string]string) string {
	keySet := make(map[string]struct{}, len(actual)+len(expected))
	for k := range actual {
		keySet[k] = struct{}{}
	}
	for k := range expected {
		keySet[k] = struct{}{}
	}
	keys := make([]string, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		av, aok := actual[k]
		ev, eok := expected[k]
		switch {
		case !eok:
			return fmt.Sprintf("table %s key %s is on %s but not expected (got %s)", table, k, label, av)
		case !aok:
			return fmt.Sprintf("table %s key %s is expected but missing on %s (want %s)", table, k, label, ev)
		case av != ev:
			return fmt.Sprintf("table %s key %s differs on %s: got %s want %s", table, k, label, av, ev)
		}
	}
	return ""
}

// --- deterministic writers ------------------------------------------------

type faultWriterModel struct {
	sales           map[saleKey]saleRow
	saleLines       map[saleLineKey]saleLineRow
	stockLines      map[stocktakeLineKey]stocktakeLineRow
	nextSaleID      int64
	nextLineNo      map[saleKey]int
	nextStockLineNo int
}

type faultWriter struct {
	idx         int
	siteID      int // sale site_id and stocktake store_id
	stocktakeID int
	rng         *rand.Rand
	pool        *pgxpool.Pool
	model       *faultWriterModel
	err         error
}

func newFaultWriter(idx int, pool *pgxpool.Pool, rng *rand.Rand) *faultWriter {
	return &faultWriter{
		idx:         idx,
		siteID:      idx + 1,
		stocktakeID: 1,
		rng:         rng,
		pool:        pool,
		model: &faultWriterModel{
			sales:           make(map[saleKey]saleRow),
			saleLines:       make(map[saleLineKey]saleLineRow),
			stockLines:      make(map[stocktakeLineKey]stocktakeLineRow),
			nextSaleID:      1,
			nextLineNo:      make(map[saleKey]int),
			nextStockLineNo: 1,
		},
	}
}

func (w *faultWriter) run(ctx context.Context, stop <-chan struct{}, pacing time.Duration) {
	for {
		select {
		case <-stop:
			return
		default:
		}
		if err := w.step(ctx); err != nil {
			w.err = err
			return
		}
		timer := time.NewTimer(pacing)
		select {
		case <-stop:
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func sortedSaleKeys(m map[saleKey]saleRow) []saleKey {
	keys := make([]saleKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b saleKey) int {
		if c := cmp.Compare(a.SiteID, b.SiteID); c != 0 {
			return c
		}
		return cmp.Compare(a.SaleID, b.SaleID)
	})
	return keys
}

func sortedSaleLineKeys(m map[saleLineKey]saleLineRow) []saleLineKey {
	keys := make([]saleLineKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b saleLineKey) int {
		if c := cmp.Compare(a.SiteID, b.SiteID); c != 0 {
			return c
		}
		if c := cmp.Compare(a.SaleID, b.SaleID); c != 0 {
			return c
		}
		return cmp.Compare(a.LineNo, b.LineNo)
	})
	return keys
}

func sortedStocktakeLineKeys(m map[stocktakeLineKey]stocktakeLineRow) []stocktakeLineKey {
	keys := make([]stocktakeLineKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b stocktakeLineKey) int {
		if c := cmp.Compare(a.StoreID, b.StoreID); c != 0 {
			return c
		}
		if c := cmp.Compare(a.StocktakeID, b.StocktakeID); c != 0 {
			return c
		}
		return cmp.Compare(a.LineNo, b.LineNo)
	})
	return keys
}

func noteArg(note *string) any {
	if note == nil {
		return nil
	}
	return *note
}

func (w *faultWriter) randomNote(base string) *string {
	if w.rng.IntN(4) == 0 {
		return nil
	}
	s := fmt.Sprintf("%s-%d", base, w.rng.IntN(1000))
	return &s
}

func insertSaleLinesTx(ctx context.Context, tx pgx.Tx, rows []saleLineRow) error {
	if len(rows) == 0 {
		return nil
	}
	siteIDs := make([]int32, len(rows))
	saleIDs := make([]int64, len(rows))
	lineNos := make([]int32, len(rows))
	itemIDs := make([]int32, len(rows))
	qtys := make([]int32, len(rows))
	for i, r := range rows {
		siteIDs[i] = int32(r.SiteID)
		saleIDs[i] = r.SaleID
		lineNos[i] = int32(r.LineNo)
		itemIDs[i] = int32(r.ItemID)
		qtys[i] = int32(r.Qty)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO public.sale_line (site_id, sale_id, line_no, item_id, qty)
		SELECT * FROM unnest($1::int[], $2::bigint[], $3::int[], $4::int[], $5::int[])
			AS u(site_id, sale_id, line_no, item_id, qty)`,
		siteIDs, saleIDs, lineNos, itemIDs, qtys); err != nil {
		return fmt.Errorf("insert %d sale_line rows: %w", len(rows), err)
	}
	return nil
}

func insertStocktakeLinesTx(ctx context.Context, tx pgx.Tx, rows []stocktakeLineRow) error {
	if len(rows) == 0 {
		return nil
	}
	storeIDs := make([]int32, len(rows))
	stocktakeIDs := make([]int32, len(rows))
	lineNos := make([]int32, len(rows))
	itemIDs := make([]int32, len(rows))
	counted := make([]int32, len(rows))
	for i, r := range rows {
		storeIDs[i] = int32(r.StoreID)
		stocktakeIDs[i] = int32(r.StocktakeID)
		lineNos[i] = int32(r.LineNo)
		itemIDs[i] = int32(r.ItemID)
		counted[i] = int32(r.CountedQty)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO public.stocktake_line (store_id, stocktake_id, line_no, item_id, counted_qty)
		SELECT * FROM unnest($1::int[], $2::int[], $3::int[], $4::int[], $5::int[])
			AS u(store_id, stocktake_id, line_no, item_id, counted_qty)`,
		storeIDs, stocktakeIDs, lineNos, itemIDs, counted); err != nil {
		return fmt.Errorf("insert %d stocktake_line rows: %w", len(rows), err)
	}
	return nil
}

func (w *faultWriter) step(ctx context.Context) error {
	roll := w.rng.IntN(100)
	switch {
	case roll < 15:
		return w.insertSaleSmall(ctx)
	case roll < 28:
		return w.insertStocktakeSingle(ctx)
	case roll < 42:
		return w.insertStocktakeMany(ctx)
	case roll < 50:
		return w.insertSaleLinesMany(ctx)
	case roll < 65:
		return w.updateOne(ctx)
	case roll < 78:
		return w.deleteOne(ctx)
	case roll < 90:
		return w.rollbackOne(ctx)
	default:
		return w.insertSaleSmall(ctx)
	}
}

func (w *faultWriter) insertSaleSmall(ctx context.Context) error {
	saleID := w.model.nextSaleID
	key := saleKey{SiteID: w.siteID, SaleID: saleID}
	total := int64(1000 + w.rng.IntN(9000))
	note := w.randomNote(fmt.Sprintf("s-%d-%d", w.siteID, saleID))
	lineCount := 1 + w.rng.IntN(3)
	nextLine := w.model.nextLineNo[key]
	if nextLine == 0 {
		nextLine = 1
	}
	lines := make([]saleLineRow, 0, lineCount)
	for i := 0; i < lineCount; i++ {
		lines = append(lines, saleLineRow{
			SiteID: w.siteID,
			SaleID: saleID,
			LineNo: nextLine,
			ItemID: 1 + w.rng.IntN(10000),
			Qty:    1 + w.rng.IntN(10),
		})
		nextLine++
	}

	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin insert sale: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO public.sale (site_id, sale_id, total, note)
		VALUES ($1, $2, $3, $4)`,
		w.siteID, saleID, total, noteArg(note)); err != nil {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("insert sale: %w", err)
	}
	if err := insertSaleLinesTx(ctx, tx, lines); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit insert sale: %w", err)
	}

	w.model.nextSaleID++
	w.model.nextLineNo[key] = nextLine
	w.model.sales[key] = saleRow{SiteID: w.siteID, SaleID: saleID, Total: total, Note: note}
	for _, l := range lines {
		w.model.saleLines[saleLineKey{SiteID: l.SiteID, SaleID: l.SaleID, LineNo: l.LineNo}] = l
	}
	return nil
}

func (w *faultWriter) insertSaleLinesMany(ctx context.Context) error {
	var key saleKey
	var createdSale *saleRow
	if len(w.model.sales) == 0 {
		saleID := w.model.nextSaleID
		total := int64(1000 + w.rng.IntN(9000))
		note := w.randomNote(fmt.Sprintf("m-%d-%d", w.siteID, saleID))
		row := saleRow{SiteID: w.siteID, SaleID: saleID, Total: total, Note: note}
		createdSale = &row
		key = saleKey{SiteID: w.siteID, SaleID: saleID}
	} else {
		keys := sortedSaleKeys(w.model.sales)
		key = keys[w.rng.IntN(len(keys))]
	}
	count := 1 + w.rng.IntN(300)
	nextLine := w.model.nextLineNo[key]
	if nextLine == 0 {
		nextLine = 1
	}
	lines := make([]saleLineRow, 0, count)
	for i := 0; i < count; i++ {
		lines = append(lines, saleLineRow{
			SiteID: key.SiteID,
			SaleID: key.SaleID,
			LineNo: nextLine,
			ItemID: 1 + w.rng.IntN(10000),
			Qty:    1 + w.rng.IntN(50),
		})
		nextLine++
	}

	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin insert many sale_line: %w", err)
	}
	if createdSale != nil {
		if _, err := tx.Exec(ctx, `
			INSERT INTO public.sale (site_id, sale_id, total, note)
			VALUES ($1, $2, $3, $4)`,
			createdSale.SiteID, createdSale.SaleID, createdSale.Total, noteArg(createdSale.Note)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("insert sale for lines: %w", err)
		}
	}
	if err := insertSaleLinesTx(ctx, tx, lines); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit insert many sale_line: %w", err)
	}

	if createdSale != nil {
		w.model.nextSaleID++
		w.model.sales[key] = *createdSale
	}
	w.model.nextLineNo[key] = nextLine
	for _, l := range lines {
		w.model.saleLines[saleLineKey{SiteID: l.SiteID, SaleID: l.SaleID, LineNo: l.LineNo}] = l
	}
	return nil
}

func (w *faultWriter) insertStocktakeSingle(ctx context.Context) error {
	lineNo := w.model.nextStockLineNo
	row := stocktakeLineRow{
		StoreID:     w.siteID,
		StocktakeID: w.stocktakeID,
		LineNo:      lineNo,
		ItemID:      1 + w.rng.IntN(10000),
		CountedQty:  w.rng.IntN(1000),
	}
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin insert stocktake_line: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO public.stocktake_line (store_id, stocktake_id, line_no, item_id, counted_qty)
		VALUES ($1, $2, $3, $4, $5)`,
		row.StoreID, row.StocktakeID, row.LineNo, row.ItemID, row.CountedQty); err != nil {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("insert stocktake_line: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit insert stocktake_line: %w", err)
	}
	w.model.nextStockLineNo++
	key := stocktakeLineKey{StoreID: row.StoreID, StocktakeID: row.StocktakeID, LineNo: row.LineNo}
	w.model.stockLines[key] = row
	return nil
}

func (w *faultWriter) insertStocktakeMany(ctx context.Context) error {
	count := 1 + w.rng.IntN(300)
	nextLine := w.model.nextStockLineNo
	rows := make([]stocktakeLineRow, 0, count)
	for i := 0; i < count; i++ {
		rows = append(rows, stocktakeLineRow{
			StoreID:     w.siteID,
			StocktakeID: w.stocktakeID,
			LineNo:      nextLine,
			ItemID:      1 + w.rng.IntN(10000),
			CountedQty:  w.rng.IntN(1000),
		})
		nextLine++
	}
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin insert many stocktake_line: %w", err)
	}
	if err := insertStocktakeLinesTx(ctx, tx, rows); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit insert many stocktake_line: %w", err)
	}
	w.model.nextStockLineNo = nextLine
	for _, r := range rows {
		key := stocktakeLineKey{StoreID: r.StoreID, StocktakeID: r.StocktakeID, LineNo: r.LineNo}
		w.model.stockLines[key] = r
	}
	return nil
}

func (w *faultWriter) updateOne(ctx context.Context) error {
	choices := make([]int, 0, 3)
	if len(w.model.sales) > 0 {
		choices = append(choices, 0)
	}
	if len(w.model.saleLines) > 0 {
		choices = append(choices, 1)
	}
	if len(w.model.stockLines) > 0 {
		choices = append(choices, 2)
	}
	if len(choices) == 0 {
		return nil
	}
	switch choices[w.rng.IntN(len(choices))] {
	case 0:
		return w.updateSale(ctx)
	case 1:
		return w.updateSaleLine(ctx)
	default:
		return w.updateStocktakeLines(ctx)
	}
}

func (w *faultWriter) updateSale(ctx context.Context) error {
	keys := sortedSaleKeys(w.model.sales)
	key := keys[w.rng.IntN(len(keys))]
	old := w.model.sales[key]
	newTotal := old.Total + int64(1+w.rng.IntN(1000))
	newNote := w.randomNote(fmt.Sprintf("u-%d-%d", key.SiteID, key.SaleID))
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin update sale: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		UPDATE public.sale SET total = $3, note = $4
		 WHERE site_id = $1 AND sale_id = $2`,
		key.SiteID, key.SaleID, newTotal, noteArg(newNote))
	if err != nil {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("update sale: %w", err)
	}
	if tag.RowsAffected() != 1 {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("update sale affected %d rows, want 1", tag.RowsAffected())
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit update sale: %w", err)
	}
	old.Total = newTotal
	old.Note = newNote
	w.model.sales[key] = old
	return nil
}

func (w *faultWriter) updateSaleLine(ctx context.Context) error {
	keys := sortedSaleLineKeys(w.model.saleLines)
	key := keys[w.rng.IntN(len(keys))]
	old := w.model.saleLines[key]
	newItem := 1 + w.rng.IntN(10000)
	newQty := 1 + w.rng.IntN(50)
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin update sale_line: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		UPDATE public.sale_line SET item_id = $4, qty = $5
		 WHERE site_id = $1 AND sale_id = $2 AND line_no = $3`,
		key.SiteID, key.SaleID, key.LineNo, newItem, newQty)
	if err != nil {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("update sale_line: %w", err)
	}
	if tag.RowsAffected() != 1 {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("update sale_line affected %d rows, want 1", tag.RowsAffected())
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit update sale_line: %w", err)
	}
	old.ItemID = newItem
	old.Qty = newQty
	w.model.saleLines[key] = old
	return nil
}

func (w *faultWriter) updateStocktakeLines(ctx context.Context) error {
	keys := sortedStocktakeLineKeys(w.model.stockLines)
	start := w.rng.IntN(len(keys))
	count := 1 + w.rng.IntN(20)
	if count > len(keys) {
		count = len(keys)
	}
	chosen := make([]stocktakeLineKey, 0, count)
	lineNos := make([]int32, 0, count)
	for i := 0; i < count; i++ {
		k := keys[(start+i)%len(keys)]
		chosen = append(chosen, k)
		lineNos = append(lineNos, int32(k.LineNo))
	}
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin update stocktake_line: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		UPDATE public.stocktake_line SET counted_qty = counted_qty + 1
		 WHERE store_id = $1 AND stocktake_id = $2 AND line_no = ANY($3::int[])`,
		w.siteID, w.stocktakeID, lineNos)
	if err != nil {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("update stocktake_line: %w", err)
	}
	if int(tag.RowsAffected()) != len(chosen) {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("update stocktake_line affected %d rows, want %d", tag.RowsAffected(), len(chosen))
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit update stocktake_line: %w", err)
	}
	for _, k := range chosen {
		row := w.model.stockLines[k]
		row.CountedQty++
		w.model.stockLines[k] = row
	}
	return nil
}

func (w *faultWriter) deleteOne(ctx context.Context) error {
	choices := make([]int, 0, 3)
	if len(w.model.sales) > 0 {
		choices = append(choices, 0)
	}
	if len(w.model.saleLines) > 0 {
		choices = append(choices, 1)
	}
	if len(w.model.stockLines) > 0 {
		choices = append(choices, 2)
	}
	if len(choices) == 0 {
		return nil
	}
	switch choices[w.rng.IntN(len(choices))] {
	case 0:
		return w.deleteSale(ctx)
	case 1:
		return w.deleteSaleLine(ctx)
	default:
		return w.deleteStocktakeLines(ctx)
	}
}

func (w *faultWriter) deleteSale(ctx context.Context) error {
	keys := sortedSaleKeys(w.model.sales)
	key := keys[w.rng.IntN(len(keys))]
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin delete sale: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`DELETE FROM public.sale_line WHERE site_id = $1 AND sale_id = $2`,
		key.SiteID, key.SaleID); err != nil {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("delete sale children: %w", err)
	}
	tag, err := tx.Exec(ctx,
		`DELETE FROM public.sale WHERE site_id = $1 AND sale_id = $2`,
		key.SiteID, key.SaleID)
	if err != nil {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("delete sale: %w", err)
	}
	if tag.RowsAffected() != 1 {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("delete sale affected %d rows, want 1", tag.RowsAffected())
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit delete sale: %w", err)
	}
	delete(w.model.sales, key)
	for k := range w.model.saleLines {
		if k.SiteID == key.SiteID && k.SaleID == key.SaleID {
			delete(w.model.saleLines, k)
		}
	}
	delete(w.model.nextLineNo, key)
	return nil
}

func (w *faultWriter) deleteSaleLine(ctx context.Context) error {
	keys := sortedSaleLineKeys(w.model.saleLines)
	key := keys[w.rng.IntN(len(keys))]
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin delete sale_line: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		DELETE FROM public.sale_line
		 WHERE site_id = $1 AND sale_id = $2 AND line_no = $3`,
		key.SiteID, key.SaleID, key.LineNo)
	if err != nil {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("delete sale_line: %w", err)
	}
	if tag.RowsAffected() != 1 {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("delete sale_line affected %d rows, want 1", tag.RowsAffected())
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit delete sale_line: %w", err)
	}
	delete(w.model.saleLines, key)
	return nil
}

func (w *faultWriter) deleteStocktakeLines(ctx context.Context) error {
	keys := sortedStocktakeLineKeys(w.model.stockLines)
	start := w.rng.IntN(len(keys))
	count := 1 + w.rng.IntN(20)
	if count > len(keys) {
		count = len(keys)
	}
	chosen := make([]stocktakeLineKey, 0, count)
	lineNos := make([]int32, 0, count)
	for i := 0; i < count; i++ {
		k := keys[(start+i)%len(keys)]
		chosen = append(chosen, k)
		lineNos = append(lineNos, int32(k.LineNo))
	}
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin delete stocktake_line: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		DELETE FROM public.stocktake_line
		 WHERE store_id = $1 AND stocktake_id = $2 AND line_no = ANY($3::int[])`,
		w.siteID, w.stocktakeID, lineNos)
	if err != nil {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("delete stocktake_line: %w", err)
	}
	if int(tag.RowsAffected()) != len(chosen) {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("delete stocktake_line affected %d rows, want %d", tag.RowsAffected(), len(chosen))
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit delete stocktake_line: %w", err)
	}
	for _, k := range chosen {
		delete(w.model.stockLines, k)
	}
	return nil
}

func (w *faultWriter) rollbackOne(ctx context.Context) error {
	if w.rng.IntN(2) == 0 {
		return w.rollbackTrading(ctx)
	}
	return w.rollbackBulk(ctx)
}

func (w *faultWriter) rollbackTrading(ctx context.Context) error {
	if len(w.model.sales) > 0 && w.rng.IntN(2) == 0 {
		keys := sortedSaleKeys(w.model.sales)
		key := keys[w.rng.IntN(len(keys))]
		old := w.model.sales[key]
		tx, err := w.pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin rollback sale update: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE public.sale SET total = $3, note = $4
			 WHERE site_id = $1 AND sale_id = $2`,
			key.SiteID, key.SaleID, old.Total+1, noteArg(old.Note)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("rollback sale update: %w", err)
		}
		if err := tx.Rollback(ctx); err != nil {
			return fmt.Errorf("rollback sale update tx: %w", err)
		}
		return nil
	}

	saleID := w.model.nextSaleID
	w.model.nextSaleID++
	total := int64(1000 + w.rng.IntN(9000))
	note := w.randomNote(fmt.Sprintf("rb-%d-%d", w.siteID, saleID))
	lineCount := 1 + w.rng.IntN(5)
	lines := make([]saleLineRow, 0, lineCount)
	for i := 1; i <= lineCount; i++ {
		lines = append(lines, saleLineRow{
			SiteID: w.siteID,
			SaleID: saleID,
			LineNo: i,
			ItemID: 1 + w.rng.IntN(10000),
			Qty:    1 + w.rng.IntN(10),
		})
	}
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin rollback sale insert: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO public.sale (site_id, sale_id, total, note)
		VALUES ($1, $2, $3, $4)`,
		w.siteID, saleID, total, noteArg(note)); err != nil {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("rollback insert sale: %w", err)
	}
	if err := insertSaleLinesTx(ctx, tx, lines); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	if err := tx.Rollback(ctx); err != nil {
		return fmt.Errorf("rollback sale insert tx: %w", err)
	}
	return nil
}

func (w *faultWriter) rollbackBulk(ctx context.Context) error {
	if len(w.model.stockLines) > 0 && w.rng.IntN(2) == 0 {
		keys := sortedStocktakeLineKeys(w.model.stockLines)
		key := keys[w.rng.IntN(len(keys))]
		tx, err := w.pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin rollback stocktake update: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE public.stocktake_line SET counted_qty = counted_qty + 1
			 WHERE store_id = $1 AND stocktake_id = $2 AND line_no = $3`,
			key.StoreID, key.StocktakeID, key.LineNo); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("rollback stocktake update: %w", err)
		}
		if err := tx.Rollback(ctx); err != nil {
			return fmt.Errorf("rollback stocktake update tx: %w", err)
		}
		return nil
	}

	count := 1 + w.rng.IntN(10)
	nextLine := w.model.nextStockLineNo
	w.model.nextStockLineNo += count
	rows := make([]stocktakeLineRow, 0, count)
	for i := 0; i < count; i++ {
		rows = append(rows, stocktakeLineRow{
			StoreID:     w.siteID,
			StocktakeID: w.stocktakeID,
			LineNo:      nextLine,
			ItemID:      1 + w.rng.IntN(10000),
			CountedQty:  w.rng.IntN(1000),
		})
		nextLine++
	}
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin rollback stocktake insert: %w", err)
	}
	if err := insertStocktakeLinesTx(ctx, tx, rows); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	if err := tx.Rollback(ctx); err != nil {
		return fmt.Errorf("rollback stocktake insert tx: %w", err)
	}
	return nil
}
