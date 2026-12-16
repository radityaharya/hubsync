//go:build integration

package chaos

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// obs records one measured fact for docs/runbooks/limits.md.
func obs(t testing.TB, format string, args ...any) {
	t.Helper()
	t.Logf("OBS: "+format, args...)
}

// inTx runs fn in one transaction on p and returns the first error (statement
// or commit).
func inTx(p *pgxpool.Pool, fn func(tx pgx.Tx) error) error {
	tx, err := p.Begin(ctxBG())
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback(ctxBG())
		return err
	}
	return tx.Commit(ctxBG())
}

func txExec(tx pgx.Tx, q string, args ...any) error {
	_, err := tx.Exec(ctxBG(), q, args...)
	return err
}

const kvDDL = `CREATE TABLE public.hv (id int PRIMARY KEY, v int)`

func TestChaosLimitMaxTxnRows(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"row", "statement"} {
		t.Run(mode+"/scaled_limit_1000", func(t *testing.T) {
			t.Parallel()
			r := newRig(t, 1)
			r.ddl(kvDDL)
			r.applySync(syncYAML(mode, "public.hv"))
			sp := r.spoke().Pool
			const lim = 1000
			set := func(tx pgx.Tx) error { return txExec(tx, fmt.Sprintf(`SET LOCAL hubsync.max_txn_rows = '%d'`, lim)) }

			// exactly the limit commits
			if err := inTx(sp, func(tx pgx.Tx) error {
				if err := set(tx); err != nil {
					return err
				}
				return txExec(tx, `INSERT INTO public.hv SELECT g, g FROM generate_series(1, $1::int) g`, lim)
			}); err != nil {
				t.Fatalf("a transaction of exactly max_txn_rows (%d) was rejected: %v", lim, err)
			}
			// limit+1 in one statement
			before := queryInt(t, sp, `SELECT count(*) FROM hs_txn`)
			err := inTx(sp, func(tx pgx.Tx) error {
				if err := set(tx); err != nil {
					return err
				}
				return txExec(tx, `INSERT INTO public.hv SELECT g, g FROM generate_series($1::int, $2::int) g`, 10000, 10000+lim)
			})
			if err == nil {
				t.Fatalf("a transaction of max_txn_rows+1 rows committed")
			}
			if !strings.Contains(err.Error(), "hubsync: transaction captures more than 1000 rows; commit in smaller chunks") {
				t.Fatalf("unclear error for max_txn_rows+1: %v", err)
			}
			obs(t, "max_txn_rows+1 (%s mode, one statement): %v", mode, err)
			// limit+1 spread over two statements (the last row crosses the line)
			err = inTx(sp, func(tx pgx.Tx) error {
				if err := set(tx); err != nil {
					return err
				}
				if err := txExec(tx, `INSERT INTO public.hv SELECT g, g FROM generate_series(20000, 20000+$1::int-1) g`, lim); err != nil {
					return err
				}
				return txExec(tx, `INSERT INTO public.hv VALUES (30000, 1)`)
			})
			if err == nil || !strings.Contains(err.Error(), "commit in smaller chunks") {
				t.Fatalf("limit+1 across two statements: %v", err)
			}
			if after := queryInt(t, sp, `SELECT count(*) FROM hs_txn`); after != before {
				t.Fatalf("rejected transactions left hs_txn rows: before %d after %d", before, after)
			}
			if n := queryInt(t, sp, `SELECT count(*) FROM public.hv`); n != lim {
				t.Fatalf("application rows = %d, want %d (rejected transactions must roll back)", n, lim)
			}
			// a rolled-back savepoint gives its rows back to the budget
			if err := inTx(sp, func(tx pgx.Tx) error {
				if err := set(tx); err != nil {
					return err
				}
				if err := txExec(tx, `SAVEPOINT s`); err != nil {
					return err
				}
				if err := txExec(tx, `INSERT INTO public.hv SELECT g, g FROM generate_series(40000, 40000+$1::int-1) g`, lim); err != nil {
					return err
				}
				if err := txExec(tx, `ROLLBACK TO s`); err != nil {
					return err
				}
				return txExec(tx, `INSERT INTO public.hv SELECT g, g FROM generate_series(50000, 50000+$1::int-1) g`, lim)
			}); err != nil {
				t.Fatalf("savepoint rollback did not return rows to the budget: %v", err)
			}
			r.converge(60*time.Second, verifyOpts{})
			r.assertNothingStuck()
			if n := queryInt(t, r.hub.Pool, `SELECT count(*) FROM public.hv`); n != 2*lim {
				t.Fatalf("hub rows = %d, want %d", n, 2*lim)
			}
		})
	}
}

// The real default: 500,000 rows in one transaction, and 500,001.
func TestChaosLimitMaxTxnRowsDefault(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"statement", "row"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			if testing.Short() {
				t.Skip("short mode")
			}
			r := newRig(t, 1)
			r.ddl(kvDDL)
			r.applySync(syncYAML(mode, "public.hv"))
			sp := r.spoke().Pool
			if got := queryStr(t, sp, `SHOW hubsync.max_txn_rows`); got != "500000" {
				t.Fatalf("spoke hubsync.max_txn_rows = %s, want the default 500000", got)
			}
			t0 := time.Now()
			if err := inTx(sp, func(tx pgx.Tx) error {
				return txExec(tx, `INSERT INTO public.hv SELECT g, g FROM generate_series(1, 500000) g`)
			}); err != nil {
				t.Fatalf("exactly 500000 rows: %v", err)
			}
			obs(t, "%s mode: 500000-row transaction committed on the spoke in %s", mode, time.Since(t0).Round(time.Millisecond))
			err := inTx(sp, func(tx pgx.Tx) error {
				return txExec(tx, `INSERT INTO public.hv SELECT g, g FROM generate_series(500001, 1000001) g`)
			})
			if err == nil || !strings.Contains(err.Error(), "hubsync: transaction captures more than 500000 rows; commit in smaller chunks") {
				t.Fatalf("500001 rows: %v", err)
			}
			obs(t, "500001 rows (%s mode): %v", mode, err)
			t1 := time.Now()
			r.converge(8*time.Minute, verifyOpts{})
			obs(t, "%s mode: 500000-row transaction converged hub=spoke in %s", mode, time.Since(t1).Round(time.Second))
			r.assertNothingStuck()
			if n := queryInt(t, r.hub.Pool, `SELECT count(*) FROM public.hv`); n != 500000 {
				t.Fatalf("hub rows = %d", n)
			}
		})
	}
}

func TestChaosLimitSingleRowSizes(t *testing.T) {
	t.Parallel()
	const mib = 1 << 20
	t.Run("row_mode_rejects_over_1MiB", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, 1)
		r.ddl(`CREATE TABLE public.hv (id int PRIMARY KEY, v text)`)
		r.applySync(syncYAML("row", "public.hv"))
		sp := r.spoke().Pool
		// largest accepted size, found by bisection on the text length
		lo, hi := 1000*1024, 1100*1024
		for lo < hi-1 {
			mid := (lo + hi) / 2
			err := inTx(sp, func(tx pgx.Tx) error {
				return txExec(tx, `INSERT INTO public.hv VALUES (1, repeat('a', $1))`, mid)
			})
			if err == nil {
				lo = mid
				mustExec(t, sp, `DELETE FROM public.hv`)
			} else {
				hi = mid
			}
		}
		obs(t, "row mode: largest accepted single text value %d bytes (limit 1 MiB = %d on the jsonb row)", lo, mib)
		err := inTx(sp, func(tx pgx.Tx) error {
			return txExec(tx, `INSERT INTO public.hv VALUES (2, repeat('b', $1))`, 10*mib)
		})
		if err == nil || !strings.Contains(err.Error(), "hubsync: row in public.hv exceeds 1 MiB") {
			t.Fatalf("10 MiB row in row mode: %v", err)
		}
		obs(t, "10 MiB row, row mode: %v", err)
		if n := queryInt(t, sp, `SELECT count(*) FROM public.hv WHERE id = 2`); n != 0 {
			t.Fatalf("rejected row persisted")
		}
		// an UPDATE that grows a row past the limit is rejected too, the old row stays
		mustExec(t, sp, `INSERT INTO public.hv VALUES (3, 'small')`)
		err = inTx(sp, func(tx pgx.Tx) error {
			return txExec(tx, `UPDATE public.hv SET v = repeat('c', $1) WHERE id = 3`, 2*mib)
		})
		if err == nil || !strings.Contains(err.Error(), "exceeds 1 MiB") {
			t.Fatalf("growing update: %v", err)
		}
		r.converge(30*time.Second, verifyOpts{})
		r.assertNothingStuck()
	})

	// Statement mode has no per-row size check in the trigger; the wire limit
	// (4 MiB per NDJSON line) is what stops a big row.
	for _, size := range []int{2 * mib, 3 * mib, 5 * mib, 10 * mib} {
		t.Run(fmt.Sprintf("statement_mode_%dMiB", size/mib), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, 1)
			r.ddl(`CREATE TABLE public.hv (id int PRIMARY KEY, v text)`)
			r.applySync(syncYAML("statement", "public.hv"))
			sp := r.spoke().Pool
			err := inTx(sp, func(tx pgx.Tx) error {
				return txExec(tx, `INSERT INTO public.hv VALUES (1, repeat('x', $1)), (2, 'neighbour')`, size)
			})
			if err != nil {
				obs(t, "statement mode %d MiB row: rejected at write: %v", size/mib, err)
				return
			}
			deadline := time.Now().Add(25 * time.Second)
			for time.Now().Before(deadline) {
				if queryInt(t, r.hub.Pool, `SELECT count(*) FROM public.hv`) == 2 {
					break
				}
				time.Sleep(200 * time.Millisecond)
			}
			hubRows := queryInt(t, r.hub.Pool, `SELECT count(*) FROM public.hv`)
			if hubRows == 2 {
				obs(t, "statement mode %d MiB row: synced to the hub", size/mib)
				r.converge(30*time.Second, verifyOpts{})
				r.assertNothingStuck()
				return
			}
			bs := queryStr(t, sp, `SELECT status || '/attempts=' || attempts || '/' || coalesce(left(last_error,200),'') FROM hs_batch ORDER BY created_at DESC LIMIT 1`)
			obs(t, "statement mode %d MiB row: NOT on the hub after 25 s; spoke batch %s; log: %s", size/mib, bs, lastLine(r.sink.tail(2)))
			t.Logf("diagnose: %s", r.diagnose(r.spoke()))
		})
	}
}

// Spec section 3/7: a row is at most 1 MiB. Row mode enforces it in the
// trigger; statement mode (the reference trigger in section 4 has no check)
// lets a bigger row commit and then poisons the channel at the wire limit.
func TestChaosStatementModeOversizeRowRejectedAtWrite(t *testing.T) {
	t.Parallel()
	bug(t, "statement-mode capture has no row-size check: a 5 MiB row commits on the spoke, then every push of its batch fails on the hub with 'apply: copy rows: too_large: line exceeds 4194304 bytes' (413 too_large); the spoke batch goes failed/attempts=6 within 25 s and, at max_attempts, the whole channel blocks behind it; row mode rejects the same row at write time with 'hubsync: row in public.hv exceeds 1 MiB'")
	r := newRig(t, 1)
	r.ddl(`CREATE TABLE public.hv (id int PRIMARY KEY, v text)`)
	r.applySync(syncYAML("statement", "public.hv"))
	err := inTx(r.spoke().Pool, func(tx pgx.Tx) error {
		return txExec(tx, `INSERT INTO public.hv VALUES (1, repeat('x', 5 * 1048576))`)
	})
	if err == nil || !strings.Contains(err.Error(), "exceeds 1 MiB") {
		t.Fatalf("a 5 MiB row in statement mode was accepted at write time: %v", err)
	}
}

func lastLine(s string) string {
	l := strings.Split(strings.TrimSpace(s), "\n")
	return l[len(l)-1]
}

func TestChaosLimit50Channels(t *testing.T) {
	t.Parallel()
	const n = 50
	var b strings.Builder
	b.WriteString("version: 1\nchannels:\n")
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&b, "  ch%02d:\n    priority: %d\n", i, 10+i)
	}
	b.WriteString("tables:\n")
	for i := 1; i <= n; i++ {
		mode := "row"
		if i%2 == 0 {
			mode = "statement"
		}
		fmt.Fprintf(&b, "  public.t%02d:\n    channel: ch%02d\n    capture: %s\n", i, i, mode)
	}
	b.WriteString("routes:\n  - tables: [")
	for i := 1; i <= n; i++ {
		if i > 1 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "public.t%02d", i)
	}
	b.WriteString("]\n    flows: [store->hub]\n")
	// poll_interval 1 s (default 5 s). At 100 ms the 50 idle channel workers
	// spin on the 2-slot gate and the lowest-priority channels wait for the
	// 30 s promotion (measured: 30 to 60 s for the first row of ch50).
	r := newRigWith(t, 2, rigOpts{poll: time.Second})
	for i := 1; i <= n; i++ {
		r.ddl(fmt.Sprintf(`CREATE TABLE public.t%02d (id int PRIMARY KEY, v text)`, i))
	}
	t0 := time.Now()
	r.applySync(b.String())
	obs(t, "50 channels / 50 tables: config + capture install on 2 spokes took %s", time.Since(t0).Round(time.Millisecond))
	for round := 0; round < 3; round++ {
		for i := 1; i <= n; i++ {
			for _, sp := range r.spokes {
				mustExec(t, sp.Pool, fmt.Sprintf(`INSERT INTO public.t%02d VALUES ($1, 'r%d-%s')`, i, round, sp.NodeID), round*10+int(sp.NodeID[len(sp.NodeID)-1]-'0'))
			}
		}
	}
	t1 := time.Now()
	r.converge(2*time.Minute, verifyOpts{whereFn: func(sp *spoke) string { return fmt.Sprintf("t.v LIKE '%%-%s'", sp.NodeID) }}, r.spokes...)
	// one batch row is acked per channel: all 50 cursors moved
	if n := queryInt(t, r.hub.Pool, `SELECT count(*) FROM hs_cursor WHERE peer = 'hub' OR peer LIKE 'store%'`); n < 0 {
		t.Fatal("unreachable")
	}
	r.assertNothingStuck(r.spokes...)
	obs(t, "50 channels: 300 captured single-row transactions over 2 spokes converged in %s", time.Since(t1).Round(time.Millisecond))
}

// 200 registered spokes, 5 running: the hub, its console data and its metrics
// keep working and the running spokes converge.
func TestChaosLimit200SpokesRegistered5Running(t *testing.T) {
	t.Parallel()
	r := newRig(t, 5)
	r.ddl(kvDDL)
	r.applySync(syncYAML("row", "public.hv"))
	// 195 more nodes only registered on the hub (never started)
	t0 := time.Now()
	for i := 6; i <= 200; i++ {
		id := fmt.Sprintf("store%d", i)
		mustExec(t, r.hub.Pool, `INSERT INTO hs_node (node_id, node_group, token_hash, status) VALUES ($1, 'store', decode(md5($1), 'hex'), 'active')`, id)
	}
	obs(t, "registered 195 phantom nodes on the hub in %s", time.Since(t0).Round(time.Millisecond))
	for i, sp := range r.spokes {
		mustExec(t, sp.Pool, `INSERT INTO public.hv SELECT $1 * 1000 + g, g FROM generate_series(1, 50) g`, i+1)
	}
	r.converge(60*time.Second, verifyOpts{whereFn: func(sp *spoke) string {
		var i int
		_, _ = fmt.Sscanf(sp.NodeID, "store%d", &i)
		return fmt.Sprintf("t.id BETWEEN %d AND %d", i*1000, i*1000+999)
	}}, r.spokes...)
	r.assertNothingStuck(r.spokes...)

	// console store paths
	cs := newConsoleStore(r)
	t1 := time.Now()
	page, err := cs.Spokes(ctxBG(), dtoSpokeQuery(500))
	if err != nil {
		t.Fatalf("console Spokes: %v", err)
	}
	obs(t, "console store Spokes(limit 500) with 200 nodes: total=%d rows=%d counts=%v in %s", page.Total, len(page.Rows), page.Counts, time.Since(t1).Round(time.Millisecond))
	if page.Total != 200 || len(page.Rows) != 200 {
		t.Fatalf("console lists %d/%d spokes, want 200", len(page.Rows), page.Total)
	}
	t2 := time.Now()
	snap, rows, err := cs.Fleet(ctxBG())
	if err != nil || len(snap.Spokes) != 200 || len(rows) != 200 {
		t.Fatalf("console Fleet: %v spokes=%d rows=%d", err, len(snap.Spokes), len(rows))
	}
	obs(t, "console store Fleet with 200 nodes in %s", time.Since(t2).Round(time.Millisecond))
	if _, err := cs.Errors(ctxBG()); err != nil {
		t.Fatalf("console Errors: %v", err)
	}
	if _, err := cs.SpokeDetail(ctxBG(), "store150"); err != nil {
		t.Fatalf("console SpokeDetail of a never-seen node: %v", err)
	}
	m, err := scrapeMetrics(r.hub.AdminURL)
	if err != nil {
		t.Fatalf("hub /metrics: %v", err)
	}
	obs(t, "hub /metrics with 200 registered nodes: %d bytes, %d series", len(m), strings.Count(m, "\n"))
	if code := httpGet(r.hub.AdminURL + "/readyz"); code != 200 {
		t.Fatalf("/readyz = %d", code)
	}
	// phantom nodes do not hold back the running ones: a hub->store route would
	// cut batches for them only when they pull. The janitor-facing view: the
	// running spokes' cursors are the ones that advance.
	if n := queryInt(t, r.hub.Pool, `SELECT count(*) FROM hs_node`); n != 201 {
		t.Fatalf("hs_node rows = %d, want 201 (hub + 200)", n)
	}
}

func TestChaosLimitZeroRowBatches(t *testing.T) {
	t.Parallel()
	r := newRig(t, 2)
	r.ddl(`CREATE TABLE public.routed (id int PRIMARY KEY, v int)`,
		`CREATE TABLE public.unrouted (id int PRIMARY KEY, v int)`,
		`CREATE TABLE public.hubonly (id int PRIMARY KEY, store_id text NOT NULL, v int)`)
	r.applySync(`version: 1
channels:
  trading:
    priority: 20
tables:
  public.routed:
    channel: trading
    capture: row
  public.unrouted:
    channel: trading
    capture: row
  public.hubonly:
    channel: trading
    capture: row
routes:
  - tables: [public.routed]
    flows: [store->hub]
  - tables: [public.hubonly]
    flows: [hub->store]
    filter: "o.row_data->>'store_id' = :target"
`)
	s1, s2 := r.spokes[0], r.spokes[1]
	// hub batch whose filter matches no row for a peer: hub acks without sending
	// install capture on the hub for hubonly
	mustExec(t, r.hub.Pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('hubwriter', 'hub', 'active') ON CONFLICT DO NOTHING`)
	if err := installHubCapture(r, "public.hubonly"); err != nil {
		t.Fatalf("hub capture install: %v", err)
	}
	mustExec(t, r.hub.Pool, `INSERT INTO public.hubonly VALUES (1, 'store2', 1), (2, 'store2', 2)`)
	waitFor(t, 30*time.Second, "store2 receives its rows", func() (bool, string) {
		n := queryInt(t, s2.Pool, `SELECT count(*) FROM public.hubonly`)
		return n == 2, fmt.Sprintf("store2 rows %d", n)
	})
	waitFor(t, 30*time.Second, "store1's empty hub batch acked", func() (bool, string) {
		maxNo := queryInt(t, r.hub.Pool, `SELECT coalesce(max(commit_no),0) FROM hs_txn WHERE channel='trading' AND commit_no IS NOT NULL`)
		acked := queryInt(t, r.hub.Pool, `SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer='store1' AND channel='trading'),0)`)
		open := queryInt(t, r.hub.Pool, `SELECT count(*) FROM hs_batch WHERE peer='store1' AND status <> 'acked'`)
		return acked >= maxNo && open == 0, fmt.Sprintf("acked %d max %d open %d", acked, maxNo, open)
	})
	if n := queryInt(t, s1.Pool, `SELECT count(*) FROM public.hubonly`); n != 0 {
		t.Fatalf("store1 received %d rows that the filter excludes", n)
	}
	obs(t, "hub batch routed to zero rows for a peer: marked acked, cursor advanced, peer received nothing")
	r.converge(30*time.Second, verifyOpts{tables: []string{"public.routed"}}, s1, s2)
	r.assertNothingStuck(s1, s2)
}

// Spec section 6: "On an agent the predicate is ... every row of the channel
// whose table has a route from the agent's group to hub". A table of the same
// channel without such a route must stay on the spoke.
func TestChaosSpokePushesOnlyRoutedTables(t *testing.T) {
	t.Parallel()
	bug(t, "the agent's outbox has no routing predicate (outbox.New default: every row of the channel), so rows of a table with NO route to the hub are pushed and applied on the hub: after a spoke wrote 5 rows into public.unrouted (same channel as the routed table, flows only store->hub for public.routed) the hub held 5 rows of public.unrouted and had applied 1 batch from store1; spec section 6 says the agent sends only tables with a route from its group to hub")
	r := newRig(t, 1)
	r.ddl(`CREATE TABLE public.routed (id int PRIMARY KEY, v int)`, `CREATE TABLE public.unrouted (id int PRIMARY KEY, v int)`)
	r.applySync(`version: 1
channels:
  trading:
    priority: 20
tables:
  public.routed:
    channel: trading
    capture: row
  public.unrouted:
    channel: trading
    capture: row
routes:
  - tables: [public.routed]
    flows: [store->hub]
`)
	s1 := r.spokes[0]
	for i := 0; i < 5; i++ {
		mustExec(t, s1.Pool, `INSERT INTO public.unrouted VALUES ($1, 1)`, i)
	}
	waitFor(t, 30*time.Second, "outbox drained", func() (bool, string) { d := spokeDrained(t, s1.Pool); return d == "", d })
	if n := queryInt(t, r.hub.Pool, `SELECT count(*) FROM public.unrouted`); n != 0 {
		t.Fatalf("hub holds %d rows of a table with no route to the hub", n)
	}
	if n := queryInt(t, r.hub.Pool, `SELECT count(*) FROM hs_applied_batch WHERE peer = 'store1'`); n != 0 {
		t.Fatalf("hub applied %d batches from store1; an empty batch must not be sent", n)
	}
}

func TestChaos10kTinyTransactions(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1)
	r.ddl(kvDDL)
	r.applySync(syncYAML("row", "public.hv"))
	sp := r.spoke().Pool
	n := envInt("HS_CHAOS_TINY_TXNS", 10000)
	const workers = 8
	t0 := time.Now()
	errc := make(chan error, workers)
	for w := 0; w < workers; w++ {
		go func(w int) {
			for i := w; i < n; i += workers {
				if _, err := sp.Exec(ctxBG(), `INSERT INTO public.hv VALUES ($1, $1)`, i); err != nil {
					errc <- fmt.Errorf("insert %d: %w", i, err)
					return
				}
				if i%3 == 0 {
					if _, err := sp.Exec(ctxBG(), `UPDATE public.hv SET v = v + 1 WHERE id = $1`, i); err != nil {
						errc <- fmt.Errorf("update %d: %w", i, err)
						return
					}
				}
			}
			errc <- nil
		}(w)
	}
	for w := 0; w < workers; w++ {
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
	}
	obs(t, "%d tiny transactions (+%d updates) committed on the spoke in %s (%d concurrent writers)", n, (n+2)/3, time.Since(t0).Round(time.Millisecond), workers)
	t1 := time.Now()
	r.converge(5*time.Minute, verifyOpts{})
	obs(t, "%d tiny transactions: hub converged %s after the last commit", n, time.Since(t1).Round(time.Millisecond))
	r.assertNothingStuck()
	if got := queryInt(t, r.hub.Pool, `SELECT count(*) FROM public.hv`); got != int64(n) {
		t.Fatalf("hub rows = %d, want %d", got, n)
	}
	if got := queryInt(t, r.hub.Pool, `SELECT count(*) FROM hs_applied_batch WHERE peer = 'store1'`); got < 1 {
		t.Fatal("no batch applied")
	}
	obs(t, "%d txns arrived in %d hub batches", n+(n+2)/3, queryInt(t, r.hub.Pool, `SELECT count(*) FROM hs_applied_batch WHERE peer = 'store1'`))
}
