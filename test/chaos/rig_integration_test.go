//go:build integration

// Package chaos throws hostile data, hostile identifiers, hard limits and
// killed processes at a real hub, real agents and real Postgres, and ends every
// case with an `admin verify`-style equality check (internal/verify) plus a
// check that nothing is stuck (no failed batch, outbox drained).
package chaos

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/hub"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
	"hubsync/internal/verify"
)

func ctxBG() context.Context { return context.Background() }

func mustExec(t testing.TB, p *pgxpool.Pool, q string, args ...any) {
	t.Helper()
	if _, err := p.Exec(ctxBG(), q, args...); err != nil {
		t.Fatalf("exec %.200q: %v", q, err)
	}
}

func queryInt(t testing.TB, p *pgxpool.Pool, q string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := p.QueryRow(ctxBG(), q, args...).Scan(&n); err != nil {
		t.Fatalf("query %.200q: %v", q, err)
	}
	return n
}

func queryStr(t testing.TB, p *pgxpool.Pool, q string, args ...any) string {
	t.Helper()
	var s string
	if err := p.QueryRow(ctxBG(), q, args...).Scan(&s); err != nil {
		t.Fatalf("query %.200q: %v", q, err)
	}
	return s
}

// scale reads an integer knob from the environment (soak-style runs).
func envInt(key string, def int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		var n int
		if _, err := fmt.Sscanf(v, "%d", &n); err == nil && n > 0 {
			return n
		}
	}
	return def
}

// rig is one in-process hub plus n running agents, each with a real migrated
// Postgres database.
type rig struct {
	t      *testing.T
	hub    *testutil.Hub
	spokes []*spoke
	sink   *logSink
	tables int // registered tables (from the last setup)
}

// newRig starts a hub and n agents (store1..storeN), all active.
func newRig(t *testing.T, n int) *rig { return newRigWith(t, n, rigOpts{}) }

// rigOpts tunes the hub and the spokes of a rig.
type rigOpts struct {
	hub   func(*hub.Options)
	clock clock.Clock // spoke clock (fake in blocked-channel cases)
	rand  clock.Rand  // spoke backoff randomness
	poll  time.Duration
}

// zeroRand makes agent backoff waits zero, so retries run back to back.
type zeroRand struct{}

func (zeroRand) Int64N(int64) int64 { return 0 }

func newRigWith(t *testing.T, n int, o rigOpts) *rig {
	t.Helper()
	sink, lg := newSink()
	h := startHub(t, sink, lg, o.hub)
	r := &rig{t: t, hub: h, sink: sink}
	poll := o.poll
	if poll == 0 {
		poll = 100 * time.Millisecond
	}
	for i := 1; i <= n; i++ {
		sp := newSpoke(t, h, fmt.Sprintf("store%d", i), sink, lg, poll)
		sp.clk, sp.rng = o.clock, o.rand
		mustExec(t, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, sp.NodeID)
		r.spokes = append(r.spokes, sp)
	}
	for _, sp := range r.spokes {
		sp.start(t)
	}
	t.Cleanup(func() {
		for _, sp := range r.spokes {
			sp.stop(t)
		}
	})
	waitFor(t, 20*time.Second, "hello", func() (bool, string) {
		for _, sp := range r.spokes {
			if !sp.lastHelloOK() {
				return false, sp.NodeID
			}
		}
		return true, ""
	})
	return r
}

func (r *rig) spoke() *spoke { return r.spokes[0] }

// ddl runs the statements on the hub and every running spoke.
func (r *rig) ddl(stmts ...string) {
	r.t.Helper()
	for _, s := range stmts {
		mustExec(r.t, r.hub.Pool, s)
		for _, a := range r.spokes {
			mustExec(r.t, a.Pool, s)
		}
	}
}

// applySync applies a sync.yaml on the hub and waits until every spoke has the
// config and verified capture triggers.
func (r *rig) applySync(yaml string) {
	r.t.Helper()
	f, err := syncconf.Parse([]byte(yaml))
	if err != nil {
		r.t.Fatalf("parse sync config: %v", err)
	}
	res, err := admin.Apply(ctxBG(), r.hub.Pool, f, admin.ApplyOptions{Confirm: true})
	if err != nil {
		r.t.Fatalf("admin apply: %v", err)
	}
	r.tables = len(f.Tables)
	for _, a := range r.spokes {
		a := a
		waitFor(r.t, 60*time.Second, a.NodeID+" config+capture", func() (bool, string) {
			v := queryInt(r.t, a.Pool, `SELECT coalesce((SELECT value::bigint FROM hs_meta WHERE key='config_version'),0)`)
			if v != res.ConfigVersion {
				return false, fmt.Sprintf("config_version %d want %d", v, res.ConfigVersion)
			}
			if n := queryInt(r.t, a.Pool, `SELECT count(*) FROM hs_table`); int(n) != r.tables {
				return false, fmt.Sprintf("hs_table rows %d want %d", n, r.tables)
			}
			drift, err := admin.NewCaptureInstaller(a.Pool).Verify(ctxBG())
			if err != nil {
				return false, err.Error()
			}
			if len(drift) > 0 {
				return false, fmt.Sprintf("capture drift: %+v", drift)
			}
			return true, ""
		})
	}
}

func waitFor(t testing.TB, timeout time.Duration, what string, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	last := ""
	for {
		ok, detail := cond()
		if ok {
			return
		}
		last = detail
		if time.Now().After(deadline) {
			t.Fatalf("timeout after %s waiting for %s: %s", timeout, what, last)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// spokeDrained reports why the spoke still has work in flight ("" when clean).
func spokeDrained(t testing.TB, p *pgxpool.Pool) string {
	t.Helper()
	pending := queryInt(t, p, `SELECT count(*) FROM hs_txn t
		WHERE t.commit_no IS NOT NULL
		  AND t.commit_no > coalesce((SELECT acked_no FROM hs_cursor c WHERE c.peer = 'hub' AND c.channel = t.channel), 0)`)
	if pending > 0 {
		return fmt.Sprintf("%d committed txns above acked_no", pending)
	}
	open := queryInt(t, p, `SELECT count(*) FROM hs_batch WHERE status IN ('ready','sent','failed')`)
	if open > 0 {
		return fmt.Sprintf("%d unacked batches", open)
	}
	return ""
}

// hubDrained reports why the hub still has an unacked batch for peer ("" when
// clean). A hub batch is marked acked only after the spoke's ack request is
// processed, so the spoke can already hold the batch's rows while this is
// still open.
func hubDrained(t testing.TB, p *pgxpool.Pool, peer string) string {
	t.Helper()
	open := queryInt(t, p, `SELECT count(*) FROM hs_batch WHERE peer = $1 AND status IN ('ready','sent','failed')`, peer)
	if open > 0 {
		return fmt.Sprintf("%d unacked batches for %s", open, peer)
	}
	return ""
}

// verifyOpts selects what to compare for a spoke. Default: every hub table.
type verifyOpts struct {
	tables  []string
	where   string
	whereFn func(*spoke) string // per-spoke predicate (hub holds every spoke's rows)
}

func (r *rig) compare(a *spoke, vo verifyOpts) (verify.Report, error) {
	where := vo.where
	if vo.whereFn != nil {
		where = vo.whereFn(a)
	}
	return verify.Compare(ctxBG(), r.hub.Pool, a.Pool, verify.Options{Tables: vo.tables, Where: where})
}

func reportText(rep verify.Report) string {
	var b bytes.Buffer
	_ = rep.WriteText(&b)
	return b.String()
}

// converge waits for hub == spoke on every table (internal/verify, the engine
// behind `admin verify`) for the given spokes, then for every outbox to drain:
// each spoke's outbox and the hub's outbox toward that spoke (batches acked).
func (r *rig) converge(timeout time.Duration, vo verifyOpts, spokes ...*spoke) {
	r.t.Helper()
	if len(spokes) == 0 {
		spokes = r.spokes[:1]
	}
	for _, a := range spokes {
		a := a
		waitFor(r.t, timeout, a.NodeID+" converged with hub", func() (bool, string) {
			rep, err := r.compare(a, vo)
			if err != nil {
				return false, "verify: " + err.Error()
			}
			if !rep.Equal() {
				return false, "verify mismatch:\n" + reportText(rep) + r.diagnose(a)
			}
			if d := spokeDrained(r.t, a.Pool); d != "" {
				return false, "spoke not drained: " + d + r.diagnose(a)
			}
			if d := hubDrained(r.t, r.hub.Pool, a.NodeID); d != "" {
				return false, "hub not drained: " + d + r.diagnose(a)
			}
			return true, ""
		})
	}
}

// assertNothingStuck checks the hub and the given spokes hold no failed batch,
// no dead letter, no blocked node and no unacked batch.
func (r *rig) assertNothingStuck(spokes ...*spoke) {
	r.t.Helper()
	if len(spokes) == 0 {
		spokes = r.spokes[:1]
	}
	for _, q := range []struct{ what, sql string }{
		{"hub failed batches", `SELECT count(*) FROM hs_batch WHERE status = 'failed'`},
		{"hub unacked batches", `SELECT count(*) FROM hs_batch WHERE status IN ('ready','sent','failed')`},
		{"hub dead letters", `SELECT count(*) FROM hs_dead_letter`},
		{"hub blocked nodes", `SELECT count(*) FROM hs_node WHERE status IN ('blocked','disabled')`},
	} {
		if n := queryInt(r.t, r.hub.Pool, q.sql); n != 0 {
			r.t.Errorf("%s = %d, want 0", q.what, n)
		}
	}
	for _, a := range spokes {
		if n := queryInt(r.t, a.Pool, `SELECT count(*) FROM hs_batch WHERE status = 'failed'`); n != 0 {
			r.t.Errorf("%s failed batches = %d, want 0", a.NodeID, n)
		}
		if d := spokeDrained(r.t, a.Pool); d != "" {
			r.t.Errorf("%s outbox not drained: %s", a.NodeID, d)
		}
	}
}

// diagnose summarises batch state and last errors on both sides, for failure
// messages only.
func (r *rig) diagnose(a *spoke) string {
	var b strings.Builder
	for _, side := range []struct {
		name string
		p    *pgxpool.Pool
	}{{"hub", r.hub.Pool}, {a.NodeID, a.Pool}} {
		rows, err := side.p.Query(ctxBG(), `SELECT peer, channel, status, attempts, coalesce(left(last_error, 400), '') FROM hs_batch
			WHERE status <> 'acked' ORDER BY created_at LIMIT 5`)
		if err != nil {
			fmt.Fprintf(&b, "\n  %s: batch query: %v", side.name, err)
			continue
		}
		for rows.Next() {
			var peer, ch, st, le string
			var at int
			if err := rows.Scan(&peer, &ch, &st, &at, &le); err == nil {
				fmt.Fprintf(&b, "\n  %s batch peer=%s ch=%s status=%s attempts=%d last_error=%q", side.name, peer, ch, st, at, le)
			}
		}
		rows.Close()
	}
	if r.sink != nil {
		fmt.Fprintf(&b, "\n  log tail (WARN+):\n%s", r.sink.tail(12))
	}
	return b.String()
}
