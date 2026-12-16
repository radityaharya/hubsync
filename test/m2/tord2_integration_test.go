//go:build integration

package m2_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/testutil"
)

const (
	tord2Channel = "trading"
	tord2DDL     = `CREATE TABLE public.tord2_kv (
		id int PRIMARY KEY,
		v  int NOT NULL
	)`
	tord2Config = `version: 1
channels:
  trading:
    priority: 20
tables:
  public.tord2_kv:
    channel: trading
    capture: row
routes:
  - tables: [public.tord2_kv]
    flows: [store->hub]
`
)

// tord2StartStack starts one in-process hub and one store agent, applies the
// store->hub sync config, and waits until the spoke has pulled the config,
// installed capture triggers and completed an active hello.
func tord2StartStack(t *testing.T) (*testutil.Hub, *testutil.Agent) {
	t.Helper()
	h := testutil.StartHub(t)
	agents := testutil.StartAgents(t, h, 1, testutil.WithAgentPollInterval(50*time.Millisecond))
	a := agents[0]

	m2Exec(t, h.Pool, tord2DDL)
	m2Exec(t, a.Pool, tord2DDL)
	_, ver := m2ApplySync(t, h.Pool, tord2Config, map[string][]string{
		"public.tord2_kv": {"id"},
	})
	// StartAgents registers the node as needs_load; activate it so the agent
	// may push captured transactions to the hub.
	m2Exec(t, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, a.NodeID)

	m2WaitConfigVersion(t, a.Pool, ver, 20*time.Second)
	m2WaitFor(t, 20*time.Second, "spoke capture triggers", func() (bool, error) {
		n := m2QueryInt(t, a.Pool, `
			SELECT count(*)
			  FROM pg_trigger tg
			  JOIN pg_class c ON c.oid = tg.tgrelid
			  JOIN pg_namespace ns ON ns.oid = c.relnamespace
			 WHERE ns.nspname = 'public' AND c.relname = 'tord2_kv'
			   AND NOT tg.tgisinternal`)
		return n >= 2, nil
	})
	m2WaitFor(t, 20*time.Second, "spoke active hello", func() (bool, error) {
		resp, _, ok := a.Agent.LastHello()
		return ok && resp.NodeStatus == "active", nil
	})
	return h, a
}

// tord2WaitSynced waits until every committed transaction on the spoke is
// acknowledged by the hub and the spoke and hub tables have identical content.
func tord2WaitSynced(t *testing.T, timeout time.Duration, h *testutil.Hub, a *testutil.Agent) {
	t.Helper()
	ctx := context.Background()
	m2WaitFor(t, timeout, "spoke commits acknowledged by hub", func() (bool, error) {
		var maxNo, acked int64
		if err := a.Pool.QueryRow(ctx, `
			SELECT coalesce(max(commit_no), 0)
			  FROM hs_txn
			 WHERE channel = $1 AND commit_no IS NOT NULL`, tord2Channel).Scan(&maxNo); err != nil {
			return false, err
		}
		if err := a.Pool.QueryRow(ctx, `
			SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = $1), 0)`,
			tord2Channel).Scan(&acked); err != nil {
			return false, err
		}
		return acked >= maxNo, nil
	})
	m2WaitDigestEqual(t, timeout, "tord2_kv spoke to hub", a.Pool, h.Pool,
		"public.tord2_kv", "", "", "id")
}

func tord2KVal(t *testing.T, pool *pgxpool.Pool, id int) int64 {
	t.Helper()
	return m2QueryInt(t, pool,
		`SELECT coalesce((SELECT v FROM public.tord2_kv WHERE id = $1), -1)`, id)
}

func tord2ReadKV(t *testing.T, pool *pgxpool.Pool) map[int]int {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT id, v FROM public.tord2_kv ORDER BY id`)
	if err != nil {
		t.Fatalf("read tord2_kv: %v", err)
	}
	defer rows.Close()
	out := make(map[int]int)
	for rows.Next() {
		var id, v int
		if err := rows.Scan(&id, &v); err != nil {
			t.Fatalf("scan tord2_kv: %v", err)
		}
		out[id] = v
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("tord2_kv rows: %v", err)
	}
	return out
}

func tord2AssertKVTablesEqual(t *testing.T, spoke, hub *pgxpool.Pool) {
	t.Helper()
	sm := tord2ReadKV(t, spoke)
	hm := tord2ReadKV(t, hub)
	if !reflect.DeepEqual(sm, hm) {
		t.Fatalf("receiver state differs from origin: origin=%v hub=%v", sm, hm)
	}
}

func tord2E2EXid(t *testing.T, ctx context.Context, tx pgx.Tx) uint64 {
	t.Helper()
	var raw string
	if err := tx.QueryRow(ctx, `SELECT pg_current_xact_id()::text`).Scan(&raw); err != nil {
		t.Fatalf("read current xact id: %v", err)
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse xid %q: %v", raw, err)
	}
	return n
}

func tord2CommitNo(t *testing.T, ctx context.Context, spoke *pgxpool.Pool, xid uint64) int64 {
	t.Helper()
	return m2QueryInt(t, spoke,
		`SELECT commit_no FROM hs_txn WHERE channel = $1 AND txid::text = $2`,
		tord2Channel, strconv.FormatUint(xid, 10))
}

// tord2Anomaly holds the three transactions of the section 5 example after
// T_b has committed X=5, while T_a (lower xid, has written Y) and T_c (xid
// between T_a and T_b) are still open.
type tord2Anomaly struct {
	txA, txC         pgx.Tx
	xidA, xidB, xidC uint64
}

func tord2StageAnomaly(t *testing.T, ctx context.Context, spoke *pgxpool.Pool) *tord2Anomaly {
	t.Helper()
	dsn := testutil.DSN(t, spoke)
	open := func() *pgx.Conn {
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatalf("connect spoke: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		return conn
	}
	connA, connC, connB := open(), open(), open()

	txA, err := connA.Begin(ctx)
	if err != nil {
		t.Fatalf("begin T_a: %v", err)
	}
	t.Cleanup(func() { _ = txA.Rollback(context.Background()) })
	// T_a takes its xid first by writing row Y.
	if _, err := txA.Exec(ctx, `INSERT INTO public.tord2_kv (id, v) VALUES (2, 20)`); err != nil {
		t.Fatalf("T_a insert Y: %v", err)
	}
	xidA := tord2E2EXid(t, ctx, txA)

	txC, err := connC.Begin(ctx)
	if err != nil {
		t.Fatalf("begin T_c: %v", err)
	}
	t.Cleanup(func() { _ = txC.Rollback(context.Background()) })
	if _, err := txC.Exec(ctx, `INSERT INTO public.tord2_kv (id, v) VALUES (3, 30)`); err != nil {
		t.Fatalf("T_c insert: %v", err)
	}
	xidC := tord2E2EXid(t, ctx, txC)

	txB, err := connB.Begin(ctx)
	if err != nil {
		t.Fatalf("begin T_b: %v", err)
	}
	t.Cleanup(func() { _ = txB.Rollback(context.Background()) })
	if _, err := txB.Exec(ctx, `UPDATE public.tord2_kv SET v = 5 WHERE id = 1`); err != nil {
		t.Fatalf("T_b update X: %v", err)
	}
	xidB := tord2E2EXid(t, ctx, txB)
	if xidA >= xidC || xidC >= xidB {
		t.Fatalf("xids T_a=%d T_c=%d T_b=%d, want T_a < T_c < T_b", xidA, xidC, xidB)
	}
	if err := txB.Commit(ctx); err != nil {
		t.Fatalf("commit T_b: %v", err)
	}
	return &tord2Anomaly{txA: txA, txC: txC, xidA: xidA, xidB: xidB, xidC: xidC}
}

func (s *tord2Anomaly) commitT_a(t *testing.T, ctx context.Context) {
	t.Helper()
	if _, err := s.txA.Exec(ctx, `UPDATE public.tord2_kv SET v = 7 WHERE id = 1`); err != nil {
		t.Fatalf("T_a update X: %v", err)
	}
	if err := s.txA.Commit(ctx); err != nil {
		t.Fatalf("commit T_a: %v", err)
	}
}

func (s *tord2Anomaly) commitT_c(t *testing.T, ctx context.Context) {
	t.Helper()
	if err := s.txC.Commit(ctx); err != nil {
		t.Fatalf("commit T_c: %v", err)
	}
}

func (s *tord2Anomaly) assertCommitOrder(t *testing.T, ctx context.Context, spoke *pgxpool.Pool) {
	t.Helper()
	cb := tord2CommitNo(t, ctx, spoke, s.xidB)
	ca := tord2CommitNo(t, ctx, spoke, s.xidA)
	cc := tord2CommitNo(t, ctx, spoke, s.xidC)
	if cb <= 0 || cb >= ca || ca >= cc {
		t.Fatalf("commit numbers T_b=%d T_a=%d T_c=%d, want 0 < T_b < T_a < T_c", cb, ca, cc)
	}
}

// TestTORD2_LowerXidCommitEndsWithOriginValue_E2E runs the section 5 example
// from a spoke to the hub through the real agent and hub applier: T_b (higher
// xid) commits X=5, then lower-xid T_a commits X=7 while T_c is open. After
// full sync the hub receiver must hold the origin's final X=7, not 5.
func TestTORD2_LowerXidCommitEndsWithOriginValue_E2E(t *testing.T) {
	ctx := context.Background()
	h, a := tord2StartStack(t)
	m2Exec(t, a.Pool, `INSERT INTO public.tord2_kv (id, v) VALUES (1, 0)`)
	tord2WaitSynced(t, 30*time.Second, h, a)

	anom := tord2StageAnomaly(t, ctx, a.Pool)
	anom.commitT_a(t, ctx)
	anom.commitT_c(t, ctx)
	tord2WaitSynced(t, 30*time.Second, h, a)

	if got := tord2KVal(t, a.Pool, 1); got != 7 {
		t.Fatalf("origin X = %d, want final value 7", got)
	}
	if got := tord2KVal(t, h.Pool, 1); got != 7 {
		t.Fatalf("hub receiver X = %d, want origin's final value 7 (not 5)", got)
	}
	anom.assertCommitOrder(t, ctx, a.Pool)
	tord2AssertKVTablesEqual(t, a.Pool, h.Pool)
}

// TestTORD2_CutBetweenCommits_EndsWithOriginValue_E2E forces a cut and hub
// apply between T_b committing X=5 and lower-xid T_a committing X=7 while T_c
// is open, then a second cut for T_a and a later one for T_c. The hub must
// still end with the origin's final X=7.
func TestTORD2_CutBetweenCommits_EndsWithOriginValue_E2E(t *testing.T) {
	ctx := context.Background()
	h, a := tord2StartStack(t)
	m2Exec(t, a.Pool, `INSERT INTO public.tord2_kv (id, v) VALUES (1, 0)`)
	tord2WaitSynced(t, 30*time.Second, h, a)

	anom := tord2StageAnomaly(t, ctx, a.Pool)
	// T_b committed X=5; T_a and T_c are still open. Wait for the agent to
	// cut and push a batch containing T_b alone and the hub to apply it.
	m2WaitFor(t, 30*time.Second, "hub X reaches T_b value 5", func() (bool, error) {
		return tord2KVal(t, h.Pool, 1) == 5, nil
	})
	if got := tord2KVal(t, a.Pool, 1); got != 5 {
		t.Fatalf("origin X while T_a open = %d, want 5", got)
	}
	if got := m2QueryInt(t, h.Pool, `SELECT count(*) FROM public.tord2_kv`); got != 1 {
		t.Fatalf("hub rows after first cut = %d, want 1 (Y and T_c uncommitted)", got)
	}

	// T_a commits X=7 while T_c remains open: second cut applies 7.
	anom.commitT_a(t, ctx)
	m2WaitFor(t, 30*time.Second, "hub X reaches T_a value 7", func() (bool, error) {
		return tord2KVal(t, h.Pool, 1) == 7, nil
	})

	// T_c commits last: its batch arrives too and the tables fully converge.
	anom.commitT_c(t, ctx)
	tord2WaitSynced(t, 30*time.Second, h, a)

	if got := tord2KVal(t, h.Pool, 1); got != 7 {
		t.Fatalf("hub receiver X = %d, want final value 7", got)
	}
	if got := tord2KVal(t, h.Pool, 2); got != 20 {
		t.Fatalf("hub receiver Y = %d, want 20", got)
	}
	if got := tord2KVal(t, h.Pool, 3); got != 30 {
		t.Fatalf("hub receiver T_c row = %d, want 30", got)
	}
	anom.assertCommitOrder(t, ctx, a.Pool)
	tord2AssertKVTablesEqual(t, a.Pool, h.Pool)
}

func tord2Retryable(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "40P01" || pgErr.Code == "40001")
}

func tord2RunSession(ctx context.Context, conn *pgx.Conn, seed uint64, session int) error {
	rng := rand.New(rand.NewPCG(seed*10+uint64(session)+1, seed*131+uint64(session)*17+7))
	const maxAttempts = 25
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		tx, err := conn.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin: %w", err)
		}
		perm := rng.Perm(4)
		retry := false
		for _, p := range perm {
			id := p + 1
			if rng.IntN(2) == 0 {
				time.Sleep(time.Millisecond)
			}
			val := rng.IntN(1_000_000)
			if _, err := tx.Exec(ctx,
				`UPDATE public.tord2_kv SET v = $1 WHERE id = $2`, val, id); err != nil {
				if tord2Retryable(err) {
					retry = true
					lastErr = err
					break
				}
				_ = tx.Rollback(ctx)
				return fmt.Errorf("update id %d: %w", id, err)
			}
		}
		if retry {
			_ = tx.Rollback(ctx)
			continue
		}
		if err := tx.Commit(ctx); err != nil {
			if tord2Retryable(err) {
				lastErr = err
				continue
			}
			return fmt.Errorf("commit: %w", err)
		}
		return nil
	}
	return fmt.Errorf("session %d exceeded %d attempts: %w", session, maxAttempts, lastErr)
}

// TestTORD2_RandomInterleavings_ReceiverMatchesOrigin_E2E runs 20 seeded
// interleavings of 3 sessions writing the same 4-row set on the spoke. After
// every seed the hub receiver must hold exactly the origin's final state.
func TestTORD2_RandomInterleavings_ReceiverMatchesOrigin_E2E(t *testing.T) {
	ctx := context.Background()
	h, a := tord2StartStack(t)
	m2Exec(t, a.Pool, `INSERT INTO public.tord2_kv (id, v) VALUES (1, 0), (2, 0), (3, 0), (4, 0)`)
	tord2WaitSynced(t, 30*time.Second, h, a)

	dsn := testutil.DSN(t, a.Pool)
	conns := make([]*pgx.Conn, 3)
	for i := range conns {
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatalf("connect session %d: %v", i, err)
		}
		if _, err := conn.Exec(ctx, `SET deadlock_timeout = '50ms'`); err != nil {
			_ = conn.Close(ctx)
			t.Fatalf("set deadlock_timeout on session %d: %v", i, err)
		}
		c := conn
		t.Cleanup(func() { _ = c.Close(context.Background()) })
		conns[i] = conn
	}

	seeds := []uint64{
		1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
		11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
	}
	for _, seed := range seeds {
		seed := seed
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			var wg sync.WaitGroup
			errs := make(chan error, len(conns))
			for i, conn := range conns {
				wg.Add(1)
				go func(i int, conn *pgx.Conn) {
					defer wg.Done()
					errs <- tord2RunSession(ctx, conn, seed, i)
				}(i, conn)
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				if err != nil {
					t.Fatalf("seed %d session error: %v", seed, err)
				}
			}

			tord2WaitSynced(t, 30*time.Second, h, a)
			if got := m2QueryInt(t, a.Pool, `SELECT count(*) FROM public.tord2_kv`); got != 4 {
				t.Fatalf("origin rows = %d, want 4", got)
			}
			if got := m2QueryInt(t, h.Pool, `SELECT count(*) FROM public.tord2_kv`); got != 4 {
				t.Fatalf("hub rows = %d, want 4", got)
			}
			tord2AssertKVTablesEqual(t, a.Pool, h.Pool)
		})
	}
}
