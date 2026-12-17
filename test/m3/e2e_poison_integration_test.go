//go:build integration

package m3_test

import (
	"context"
	"testing"
	"time"

	"hubsync/internal/admin"
)

// T-APPLY-5 (retry) e2e: hub->spoke poison transaction blocks the channel
// after max_attempts; admin batch retry after fixing the spoke unblocks it and
// the data arrives in commit order. Other channels keep flowing (T-CHAN-1).
func TestM3E2E_AdminRetryUnblocks(t *testing.T) {
	ctx := context.Background()
	h, a, fake, counter := m3StartPoisonEnv(t)
	m3Exec(t, a.Pool, `ALTER TABLE public.product ADD CONSTRAINT poison_check CHECK (id <> 666)`)

	m3Exec(t, h.Pool,
		`INSERT INTO public.product (id, name) VALUES (666, 'poison'), (670, 'same_txn')`)
	batchID, _ := m3WaitBlocked(t, h, a.NodeID, "catalog")
	id, status, attempts := m3PoisonBatch(t, h, a.NodeID, "catalog")
	if id != batchID || status != "failed" || attempts != 4 {
		t.Fatalf("poison batch = %s/%q/%d, want %s/failed/4", id, status, attempts, batchID)
	}
	if n := m3Count(t, a.Pool, `SELECT count(*) FROM public.product WHERE id = 666`); n != 0 {
		t.Fatalf("poison row present on spoke before retry: %d", n)
	}
	m3AssertStoppedPulling(t, counter, "catalog")

	// T-CHAN-1: trading keeps flowing while catalog is blocked.
	m3Exec(t, h.Pool, `INSERT INTO public.sale (id, name) VALUES (1, 's1'), (2, 's2')`)
	m3WaitFor(t, 10*time.Second, "trading flows while catalog blocked", func() bool {
		return m3Count(t, a.Pool, `SELECT count(*) FROM public.sale`) == 2
	})

	// Later catalog transactions wait behind the failed batch in commit order.
	m3Exec(t, h.Pool, `INSERT INTO public.product (id, name) VALUES (700, 'a')`)
	m3Exec(t, h.Pool, `UPDATE public.product SET name = 'b' WHERE id = 700`)
	m3Exec(t, h.Pool, `UPDATE public.product SET name = 'c' WHERE id = 700`)

	// Operator fixes the spoke and retries the failed batch.
	m3Exec(t, a.Pool, `ALTER TABLE public.product DROP CONSTRAINT poison_check`)
	if err := admin.RetryBatch(ctx, h.Pool, batchID, "tester"); err != nil {
		t.Fatalf("RetryBatch: %v", err)
	}
	_, status, attempts = m3PoisonBatch(t, h, a.NodeID, "catalog")
	if status != "ready" || attempts != 0 {
		t.Fatalf("batch after retry = %q/%d, want ready/0", status, attempts)
	}

	// The agent re-checks the blocked channel after 5 minutes.
	fake.Advance(5*time.Minute + time.Second)
	m3WaitFor(t, 15*time.Second, "catalog flows after retry", func() bool {
		return m3Count(t, a.Pool, `SELECT count(*) FROM public.product`) == 3
	})
	var name string
	if err := a.Pool.QueryRow(ctx, `SELECT name FROM public.product WHERE id = 700`).Scan(&name); err != nil {
		t.Fatalf("read spoke product 700: %v", err)
	}
	if name != "c" {
		t.Fatalf("spoke product 700 name = %q, want c (commit order)", name)
	}
	if n := m3Count(t, a.Pool, `SELECT count(*) FROM public.product WHERE id IN (666, 670)`); n != 2 {
		t.Fatalf("poison transaction rows applied = %d, want 2 (whole transaction)", n)
	}
	// The ack follows the spoke's commit: wait for it instead of reading once.
	var unacked int64
	m3WaitFor(t, 15*time.Second, "every catalog batch acked", func() bool {
		unacked = m3Count(t, h.Pool,
			`SELECT count(*) FROM hs_batch WHERE peer = $1 AND channel = 'catalog' AND status <> 'acked'`, a.NodeID)
		return unacked == 0
	})
	if unacked != 0 {
		t.Fatalf("unacked catalog batches = %d, want 0", unacked)
	}
	// The spoke commits a batch before it sends the ack, so a row can be
	// visible a moment before the hub cursor moves: wait for the ack.
	maxCommit := m3MaxCommit(t, h, "catalog")
	var acked int64
	m3WaitFor(t, 15*time.Second, "hub catalog cursor acks the last batch", func() bool {
		acked = m3Count(t, h.Pool,
			`SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = 'catalog'), 0)`, a.NodeID)
		return acked >= maxCommit
	})
	if acked < maxCommit {
		t.Fatalf("hub catalog cursor acked_no = %d, want >= %d", acked, maxCommit)
	}
}

// T-APPLY-5 (skip) e2e: admin batch skip marks the poison batch acked and
// advances the cursor; the next batches flow and the skipped data is absent.
func TestM3E2E_AdminSkipUnblocks(t *testing.T) {
	ctx := context.Background()
	h, a, fake, counter := m3StartPoisonEnv(t)
	m3Exec(t, a.Pool, `ALTER TABLE public.product ADD CONSTRAINT poison_check CHECK (id <> 666)`)

	m3Exec(t, h.Pool, `INSERT INTO public.product (id, name) VALUES (666, 'poison')`)
	batchID, poisonToNo := m3WaitBlocked(t, h, a.NodeID, "catalog")
	m3AssertStoppedPulling(t, counter, "catalog")
	m3Exec(t, h.Pool, `INSERT INTO public.product (id, name) VALUES (800, 'kept')`)

	if err := admin.SkipBatch(ctx, h.Pool, batchID, "tester"); err != nil {
		t.Fatalf("SkipBatch: %v", err)
	}
	if n := m3Count(t, h.Pool,
		`SELECT count(*) FROM hs_batch WHERE batch_id = $1 AND status = 'acked'`, batchID); n != 1 {
		t.Fatalf("skipped batch not acked")
	}
	if n := m3Count(t, h.Pool,
		`SELECT count(*) FROM hs_cursor WHERE peer = $1 AND channel = 'catalog' AND acked_no >= $2`,
		a.NodeID, poisonToNo); n != 1 {
		t.Fatalf("cursor did not advance past skipped batch to_no %d", poisonToNo)
	}

	fake.Advance(5*time.Minute + time.Second)
	m3WaitFor(t, 15*time.Second, "next catalog batch after skip", func() bool {
		return m3Count(t, a.Pool,
			`SELECT count(*) FROM public.product WHERE id = 800 AND name = 'kept'`) == 1
	})
	if n := m3Count(t, a.Pool, `SELECT count(*) FROM public.product WHERE id = 666`); n != 0 {
		t.Fatalf("skipped poison row present on spoke: %d", n)
	}
	if n := m3Count(t, a.Pool, `SELECT count(*) FROM public.product`); n != 1 {
		t.Fatalf("spoke product rows = %d, want 1 (skipped data absent)", n)
	}
	// The spoke commits a batch before it sends the ack, so a row can be
	// visible a moment before the hub cursor moves: wait for the ack.
	maxCommit := m3MaxCommit(t, h, "catalog")
	var acked int64
	m3WaitFor(t, 15*time.Second, "hub catalog cursor acks the last batch", func() bool {
		acked = m3Count(t, h.Pool,
			`SELECT coalesce((SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = 'catalog'), 0)`, a.NodeID)
		return acked >= maxCommit
	})
	if acked < maxCommit {
		t.Fatalf("hub catalog cursor acked_no = %d, want >= %d", acked, maxCommit)
	}
}
