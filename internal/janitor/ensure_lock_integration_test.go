//go:build integration

package janitor_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"hubsync/internal/clock"
	"hubsync/internal/janitor"
	"hubsync/internal/testutil"
)

// TestJanitorConc_EnsureDayNoDeadlockWithCapture reproduces the lock-order
// deadlock between partition creation and a capture transaction. Capture takes
// hs_outbox before hs_txn; creating a missing day's partition pair used to
// create hs_txn first and then hs_outbox, closing a cycle with a capture
// transaction that already holds hs_outbox and is about to write hs_txn.
func TestJanitorConc_EnsureDayNoDeadlockWithCapture(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	// Make both partitions for today missing so ensureDay must create the pair.
	today := time.Date(base.Year(), base.Month(), base.Day(), 0, 0, 0, 0, time.UTC)
	for _, tbl := range []string{"hs_txn", "hs_outbox"} {
		part := partName(tbl, today)
		mustExec(t, pool, fmt.Sprintf("ALTER TABLE %s DETACH PARTITION %s", tbl, part))
		mustExec(t, pool, "DROP TABLE "+part)
	}

	conn := concConnect(t, ctx, dsn)
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatalf("begin capture-like txn: %v", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	// Capture locks hs_outbox first (its insert into hs_outbox) and only later
	// locks hs_txn (hs_register).
	if _, err := tx.Exec(ctx, `LOCK TABLE hs_outbox IN ROW EXCLUSIVE MODE`); err != nil {
		t.Fatalf("lock hs_outbox: %v", err)
	}

	type pass struct {
		res janitor.Result
		err error
	}
	done := make(chan pass, 1)
	go func() {
		res, err := j.RunOnce(ctx)
		done <- pass{res: res, err: err}
	}()

	// Wait until the janitor is blocked creating the missing day's pair on
	// hs_outbox (after taking hs_txn when the SQL creates hs_txn first).
	deadline := time.Now().Add(3 * time.Second)
	for {
		var waiting int
		if err := pool.QueryRow(ctx, `
			SELECT count(*)::int FROM pg_locks
			WHERE NOT granted AND locktype = 'relation'
			  AND relation = 'hs_outbox'::regclass`).Scan(&waiting); err != nil {
			t.Fatalf("query pg_locks: %v", err)
		}
		if waiting > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("janitor did not wait on hs_outbox while creating partitions")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Complete the capture lock order: lock hs_txn while still holding
	// hs_outbox. With the reversed partition-creation order this deadlocks.
	if _, err := tx.Exec(ctx, `LOCK TABLE hs_txn IN ROW EXCLUSIVE MODE`); err != nil {
		t.Fatalf("capture-like transaction failed acquiring hs_txn after hs_outbox: %v (code=%s)", err, concPgCode(err))
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit capture-like txn: %v", err)
	}
	committed = true

	out := <-done
	if out.err != nil {
		t.Fatalf("RunOnce: %v", out.err)
	}
	if len(out.res.Failed) != 0 {
		t.Fatalf("RunOnce Failed = %v, want none", out.res.Failed)
	}
	for _, tbl := range []string{"hs_txn", "hs_outbox"} {
		if !relationExists(t, pool, partName(tbl, today)) {
			t.Errorf("missing partition %s", partName(tbl, today))
		}
	}
}
