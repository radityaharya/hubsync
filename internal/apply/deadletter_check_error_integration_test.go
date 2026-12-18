//go:build integration

package apply_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"

	"hubsync/internal/apply"
	"hubsync/internal/wire"
)

// TestApply_DeadLetterNonIntegrityConstraintCheckAbortsBisection injects a
// non-class-23 failure from the forced deferred-constraint check (42704, as if
// a constraint vanished after the catalog scan). The whole batch must roll
// back without dead-lettering any transaction; only SQLSTATE class 23 is a
// per-transaction integrity failure.
func TestApply_DeadLetterNonIntegrityConstraintCheckAbortsBisection(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.dl_check_fail (
		id int PRIMARY KEY,
		v text NOT NULL CHECK (v <> 'bad')
	)`)
	registerTable(t, pool, "app.dl_check_fail", "trading", "id")
	setOnRowErrorMode(t, pool, "dead_letter")

	restore := apply.SwapCheckConstraintsSQLForTest(
		`DO $$ BEGIN RAISE EXCEPTION 'injected constraint race' USING ERRCODE = '42704'; END $$;`)
	t.Cleanup(restore)

	a := newApplier(t, pool)
	body := encodeBatch(t, header(uuid.New(), 0, 2, 2, 2),
		batchRow{c: 1, seq: 1, table: "app.dl_check_fail", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"ok"}`},
		batchRow{c: 2, seq: 1, table: "app.dl_check_fail", op: "I", pk: `{"id":2}`, row: `{"id":2,"v":"bad"}`})
	res, err := applyBatch(t, a, body)
	if err == nil {
		t.Fatalf("apply = (%q, nil), want injection error", res)
	}
	if res != "" {
		t.Fatalf("result = %q, want empty", res)
	}
	if !errors.Is(err, wire.ErrApplyFailed) {
		t.Fatalf("apply error = %v, want apply_failed (block semantics)", err)
	}
	if status, code := wire.Status(err); status != 422 || code != "apply_failed" {
		t.Fatalf("wire.Status = (%d, %q), want (422, apply_failed)", status, code)
	}
	if !strings.Contains(err.Error(), "42704") {
		t.Fatalf("apply error = %q, want injected SQLSTATE 42704", err)
	}
	if got := a.LastDeadLettered(); got != 0 {
		t.Fatalf("LastDeadLettered = %d, want 0", got)
	}
	for _, q := range []string{
		`SELECT count(*) FROM app.dl_check_fail`,
		`SELECT count(*) FROM hs_applied_batch`,
		`SELECT count(*) FROM hs_dead_letter`,
	} {
		if got := mustCount(t, pool, q); got != 0 {
			t.Fatalf("%s = %d, want 0 (whole batch rolled back, no dead letters)", q, got)
		}
	}
}
