//go:build integration

package apply_test

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"

	"hubsync/internal/apply"
)

var (
	dlBisectWarmBatchID = uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e81")
	dlBisectTestBatchID = uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e82")
)

// TestApply_DeadLetterBisectFallbackDoesNotDropFailingTxn reproduces a
// savepoint-nesting bug in dead-letter bisection: when tryRange placed
// SAVEPOINT hs_fast before clearStageSQL/loadStageSQL, a fast-path unique
// conflict (23505) triggered fallbackSequential -> ROLLBACK TO SAVEPOINT
// hs_fast, reverting hs_stage to the previous range's rows (Tx 1). Replaying
// Tx 1 idempotently succeeded, so Tx 2 was silently dropped (0 dead letters)
// and falsely marked applied + relayed to hs_outbox.
func TestApply_DeadLetterBisectFallbackDoesNotDropFailingTxn(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.t1 (
		id int PRIMARY KEY,
		v text NOT NULL CHECK (v <> 'bad')
	)`)
	mustExec(t, pool, `CREATE TABLE app.t2 (
		id int PRIMARY KEY,
		u int NOT NULL
	)`)
	registerTable(t, pool, "app.t1", "trading", "id")
	registerTable(t, pool, "app.t2", "trading", "id")
	addRelayRoute(t, pool, "app.t1")
	addStoreToHubRoute(t, pool, "app.t1")
	addRelayRoute(t, pool, "app.t2")
	addStoreToHubRoute(t, pool, "app.t2")
	setOnRowErrorMode(t, pool, "dead_letter")

	a := newApplier(t, pool, func(o *apply.Options) {
		o.Relay = true
	})

	// Warm tableMeta cache while app.t2 has no secondary unique index
	// (secondaryConstraint = false).
	warmBody := encodeBatch(t, header(dlBisectWarmBatchID, 0, 1, 1, 2),
		batchRow{c: 1, seq: 1, table: "app.t1", op: "I", pk: `{"id":0}`, row: `{"id":0,"v":"warm"}`},
		batchRow{c: 1, seq: 2, table: "app.t2", op: "I", pk: `{"id":0}`, row: `{"id":0,"u":0}`},
	)
	if res, err := applyBatch(t, a, warmBody); err != nil || res != apply.Applied {
		t.Fatalf("warm apply = (%q, %v), want (%q, nil)", res, err, apply.Applied)
	}
	if a.LastPath() != "fast" {
		t.Fatalf("warm LastPath = %q, want fast", a.LastPath())
	}

	// Add a secondary unique index after the cache is warmed so the applier
	// still tries the fast path on app.t2 until fallbackSequential runs.
	mustExec(t, pool, `CREATE UNIQUE INDEX t2_u_idx ON app.t2 (u)`)

	// Whole-batch stagedTables orders by first appearance: app.t1 (c=1,seq=1)
	// before app.t2 (c=1,seq=2). Thus the whole-batch fast path fails first on
	// app.t1's CHECK violation (23514) without invalidating app.t2's cache.
	// During bisection:
	//   - tryRange(0,0) applies Tx 1 and leaves hs_stage holding Tx 1.
	//   - tryRange(1,1) orders app.t2 (c=2,seq=1) before app.t1 (c=2,seq=2),
	//     hitting 23505 on app.t2 and triggering fallbackSequential.
	body := encodeBatch(t, header(dlBisectTestBatchID, 1, 3, 2, 4),
		batchRow{c: 2, seq: 1, table: "app.t1", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"ok1"}`},
		batchRow{c: 2, seq: 2, table: "app.t2", op: "I", pk: `{"id":1}`, row: `{"id":1,"u":10}`},
		batchRow{c: 3, seq: 1, table: "app.t2", op: "I", pk: `{"id":2}`, row: `{"id":2,"u":10}`},
		batchRow{c: 3, seq: 2, table: "app.t1", op: "I", pk: `{"id":2}`, row: `{"id":2,"v":"bad"}`},
	)
	res, err := applyBatch(t, a, body)
	if err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v), want (%q, nil)", res, err, apply.Applied)
	}
	if got := a.LastDeadLettered(); got != 1 {
		t.Fatalf("LastDeadLettered = %d, want 1", got)
	}

	// Only warmup (id=0) and Tx 1 (id=1) may exist; Tx 2 (id=2) must not be applied.
	if got := mustCount(t, pool, `SELECT count(*) FROM app.t1`); got != 2 {
		t.Fatalf("app.t1 rows = %d, want 2", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.t1 WHERE id = 1 AND v = 'ok1'`); got != 1 {
		t.Fatalf("app.t1 id=1 row = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.t1 WHERE id = 2`); got != 0 {
		t.Fatalf("app.t1 id=2 row = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.t2`); got != 2 {
		t.Fatalf("app.t2 rows = %d, want 2", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.t2 WHERE id = 1 AND u = 10`); got != 1 {
		t.Fatalf("app.t2 id=1 row = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.t2 WHERE id = 2`); got != 0 {
		t.Fatalf("app.t2 id=2 row = %d, want 0", got)
	}

	// Tx 2 (commit_no=3) must be recorded whole in hs_dead_letter.
	dls := readDeadLetters(t, pool)
	if len(dls) != 1 {
		t.Fatalf("hs_dead_letter rows = %d, want 1", len(dls))
	}
	d := dls[0]
	if d.BatchID != dlBisectTestBatchID || d.CommitNo != 3 {
		t.Fatalf("dead letter = (batch=%s, commit_no=%d), want (%s, 3)", d.BatchID, d.CommitNo, dlBisectTestBatchID)
	}
	if len(d.Wire) != 2 {
		t.Fatalf("dead letter wire rows = %d, want 2", len(d.Wire))
	}
	if !strings.Contains(d.Error, "23505") {
		t.Fatalf("dead letter error = %q, want unique violation 23505", d.Error)
	}

	// Relay outbox must contain Tx 1 (id=1) and must NOT contain Tx 2 (id=2).
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.t1' AND pk = '{"id":1}'::jsonb`); got != 1 {
		t.Fatalf("relayed app.t1 id=1 = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.t2' AND pk = '{"id":1}'::jsonb`); got != 1 {
		t.Fatalf("relayed app.t2 id=1 = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE pk = '{"id":2}'::jsonb`); got != 0 {
		t.Fatalf("relayed dead-lettered id=2 rows = %d, want 0", got)
	}
}

// TestApply_DeadLetterBisectFallbackSucceedsOnUniqueSwap verifies that when a
// valid transaction inside dead-letter bisection hits a fast-path unique
// conflict (23505) and falls back to sequential replay, hs_stage still holds
// that range's rows so the sequential replay actually applies the swap instead
// of reverting hs_stage to an earlier range.
func TestApply_DeadLetterBisectFallbackSucceedsOnUniqueSwap(t *testing.T) {
	cases := []struct {
		name           string
		swapBeforeFail bool
	}{
		{name: "swap_after_poison", swapBeforeFail: false},
		{name: "swap_before_poison", swapBeforeFail: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.t1 (
				id int PRIMARY KEY,
				v text NOT NULL CHECK (v <> 'bad')
			)`)
			mustExec(t, pool, `CREATE TABLE app.t2 (
				id int PRIMARY KEY,
				u int NOT NULL
			)`)
			registerTable(t, pool, "app.t1", "trading", "id")
			registerTable(t, pool, "app.t2", "trading", "id")
			addRelayRoute(t, pool, "app.t1")
			addStoreToHubRoute(t, pool, "app.t1")
			addRelayRoute(t, pool, "app.t2")
			addStoreToHubRoute(t, pool, "app.t2")
			setOnRowErrorMode(t, pool, "dead_letter")

			a := newApplier(t, pool, func(o *apply.Options) {
				o.Relay = true
			})

			// Warm cache and seed two rows in app.t2 whose u values will be swapped.
			warmBody := encodeBatch(t, header(dlBisectWarmBatchID, 0, 1, 1, 3),
				batchRow{c: 1, seq: 1, table: "app.t1", op: "I", pk: `{"id":0}`, row: `{"id":0,"v":"warm"}`},
				batchRow{c: 1, seq: 2, table: "app.t2", op: "I", pk: `{"id":10}`, row: `{"id":10,"u":100}`},
				batchRow{c: 1, seq: 3, table: "app.t2", op: "I", pk: `{"id":11}`, row: `{"id":11,"u":200}`},
			)
			if res, err := applyBatch(t, a, warmBody); err != nil || res != apply.Applied {
				t.Fatalf("warm apply = (%q, %v), want (%q, nil)", res, err, apply.Applied)
			}
			if a.LastPath() != "fast" {
				t.Fatalf("warm LastPath = %q, want fast", a.LastPath())
			}

			mustExec(t, pool, `CREATE UNIQUE INDEX t2_u_idx ON app.t2 (u)`)

			// A three-step swap of u between id=10 and id=11 collides with
			// itself when collapsed on the fast path (23505), but succeeds on
			// sequential replay.
			var (
				rows             []batchRow
				wantPoisonCommit int64
			)
			if tc.swapBeforeFail {
				wantPoisonCommit = 4
				rows = []batchRow{
					{c: 2, seq: 1, table: "app.t1", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"ok1"}`},
					{c: 3, seq: 1, table: "app.t2", op: "U", pk: `{"id":10}`, row: `{"id":10,"u":999}`},
					{c: 3, seq: 2, table: "app.t2", op: "U", pk: `{"id":11}`, row: `{"id":11,"u":100}`},
					{c: 3, seq: 3, table: "app.t2", op: "U", pk: `{"id":10}`, row: `{"id":10,"u":200}`},
					{c: 4, seq: 1, table: "app.t1", op: "I", pk: `{"id":2}`, row: `{"id":2,"v":"bad"}`},
				}
			} else {
				wantPoisonCommit = 3
				rows = []batchRow{
					{c: 2, seq: 1, table: "app.t1", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"ok1"}`},
					{c: 3, seq: 1, table: "app.t1", op: "I", pk: `{"id":2}`, row: `{"id":2,"v":"bad"}`},
					{c: 4, seq: 1, table: "app.t2", op: "U", pk: `{"id":10}`, row: `{"id":10,"u":999}`},
					{c: 4, seq: 2, table: "app.t2", op: "U", pk: `{"id":11}`, row: `{"id":11,"u":100}`},
					{c: 4, seq: 3, table: "app.t2", op: "U", pk: `{"id":10}`, row: `{"id":10,"u":200}`},
				}
			}

			body := encodeBatch(t, header(dlBisectTestBatchID, 1, 4, 3, len(rows)), rows...)
			res, err := applyBatch(t, a, body)
			if err != nil || res != apply.Applied {
				t.Fatalf("apply = (%q, %v), want (%q, nil)", res, err, apply.Applied)
			}
			if got := a.LastDeadLettered(); got != 1 {
				t.Fatalf("LastDeadLettered = %d, want 1", got)
			}

			// Valid app.t1 row applied, poison app.t1 row absent.
			if got := mustCount(t, pool, `SELECT count(*) FROM app.t1 WHERE id = 1 AND v = 'ok1'`); got != 1 {
				t.Fatalf("app.t1 id=1 row = %d, want 1", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.t1 WHERE id = 2`); got != 0 {
				t.Fatalf("app.t1 id=2 row = %d, want 0", got)
			}

			// The unique-value swap MUST have taken effect on app.t2.
			var u10, u11 int
			if err := pool.QueryRow(context.Background(), `SELECT u FROM app.t2 WHERE id = 10`).Scan(&u10); err != nil {
				t.Fatalf("select t2 id=10: %v", err)
			}
			if err := pool.QueryRow(context.Background(), `SELECT u FROM app.t2 WHERE id = 11`).Scan(&u11); err != nil {
				t.Fatalf("select t2 id=11: %v", err)
			}
			if u10 != 200 || u11 != 100 {
				t.Fatalf("app.t2 after swap = (id10:%d, id11:%d), want (200, 100)", u10, u11)
			}

			// Exactly one dead letter for the CHECK-failing transaction.
			dls := readDeadLetters(t, pool)
			if len(dls) != 1 || dls[0].CommitNo != wantPoisonCommit {
				t.Fatalf("dead letters = %+v, want 1 item for commit_no=%d", dls, wantPoisonCommit)
			}
			if !strings.Contains(dls[0].Error, "23514") {
				t.Fatalf("dead letter error = %q, want 23514", dls[0].Error)
			}

			// Poison row must not be relayed; swapped rows and valid t1 row must be relayed.
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.t1' AND pk = '{"id":2}'::jsonb`); got != 0 {
				t.Fatalf("relayed poison row = %d, want 0", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.t2' AND pk = '{"id":10}'::jsonb AND (row_data->>'u')::int = 200`); got != 1 {
				t.Fatalf("relayed swapped id=10 (u=200) = %d, want 1", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.t2' AND pk = '{"id":11}'::jsonb AND (row_data->>'u')::int = 100`); got != 1 {
				t.Fatalf("relayed swapped id=11 (u=100) = %d, want 1", got)
			}
		})
	}
}

// TestApply_DeadLetterBisectSequentialPath exercises the same dead-letter
// bisection and relay invariants with ForceSequential: every tryRange takes the
// sequential path inside hs_bisect/hs_fast savepoints, and a poison transaction
// must still dead-letter without savepoint errors or partial application.
func TestApply_DeadLetterBisectSequentialPath(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.t1 (
		id int PRIMARY KEY,
		v text NOT NULL CHECK (v <> 'bad')
	)`)
	mustExec(t, pool, `CREATE TABLE app.t2 (
		id int PRIMARY KEY,
		u int NOT NULL
	)`)
	mustExec(t, pool, `CREATE UNIQUE INDEX t2_u_idx ON app.t2 (u)`)
	registerTable(t, pool, "app.t1", "trading", "id")
	registerTable(t, pool, "app.t2", "trading", "id")
	addRelayRoute(t, pool, "app.t1")
	addStoreToHubRoute(t, pool, "app.t1")
	addRelayRoute(t, pool, "app.t2")
	addStoreToHubRoute(t, pool, "app.t2")
	setOnRowErrorMode(t, pool, "dead_letter")

	a := newApplier(t, pool, func(o *apply.Options) {
		o.Relay = true
		o.ForceSequential = true
	})

	warmBody := encodeBatch(t, header(dlBisectWarmBatchID, 0, 1, 1, 3),
		batchRow{c: 1, seq: 1, table: "app.t1", op: "I", pk: `{"id":0}`, row: `{"id":0,"v":"warm"}`},
		batchRow{c: 1, seq: 2, table: "app.t2", op: "I", pk: `{"id":10}`, row: `{"id":10,"u":100}`},
		batchRow{c: 1, seq: 3, table: "app.t2", op: "I", pk: `{"id":11}`, row: `{"id":11,"u":200}`},
	)
	if res, err := applyBatch(t, a, warmBody); err != nil || res != apply.Applied {
		t.Fatalf("warm apply = (%q, %v), want (%q, nil)", res, err, apply.Applied)
	}
	if a.LastPath() != "sequential" {
		t.Fatalf("warm LastPath = %q, want sequential", a.LastPath())
	}

	body := encodeBatch(t, header(dlBisectTestBatchID, 1, 4, 3, 5),
		batchRow{c: 2, seq: 1, table: "app.t1", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"ok1"}`},
		batchRow{c: 3, seq: 1, table: "app.t2", op: "U", pk: `{"id":10}`, row: `{"id":10,"u":999}`},
		batchRow{c: 3, seq: 2, table: "app.t2", op: "U", pk: `{"id":11}`, row: `{"id":11,"u":100}`},
		batchRow{c: 3, seq: 3, table: "app.t2", op: "U", pk: `{"id":10}`, row: `{"id":10,"u":200}`},
		batchRow{c: 4, seq: 1, table: "app.t1", op: "I", pk: `{"id":2}`, row: `{"id":2,"v":"bad"}`},
	)
	res, err := applyBatch(t, a, body)
	if err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v), want (%q, nil)", res, err, apply.Applied)
	}
	if got := a.LastDeadLettered(); got != 1 {
		t.Fatalf("LastDeadLettered = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.t1 WHERE id = 1 AND v = 'ok1'`); got != 1 {
		t.Fatalf("app.t1 id=1 row = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.t1 WHERE id = 2`); got != 0 {
		t.Fatalf("app.t1 id=2 row = %d, want 0", got)
	}
	var u10, u11 int
	if err := pool.QueryRow(context.Background(), `SELECT u FROM app.t2 WHERE id = 10`).Scan(&u10); err != nil {
		t.Fatalf("select t2 id=10: %v", err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT u FROM app.t2 WHERE id = 11`).Scan(&u11); err != nil {
		t.Fatalf("select t2 id=11: %v", err)
	}
	if u10 != 200 || u11 != 100 {
		t.Fatalf("app.t2 after swap = (id10:%d, id11:%d), want (200, 100)", u10, u11)
	}
	dls := readDeadLetters(t, pool)
	if len(dls) != 1 || dls[0].CommitNo != 4 || len(dls[0].Wire) != 1 {
		t.Fatalf("dead letters = %+v, want 1 item for commit_no=4 with 1 row", dls)
	}
	if !strings.Contains(dls[0].Error, "23514") {
		t.Fatalf("dead letter error = %q, want 23514", dls[0].Error)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.t1' AND pk = '{"id":1}'::jsonb`); got != 1 {
		t.Fatalf("relayed app.t1 id=1 = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE pk = '{"id":2}'::jsonb`); got != 0 {
		t.Fatalf("relayed poison row = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.t2' AND pk = '{"id":10}'::jsonb AND (row_data->>'u')::int = 200`); got != 1 {
		t.Fatalf("relayed swapped id=10 (u=200) = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.t2' AND pk = '{"id":11}'::jsonb AND (row_data->>'u')::int = 100`); got != 1 {
		t.Fatalf("relayed swapped id=11 (u=100) = %d, want 1", got)
	}
}

// TestApply_DeadLetterBisectFallbackThenDeferredConstraintFail ensures that
// when fallbackSequential succeeds in writing rows inside tryRange, a
// subsequent deferred constraint failure still rolls back ALL writes made by
// that transaction via the outer bisection savepoint (no partial apply).
func TestApply_DeadLetterBisectFallbackThenDeferredConstraintFail(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.t1 (
		id int PRIMARY KEY,
		v text NOT NULL CHECK (v <> 'bad')
	)`)
	mustExec(t, pool, `CREATE TABLE app.t2 (
		id int PRIMARY KEY,
		u int NOT NULL
	)`)
	mustExec(t, pool, `CREATE TABLE app.t_child (
		id int PRIMARY KEY,
		parent_id int NOT NULL REFERENCES app.t1(id) DEFERRABLE INITIALLY IMMEDIATE
	)`)
	registerTable(t, pool, "app.t1", "trading", "id")
	registerTable(t, pool, "app.t2", "trading", "id")
	registerTable(t, pool, "app.t_child", "trading", "id")
	setOnRowErrorMode(t, pool, "dead_letter")

	a := newApplier(t, pool)

	warmBody := encodeBatch(t, header(dlBisectWarmBatchID, 0, 1, 1, 4),
		batchRow{c: 1, seq: 1, table: "app.t1", op: "I", pk: `{"id":0}`, row: `{"id":0,"v":"warm"}`},
		batchRow{c: 1, seq: 2, table: "app.t2", op: "I", pk: `{"id":10}`, row: `{"id":10,"u":100}`},
		batchRow{c: 1, seq: 3, table: "app.t2", op: "I", pk: `{"id":11}`, row: `{"id":11,"u":200}`},
		batchRow{c: 1, seq: 4, table: "app.t_child", op: "I", pk: `{"id":0}`, row: `{"id":0,"parent_id":0}`},
	)
	if res, err := applyBatch(t, a, warmBody); err != nil || res != apply.Applied {
		t.Fatalf("warm apply = (%q, %v), want (%q, nil)", res, err, apply.Applied)
	}
	if a.LastPath() != "fast" {
		t.Fatalf("warm LastPath = %q, want fast", a.LastPath())
	}

	mustExec(t, pool, `CREATE UNIQUE INDEX t2_u_idx ON app.t2 (u)`)

	// Tx 1 (c=2): valid insert into app.t1 (first appearance: app.t1).
	// Tx 2 (c=3): CHECK fail on app.t1 so whole batch fails on app.t1 before
	// touching app.t2, keeping app.t2's stale cache intact.
	// Tx 3 (c=4): valid unique-value swap on app.t2 (triggers fallbackSequential
	// and succeeds sequentially) PLUS a child row referencing a missing parent
	// (fails checkDeferredConstraints with 23503). The outer bisection savepoint
	// must roll back the entire swap on app.t2 and the child insert.
	body := encodeBatch(t, header(dlBisectTestBatchID, 1, 4, 3, 6),
		batchRow{c: 2, seq: 1, table: "app.t1", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"ok1"}`},
		batchRow{c: 3, seq: 1, table: "app.t1", op: "I", pk: `{"id":2}`, row: `{"id":2,"v":"bad"}`},
		batchRow{c: 4, seq: 1, table: "app.t2", op: "U", pk: `{"id":10}`, row: `{"id":10,"u":999}`},
		batchRow{c: 4, seq: 2, table: "app.t2", op: "U", pk: `{"id":11}`, row: `{"id":11,"u":100}`},
		batchRow{c: 4, seq: 3, table: "app.t2", op: "U", pk: `{"id":10}`, row: `{"id":10,"u":200}`},
		batchRow{c: 4, seq: 4, table: "app.t_child", op: "I", pk: `{"id":4}`, row: `{"id":4,"parent_id":9999}`},
	)
	res, err := applyBatch(t, a, body)
	if err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v), want (%q, nil)", res, err, apply.Applied)
	}
	if got := a.LastDeadLettered(); got != 2 {
		t.Fatalf("LastDeadLettered = %d, want 2", got)
	}

	// Tx 3's swap on app.t2 must have been completely rolled back.
	var u10, u11 int
	if err := pool.QueryRow(context.Background(), `SELECT u FROM app.t2 WHERE id = 10`).Scan(&u10); err != nil {
		t.Fatalf("select t2 id=10: %v", err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT u FROM app.t2 WHERE id = 11`).Scan(&u11); err != nil {
		t.Fatalf("select t2 id=11: %v", err)
	}
	if u10 != 100 || u11 != 200 {
		t.Fatalf("app.t2 partially applied = (id10:%d, id11:%d), want rolled back (100, 200)", u10, u11)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.t_child WHERE id = 4`); got != 0 {
		t.Fatalf("app.t_child id=4 = %d, want 0", got)
	}

	dls := readDeadLetters(t, pool)
	if len(dls) != 2 || dls[0].CommitNo != 3 || dls[1].CommitNo != 4 {
		t.Fatalf("dead letters = %+v, want commits [3, 4]", dls)
	}
	if !strings.Contains(dls[0].Error, "23514") {
		t.Fatalf("dead letter[0] error = %q, want 23514", dls[0].Error)
	}
	if !strings.Contains(dls[1].Error, "23503") {
		t.Fatalf("dead letter[1] error = %q, want 23503", dls[1].Error)
	}
}
