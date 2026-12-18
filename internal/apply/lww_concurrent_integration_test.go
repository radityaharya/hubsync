//go:build integration

package apply_test

import (
	"sync"
	"testing"

	"github.com/google/uuid"

	"hubsync/internal/apply"
)

// TestLWW_ConcurrentBatchesLogTheLoser applies two batches that update the
// same LWW row concurrently on one hub, as two stores pushing at once do. The
// row converges to the newer version, and hs_conflict_log must record that
// decision against the row the winning upsert actually compared with: the
// older batch's write must show as local_won (or its overwrite as
// incoming_won from the older local row), never two incoming_won rows that
// both claim the pre-update value as local.
func TestLWW_ConcurrentBatchesLogTheLoser(t *testing.T) {
	for i := 0; i < 20; i++ {
		pool := setupLWWDB(t)
		seedLWWRow(t, pool, "c1", "initial", "2026-01-01T00:00:00Z", "seed")
		a := newApplier(t, pool)

		bodyA := encodeBatch(t, header(uuid.Must(uuid.NewV7()), 0, 1, 1, 1),
			batchRow{c: 1, seq: 1, table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
				row: lwwRowJSON("c1", "from A", "2026-01-01T00:00:01Z", "storeA")})
		bodyB := encodeBatch(t, header(uuid.Must(uuid.NewV7()), 0, 1, 1, 1),
			batchRow{c: 1, seq: 1, table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
				row: lwwRowJSON("c1", "from B", "2026-01-01T00:00:02Z", "storeB")})

		var wg sync.WaitGroup
		errs := make([]error, 2)
		res := make([]apply.Result, 2)
		start := make(chan struct{})
		for j, body := range [][]byte{bodyA, bodyB} {
			wg.Add(1)
			go func(j int, body []byte) {
				defer wg.Done()
				<-start
				res[j], errs[j] = applyBatch(t, a, body)
			}(j, body)
		}
		close(start)
		wg.Wait()
		for j := range errs {
			if errs[j] != nil || res[j] != apply.Applied {
				t.Fatalf("iteration %d batch %d: apply = (%q, %v)", i, j, res[j], errs[j])
			}
		}

		row := getLWWRow(t, pool, "c1")
		if row.name != "from B" {
			t.Fatalf("iteration %d: winner = %q, want from B", i, row.name)
		}
		for _, c := range lwwConflicts(t, pool) {
			want := ruleDecision(c.incomingAt, c.incomingBy, c.localAt, c.localBy)
			if c.decision != want {
				t.Fatalf("iteration %d: decision %q, want %q (incoming %s/%s local %s/%s)",
					i, c.decision, want, c.incomingAt, c.incomingBy, c.localAt, c.localBy)
			}
		}
		loserLogged := false
		for _, c := range lwwConflicts(t, pool) {
			if (c.incomingBy == "storeA" && c.decision == "local_won") ||
				(c.localBy == "storeA" && c.decision == "incoming_won") {
				loserLogged = true
			}
		}
		if !loserLogged {
			t.Fatalf("iteration %d: storeA's losing write is not in hs_conflict_log: %+v", i, lwwConflicts(t, pool))
		}
	}
}
