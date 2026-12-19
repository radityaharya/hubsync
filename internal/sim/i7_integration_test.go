//go:build integration

package sim

import (
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// TestSimDB_I7OldPartitionsUseDatabaseDay reproduces a false pass in
// checkI7: partitions and hs_txn rows are stamped with the database's UTC day,
// but the invariant decided which days were old from the simulated world
// clock (fixed at 2026-01-01), so every real partition was treated as future
// and skipped. A deliberately non-droppable old partition on each node must
// be reported regardless of the simulated clock.
func TestSimDB_I7OldPartitionsUseDatabaseDay(t *testing.T) {
	env, ctx := newAdversarialEnv(t, 17, 1)
	env.stopAgents()
	// Push the simulated clock far enough into the past that a check using it
	// skips the database's old partition as "future".
	env.world.Clock.T = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

	dbToday := func(pool *pgxpool.Pool) time.Time {
		t.Helper()
		var d time.Time
		if err := pool.QueryRow(ctx, `SELECT (now() AT TIME ZONE 'UTC')::date`).Scan(&d); err != nil {
			t.Fatalf("read database date: %v", err)
		}
		return time.Date(d.Year(), d.Month(), d.Day(), 0, 0, 0, 0, time.UTC)
	}
	oldDay := dbToday(env.world.Hub.Pool).AddDate(0, 0, -5)
	dayKey := oldDay.Format("2006-01-02")
	nodes := []*Node{env.world.Hub, env.world.Spokes[0]}
	channels := []string{"catalog", "trading"}
	for i, node := range nodes {
		createOldPartition(t, node.Pool, "hs_txn", oldDay)
		execNoCapture(t, node.Pool,
			`INSERT INTO public.hs_txn (day, channel, commit_no, row_count)
			 VALUES ($1, $2, 999999999, 1)`, dayKey, channels[i])
	}

	inv := findInvariant(t, "I7_old_partitions_droppable")
	vs, err := inv.Check(ctx, env.world)
	if err != nil {
		t.Fatalf("%s: %v", inv.Name(), err)
	}
	wantKey := "key=hs_txn_" + oldDay.Format("20060102")
	for _, node := range nodes {
		found := false
		for _, v := range vs {
			if v.Invariant != inv.Name() {
				t.Errorf("violation invariant = %q, want %q", v.Invariant, inv.Name())
				continue
			}
			if strings.Contains(v.Detail, "node="+node.ID+" ") &&
				strings.Contains(v.Detail, "table=hs_txn ") &&
				strings.Contains(v.Detail, wantKey) &&
				strings.Contains(v.Detail, "exceeds min_acked_no") {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("I7 did not report non-droppable old partition on %s (day %s); violations=%+v",
				node.ID, dayKey, vs)
		}
	}
}
