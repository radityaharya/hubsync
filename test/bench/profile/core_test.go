//go:build integration && bench

package profile_test

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestStmtProfile_Update30k measures the benchmark's 30,000-row UPDATE bare vs
// with the generated statement-mode capture trigger, for three workloads (all
// rows change, some change, none change): one warm-up and 5 measured reps each,
// median and min, host load and WAL bytes recorded per rep.
func TestStmtProfile_Update30k(t *testing.T) {
	for _, kind := range []string{"all", "some", "none"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			pool := profilePool(t)
			createProfileTable(t, pool, profileBare)
			createProfileTable(t, pool, profileCap)
			seedProfileTable(t, pool, profileBare)
			seedProfileTable(t, pool, profileCap)
			installStatementCapture(t, pool, profileCap)

			bareSQL := workloadSQL(profileBare, kind)
			capSQL := workloadSQL(profileCap, kind)

			// First rep is the warm-up and is also logged to compare with the
			// steady-state reps (cold first rep question).
			bareWarm := timeUpdate(t, pool, bareSQL)
			capWarm := timeUpdate(t, pool, capSQL)
			t.Logf("warmup bare: %.3f ms wal=%dB load1=%.1f", bareWarm.ms, bareWarm.walByte, bareWarm.l1)
			t.Logf("warmup captured: %.3f ms wal=%dB load1=%.1f", capWarm.ms, capWarm.walByte, capWarm.l1)
			wantRows := int64(0)
			switch kind {
			case "all":
				wantRows = profileRows
			case "some":
				wantRows = profileRows / 10
			}
			if got := outboxCount(t, pool); got != wantRows {
				t.Fatalf("outbox rows after warm-up = %d, want %d", got, wantRows)
			}

			bare := make([]sample, 0, 5)
			captured := make([]sample, 0, 5)
			for i := 0; i < 5; i++ {
				bare = append(bare, timeUpdate(t, pool, bareSQL))
				captured = append(captured, timeUpdate(t, pool, capSQL))
			}
			logSamples(t, "bare["+kind+"]", bare)
			logSamples(t, "captured["+kind+"]", captured)
			t.Logf("ratio[%s] median: %.3fx min: %.3fx", kind,
				medianMS(captured)/medianMS(bare), minMS(captured)/minMS(bare))
			if lo := lowLoad(bare); len(lo) > 0 {
				logSamples(t, "bare-lowload["+kind+"]", lo)
			}
			if lo := lowLoad(captured); len(lo) > 0 {
				logSamples(t, "captured-lowload["+kind+"]", lo)
			}
			if got := outboxCount(t, pool); got != wantRows*6 {
				t.Fatalf("outbox rows after 1 warm-up + 5 reps = %d, want %d", got, wantRows*6)
			}
			_ = ctx
		})
	}
}

// TestStmtProfile_CommitTicket isolates the deferred commit ticket cost: a
// transaction that calls hs_register (inserting hs_txn, so hs_commit_ticket
// fires at commit) versus one that only updates a bare table. It also records
// the update vs commit split for a full captured UPDATE.
func TestStmtProfile_CommitTicket(t *testing.T) {
	ctx := context.Background()
	pool := profilePool(t)
	createProfileTable(t, pool, profileBare)
	createProfileTable(t, pool, profileCap)
	seedProfileTable(t, pool, profileBare)
	seedProfileTable(t, pool, profileCap)
	installStatementCapture(t, pool, profileCap)

	// Update vs commit split for a full captured UPDATE, 3 reps after warm-up.
	type split struct {
		updateMS float64
		commitMS float64
	}
	runSplit := func(query string) []split {
		t.Helper()
		// warm-up
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		if _, err := tx.Exec(ctx, query); err != nil {
			t.Fatalf("warmup exec: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("warmup commit: %v", err)
		}
		var out []split
		for i := 0; i < 3; i++ {
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			t0 := time.Now()
			if _, err := tx.Exec(ctx, query); err != nil {
				t.Fatalf("exec: %v", err)
			}
			t1 := time.Now()
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("commit: %v", err)
			}
			t2 := time.Now()
			out = append(out, split{
				updateMS: float64(t1.Sub(t0)) / float64(time.Millisecond),
				commitMS: float64(t2.Sub(t1)) / float64(time.Millisecond),
			})
		}
		return out
	}
	capAll := runSplit(workloadSQL(profileCap, "all"))
	for i, s := range capAll {
		t.Logf("captured all split rep %d: update=%.3f ms commit=%.3f ms", i+1, s.updateMS, s.commitMS)
	}
	capNone := runSplit(workloadSQL(profileCap, "none"))
	for i, s := range capNone {
		t.Logf("captured none split rep %d: update=%.3f ms commit=%.3f ms", i+1, s.updateMS, s.commitMS)
	}
	bareAll := runSplit(workloadSQL(profileBare, "all"))
	for i, s := range bareAll {
		t.Logf("bare all split rep %d: update=%.3f ms commit=%.3f ms", i+1, s.updateMS, s.commitMS)
	}

	// Verify the ticket ran and recorded row_count for the full update.
	var commitNo *int64
	var rowCount int
	err := pool.QueryRow(ctx, `SELECT commit_no, row_count FROM hs_txn ORDER BY commit_no DESC LIMIT 1`).Scan(&commitNo, &rowCount)
	if err != nil {
		t.Fatalf("read hs_txn: %v", err)
	}
	if commitNo == nil {
		t.Logf("last hs_txn row: commit_no=NULL row_count=%d", rowCount)
	} else {
		t.Logf("last hs_txn row: commit_no=%d row_count=%d", *commitNo, rowCount)
	}

	// hs_register-only transaction vs empty transaction: 10 reps each, cpu time
	// of the deferred trigger is the difference of commit phases.
	timeCommit := func(body string, reps int) []float64 {
		t.Helper()
		out := make([]float64, 0, reps)
		for i := 0; i < reps; i++ {
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if body != "" {
				if _, err := tx.Exec(ctx, body); err != nil {
					t.Fatalf("exec %q: %v", body, err)
				}
			}
			t0 := time.Now()
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("commit: %v", err)
			}
			out = append(out, float64(time.Since(t0))/float64(time.Microsecond))
		}
		return out
	}
	for i := 0; i < 3; i++ {
		timeCommit("", 1)
		timeCommit("SELECT hs_register('stocktake', 30000)", 1)
	}
	emptyUs := timeCommit("", 10)
	regUs := timeCommit("SELECT hs_register('stocktake', 30000)", 10)
	t.Logf("commit only (empty tx) us: %v", emptyUs)
	t.Logf("commit with hs_register us: %v", regUs)

}

// TestStmtProfile_ColdFirstRep measures the very first UPDATE on a seeded table
// with no warm-up at all, then the following reps, to check whether a large
// first-rep ratio is a cold-cache / first-use artifact. It runs once with the
// server default (jit = on) and once with session jit = off.
func TestStmtProfile_ColdFirstRep(t *testing.T) {
	for _, jitOff := range []bool{false, true} {
		name := "jit_on"
		if jitOff {
			name = "jit_off"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			pool := profilePool(t)
			createProfileTable(t, pool, profileBare)
			createProfileTable(t, pool, profileCap)
			seedProfileTable(t, pool, profileBare)
			seedProfileTable(t, pool, profileCap)
			installStatementCapture(t, pool, profileCap)
			conn, err := pool.Acquire(ctx)
			if err != nil {
				t.Fatalf("acquire: %v", err)
			}
			defer conn.Release()
			if jitOff {
				if _, err := conn.Exec(ctx, "SET jit = off"); err != nil {
					t.Fatalf("set jit off: %v", err)
				}
			}

			bareSQL := workloadSQL(profileBare, "all")
			capSQL := workloadSQL(profileCap, "all")
			firstCap := timeUpdateConn(t, conn, capSQL)
			firstBare := timeUpdateConn(t, conn, bareSQL)
			t.Logf("first-ever captured: %.3f ms wal=%dB load1=%.1f", firstCap.ms, firstCap.walByte, firstCap.l1)
			t.Logf("first-ever bare: %.3f ms wal=%dB load1=%.1f", firstBare.ms, firstBare.walByte, firstBare.l1)
			for i := 0; i < 4; i++ {
				c := timeUpdateConn(t, conn, capSQL)
				b := timeUpdateConn(t, conn, bareSQL)
				t.Logf("warm rep %d: captured=%.3f ms bare=%.3f ms ratio=%.2fx load1=%.1f",
					i+1, c.ms, b.ms, c.ms/b.ms, c.l1)
			}
		})
	}
}

// TestStmtProfile_EmptyTrigger isolates transition-table materialization: a
// statement trigger that references OLD/NEW tables but returns NULL.
func TestStmtProfile_EmptyTrigger(t *testing.T) {
	ctx := context.Background()
	pool := profilePool(t)
	empty := "prof_stmt_empty"
	createProfileTable(t, pool, profileBare)
	createProfileTable(t, pool, empty)
	createProfileTable(t, pool, profileCap)
	seedProfileTable(t, pool, profileBare)
	seedProfileTable(t, pool, empty)
	seedProfileTable(t, pool, profileCap)
	installStatementCapture(t, pool, profileCap)
	mustExec(t, pool, `CREATE FUNCTION hs_prof_empty() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RETURN NULL;
END $$;`)
	mustExec(t, pool, fmt.Sprintf(`CREATE TRIGGER hs_cap_upd AFTER UPDATE ON %s
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION hs_prof_empty()`, quoteIdent(empty)))
	queries := map[string]string{
		"bare":    workloadSQL(profileBare, "all"),
		"empty":   workloadSQL(empty, "all"),
		"capture": workloadSQL(profileCap, "all"),
	}
	// warm-up
	for _, q := range queries {
		_ = timeUpdate(t, pool, q)
	}
	samples := map[string][]sample{}
	for i := 0; i < 5; i++ {
		for name, q := range queries {
			samples[name] = append(samples[name], timeUpdate(t, pool, q))
		}
	}
	for _, name := range []string{"bare", "empty", "capture"} {
		logSamples(t, "emptytrig["+name+"]", samples[name])
	}
	t.Logf("transition-table only ratio (empty/bare) median=%.3fx min=%.3fx",
		medianMS(samples["empty"])/medianMS(samples["bare"]),
		minMS(samples["empty"])/minMS(samples["bare"]))
	_ = ctx
}

// TestStmtProfile_ExplainBody runs EXPLAIN (ANALYZE, BUFFERS, TIMING) on the
// trigger body's INSERT ... SELECT against old_rows/new_rows tables with the
// same 30,000 rows as the transition tables, plus isolated expressions for the
// join, IS DISTINCT FROM and to_jsonb/pk build.
func TestStmtProfile_ExplainBody(t *testing.T) {
	ctx := context.Background()
	pool := profilePool(t)
	createProfileTable(t, pool, profileCap)
	seedProfileTable(t, pool, profileCap)

	// Simulate transition tables: no indexes, same columns and row count.
	mustExec(t, pool, `CREATE TABLE old_rows AS TABLE `+quoteIdent(profileCap))
	mustExec(t, pool, `CREATE TABLE new_rows AS TABLE `+quoteIdent(profileCap))
	mustExec(t, pool, `ANALYZE old_rows`)
	mustExec(t, pool, `ANALYZE new_rows`)

	runExplain := func(label, query string) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		rows, err := tx.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS, TIMING) "+query)
		if err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("explain %s: %v", label, err)
		}
		var lines []string
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				rows.Close()
				_ = tx.Rollback(ctx)
				t.Fatalf("scan explain %s: %v", label, err)
			}
			lines = append(lines, line)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("explain rows %s: %v", label, err)
		}
		_ = tx.Rollback(ctx)
		t.Logf("EXPLAIN %s:\n%s", label, joinLines(lines))
	}

	bodyInsert := `INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
SELECT '` + profileChannel + `', current_setting('hubsync.node_id'), 'public.` + profileCap + `', 'U',
       jsonb_build_object('id', n.id),
       to_jsonb(n)
FROM new_rows n
JOIN old_rows o ON (o.id) = (n.id)
WHERE to_jsonb(n) IS DISTINCT FROM to_jsonb(o)`

	// No changes in new_rows (the "none" case).
	runExplain("body-none", bodyInsert)

	// Some changes (3,000 rows): new_rows == table state after "some".
	mustExec(t, pool, `UPDATE new_rows SET amount = amount + CASE WHEN id % 10 = 0 THEN 1 ELSE 0 END`)
	mustExec(t, pool, `ANALYZE new_rows`)
	runExplain("body-some", bodyInsert)
	runExplain("anti-join-pk-check",
		`SELECT EXISTS (SELECT 1 FROM old_rows o WHERE NOT EXISTS (
		   SELECT 1 FROM new_rows n WHERE (n.id) = (o.id)))`)
	runExplain("join-only",
		`SELECT count(*) FROM new_rows n JOIN old_rows o ON (o.id) = (n.id)`)
	runExplain("join-distinct",
		`SELECT count(*) FROM new_rows n JOIN old_rows o ON (o.id) = (n.id)
		 WHERE to_jsonb(n) IS DISTINCT FROM to_jsonb(o)`)
	runExplain("join-row-distinct",
		`SELECT count(*) FROM new_rows n JOIN old_rows o ON (o.id) = (n.id)
		 WHERE n IS DISTINCT FROM o`)
	runExplain("to-jsonb-new",
		`SELECT count(to_jsonb(n)) FROM new_rows n`)
	runExplain("to-jsonb-old",
		`SELECT count(to_jsonb(o)) FROM old_rows o`)
	runExplain("pk-jsonb-build",
		`SELECT count(jsonb_build_object('id', n.id)) FROM new_rows n`)
	runExplain("full-insert-real-outbox",
		`INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
		 SELECT '`+profileChannel+`', current_setting('hubsync.node_id'), 'public.`+profileCap+`', 'U',
		        jsonb_build_object('id', n.id), to_jsonb(n)
		 FROM new_rows n JOIN old_rows o ON (o.id) = (n.id)
		 WHERE n IS DISTINCT FROM o`)
}

func joinLines(lines []string) string {
	out := ""
	for _, l := range lines {
		out += l + "\n"
	}
	return out
}
