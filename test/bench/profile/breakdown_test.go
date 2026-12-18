//go:build integration && bench

package profile_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestStmtProfile_TriggerPlans captures EXPLAIN (ANALYZE, BUFFERS, TIMING) of
// the exact SQL the product generator puts in the UPDATE trigger, executed
// inside a real statement trigger so OLD/NEW transition tables have their real
// planner estimates. The EXPLAIN runs from a scratch trigger function in the
// throwaway test database only; no product code is changed.
func TestStmtProfile_TriggerPlans(t *testing.T) {
	for _, kind := range []string{"none", "some", "all"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			pool := profilePool(t)
			createProfileTable(t, pool, profileCap)
			seedProfileTable(t, pool, profileCap)

			mustExec(t, pool, `CREATE TABLE plan_log (
				id   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
				step text NOT NULL,
				line text NOT NULL
			)`)
			mustExec(t, pool, `CREATE FUNCTION prof_explain_upd() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE rec record;
BEGIN
  FOR rec IN EXECUTE $q$EXPLAIN (ANALYZE, BUFFERS, TIMING)
    SELECT EXISTS (SELECT 1 FROM old_rows o WHERE NOT EXISTS (
      SELECT 1 FROM new_rows n WHERE (n.id) = (o.id)))$q$ LOOP
    INSERT INTO plan_log (step, line) VALUES ('pkcheck', rec."QUERY PLAN");
  END LOOP;
  FOR rec IN EXECUTE $q$EXPLAIN (ANALYZE, BUFFERS, TIMING)
    INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
    SELECT 'stocktake', current_setting('hubsync.node_id'), 'public.prof_stmt_cap', 'U',
           jsonb_build_object('id', n.id), to_jsonb(n)
    FROM new_rows n
    JOIN old_rows o ON (o.id) = (n.id)
    WHERE to_jsonb(n) IS DISTINCT FROM to_jsonb(o)$q$ LOOP
    INSERT INTO plan_log (step, line) VALUES ('body', rec."QUERY PLAN");
  END LOOP;
  RETURN NULL;
END $$;`)
			mustExec(t, pool, `CREATE TRIGGER prof_explain AFTER UPDATE ON `+quoteIdent(profileCap)+`
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION prof_explain_upd()`)

			start := time.Now()
			query := workloadSQL(profileCap, kind)
			if _, err := pool.Exec(ctx, query); err != nil {
				t.Fatalf("update trigger explain: %v", err)
			}
			t.Logf("trigger+EXPLAIN wall for [%s]: %.3f ms", kind, float64(time.Since(start))/float64(time.Millisecond))

			rows, err := pool.Query(ctx, `SELECT step, line FROM plan_log ORDER BY id`)
			if err != nil {
				t.Fatalf("read plan_log: %v", err)
			}
			defer rows.Close()
			var b strings.Builder
			for rows.Next() {
				var step, line string
				if err := rows.Scan(&step, &line); err != nil {
					t.Fatalf("scan plan_log: %v", err)
				}
				fmt.Fprintf(&b, "[%s] %s\n", step, line)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("plan_log rows: %v", err)
			}
			t.Logf("plans[%s]:\n%s", kind, b.String())
		})
	}
}

// TestStmtProfile_OutboxIndexes measures the hs_outbox insert alone with the
// indexes created by migration 00002 present or dropped one at a time, and
// with fillfactor 100. Inserts copy 30,000 prebuilt outbox rows so only heap
// and index maintenance are timed.
func TestStmtProfile_OutboxIndexes(t *testing.T) {
	ctx := context.Background()
	pool := profilePool(t)
	createProfileTable(t, pool, profileCap)
	seedProfileTable(t, pool, profileCap)

	mustExec(t, pool, `CREATE TABLE src_outbox AS
		SELECT 'stocktake'::text AS channel,
		       current_setting('hubsync.node_id')::text AS origin,
		       'public.prof_stmt_cap'::text AS table_name,
		       'U'::char(1) AS op,
		       jsonb_build_object('id', id) AS pk,
		       to_jsonb(t) AS row_data
		FROM `+quoteIdent(profileCap)+` t`)

	createScratchOutbox := func(name string) {
		t.Helper()
		mustExec(t, pool, fmt.Sprintf(`CREATE TABLE %s (
			day        date NOT NULL DEFAULT (now() AT TIME ZONE 'UTC')::date,
			seq        bigint NOT NULL DEFAULT nextval('hs_outbox_seq'),
			txid       xid8 NOT NULL DEFAULT pg_current_xact_id(),
			channel    text NOT NULL,
			origin     text NOT NULL,
			table_name text NOT NULL,
			op         char(1) NOT NULL CHECK (op IN ('I','U','D')),
			pk         jsonb NOT NULL,
			row_data   jsonb NOT NULL
		)`, name))
	}

	type variant struct {
		name  string
		table string // defaults to name
		ddl   []string
	}
	variants := []variant{
		{name: "heap_only", ddl: nil},
		{name: "pk_only", ddl: []string{
			`ALTER TABLE pk_only ADD PRIMARY KEY (day, seq)`,
		}},
		{name: "secondary_only", ddl: []string{
			`CREATE INDEX secondary_only_txid_channel_seq_idx ON secondary_only (txid, channel, seq)`,
		}},
		{name: "both_ff90", ddl: []string{
			`ALTER TABLE both_ff90 ADD PRIMARY KEY (day, seq)`,
			`CREATE INDEX both_ff90_txid_channel_seq_idx ON both_ff90 (txid, channel, seq)`,
		}},
		{name: "both_ff100", ddl: []string{
			`CREATE UNIQUE INDEX both_ff100_pkey ON both_ff100 (day, seq) WITH (fillfactor=100)`,
			`CREATE INDEX both_ff100_txid_channel_seq_idx ON both_ff100 (txid, channel, seq) WITH (fillfactor=100)`,
		}},
		{name: "pk_ff100_sec_ff90", ddl: []string{
			`CREATE UNIQUE INDEX pk_ff100_sec_ff90_pkey ON pk_ff100_sec_ff90 (day, seq) WITH (fillfactor=100)`,
			`CREATE INDEX pk_ff100_sec_ff90_txid_channel_seq_idx ON pk_ff100_sec_ff90 (txid, channel, seq)`,
		}},
		{name: "real_hs_outbox", table: "hs_outbox", ddl: nil},
	}
	for _, v := range variants {
		if v.table == "" {
			createScratchOutbox(v.name)
			for _, d := range v.ddl {
				mustExec(t, pool, d)
			}
		}
	}

	for _, v := range variants {
		v := v
		t.Run(v.name, func(t *testing.T) {
			table := v.table
			if table == "" {
				table = v.name
			}
			insertOne := func() (float64, int64) {
				t.Helper()
				before, err := currentLSN(pool)
				if err != nil {
					t.Fatalf("lsn: %v", err)
				}
				q := fmt.Sprintf(`INSERT INTO %s (channel, origin, table_name, op, pk, row_data)
					SELECT channel, origin, table_name, op, pk, row_data FROM src_outbox`, quoteIdent(table))
				start := time.Now()
				if _, err := pool.Exec(ctx, q); err != nil {
					t.Fatalf("insert into %s: %v", table, err)
				}
				ms := float64(time.Since(start)) / float64(time.Millisecond)
				after, err := currentLSN(pool)
				if err != nil {
					t.Fatalf("lsn: %v", err)
				}
				wal, err := walBytes(pool, before, after)
				if err != nil {
					t.Fatalf("wal diff: %v", err)
				}
				return ms, wal
			}
			if _, err := pool.Exec(ctx, "TRUNCATE TABLE "+quoteIdent(table)); err != nil {
				t.Fatalf("truncate %s: %v", table, err)
			}
			_, _ = insertOne() // warm-up
			var msList []float64
			var walList []int64
			for i := 0; i < 5; i++ {
				if _, err := pool.Exec(ctx, "TRUNCATE TABLE "+quoteIdent(table)); err != nil {
					t.Fatalf("truncate %s: %v", table, err)
				}
				ms, wal := insertOne()
				msList = append(msList, ms)
				walList = append(walList, wal)
				t.Logf("%s rep %d: %.3f ms wal=%dB", v.name, i+1, ms, wal)
			}
			// sizes after one more insert
			if _, err := pool.Exec(ctx, "TRUNCATE TABLE "+quoteIdent(table)); err != nil {
				t.Fatalf("truncate %s: %v", table, err)
			}
			if _, err := pool.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (channel, origin, table_name, op, pk, row_data)
				SELECT channel, origin, table_name, op, pk, row_data FROM src_outbox`, quoteIdent(table))); err != nil {
				t.Fatalf("size insert: %v", err)
			}
			var totalBytes int64
			if err := pool.QueryRow(ctx, `SELECT pg_total_relation_size($1::regclass)`, quoteIdent(table)).Scan(&totalBytes); err != nil {
				t.Fatalf("size: %v", err)
			}
			srows, err := pool.Query(ctx, `SELECT indexrelid::regclass::text, pg_relation_size(indexrelid)
				FROM pg_index WHERE indrelid = $1::regclass ORDER BY 1`, quoteIdent(table))
			if err != nil {
				t.Fatalf("index sizes: %v", err)
			}
			var parts []string
			for srows.Next() {
				var n string
				var sz int64
				if err := srows.Scan(&n, &sz); err != nil {
					t.Fatalf("scan index size: %v", err)
				}
				parts = append(parts, fmt.Sprintf("%s=%dB", n, sz))
			}
			srows.Close()
			t.Logf("%s summary: median=%.3f ms min=%.3f ms median_wal=%dB min_wal=%dB total_size=%dB indexes=[%s]",
				v.name, medianFloat(msList), minFloat(msList), medianInt(walList), minInt(walList), totalBytes, strings.Join(parts, " "))
		})
	}
}

func medianFloat(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	ys := append([]float64(nil), xs...)
	for i := 0; i < len(ys); i++ {
		for j := i + 1; j < len(ys); j++ {
			if ys[j] < ys[i] {
				ys[i], ys[j] = ys[j], ys[i]
			}
		}
	}
	n := len(ys)
	if n%2 == 1 {
		return ys[n/2]
	}
	return (ys[n/2-1] + ys[n/2]) / 2
}

func minFloat(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	m := xs[0]
	for _, x := range xs[1:] {
		if x < m {
			m = x
		}
	}
	return m
}

func medianInt(xs []int64) int64 {
	if len(xs) == 0 {
		return 0
	}
	ys := append([]int64(nil), xs...)
	for i := 0; i < len(ys); i++ {
		for j := i + 1; j < len(ys); j++ {
			if ys[j] < ys[i] {
				ys[i], ys[j] = ys[j], ys[i]
			}
		}
	}
	return ys[len(ys)/2]
}

func minInt(xs []int64) int64 {
	if len(xs) == 0 {
		return 0
	}
	m := xs[0]
	for _, x := range xs[1:] {
		if x < m {
			m = x
		}
	}
	return m
}
