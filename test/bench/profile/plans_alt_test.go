//go:build integration && bench

package profile_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestStmtProfile_AltPlans runs EXPLAIN (ANALYZE, BUFFERS, TIMING) of the
// proposed row-distinct trigger body inside a real transition-table trigger,
// for the some/all workloads and the function SET options.
func TestStmtProfile_AltPlans(t *testing.T) {
	for _, kind := range []string{"some", "all"} {
		for _, variant := range []string{"rowdistinct", "rowdistinct_nojit", "rowdistinct_hash", "rowdistinct_nojit_hash"} {
			kind, variant := kind, variant
			t.Run(kind+"/"+variant, func(t *testing.T) {
				ctx := context.Background()
				pool := profilePool(t)
				createProfileTable(t, pool, profileCap)
				seedProfileTable(t, pool, profileCap)
				mustExec(t, pool, `CREATE TABLE plan_log (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, line text NOT NULL)`)

				set := ""
				switch variant {
				case "rowdistinct_nojit":
					set = " SET jit = off"
				case "rowdistinct_hash":
					set = " SET enable_mergejoin = off"
				case "rowdistinct_nojit_hash":
					set = " SET jit = off SET enable_mergejoin = off"
				}
				mustExec(t, pool, fmt.Sprintf(`CREATE FUNCTION prof_alt_explain_upd() RETURNS trigger LANGUAGE plpgsql%s AS $$
DECLARE rec record;
BEGIN
  FOR rec IN EXECUTE $q$EXPLAIN (ANALYZE, BUFFERS, TIMING)
    INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
    SELECT 'stocktake', current_setting('hubsync.node_id'), 'public.prof_stmt_cap', 'U',
           jsonb_build_object('id', n.id), to_jsonb(n)
    FROM new_rows n
    JOIN old_rows o ON (o.id) = (n.id)
    WHERE n IS DISTINCT FROM o$q$ LOOP
    INSERT INTO plan_log (line) VALUES (rec."QUERY PLAN");
  END LOOP;
  RETURN NULL;
END $$;`, set))
				mustExec(t, pool, `CREATE TRIGGER prof_alt_explain AFTER UPDATE ON `+quoteIdent(profileCap)+`
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION prof_alt_explain_upd()`)

				start := time.Now()
				if _, err := pool.Exec(ctx, workloadSQL(profileCap, kind)); err != nil {
					t.Fatalf("update: %v", err)
				}
				t.Logf("wall[%s/%s]=%.3f ms", kind, variant, float64(time.Since(start))/float64(time.Millisecond))
				rows, err := pool.Query(ctx, `SELECT line FROM plan_log ORDER BY id`)
				if err != nil {
					t.Fatalf("query plan_log: %v", err)
				}
				defer rows.Close()
				var b strings.Builder
				for rows.Next() {
					var line string
					if err := rows.Scan(&line); err != nil {
						t.Fatalf("scan: %v", err)
					}
					b.WriteString(line + "\n")
				}
				t.Logf("plan[%s/%s]:\n%s", kind, variant, b.String())
			})
		}
	}
}
