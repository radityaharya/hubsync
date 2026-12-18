//go:build integration && bench

package profile_test

import (
	"context"
	"fmt"
	"testing"
)

// altUpdateSQL builds a scratch copy of the generator's UPDATE trigger body
// (public.prof_alt, single-column primary key id) with one or more proposed
// changes. This SQL is created in the throwaway test database only; product
// code is never modified.
func altUpdateSQL(table, variant string) string {
	filter := "to_jsonb(n) IS DISTINCT FROM to_jsonb(o)"
	set := ""
	switch variant {
	case "baseline":
	case "baseline_nojit":
		set = " SET jit = off"
	case "rowdistinct":
		filter = "n IS DISTINCT FROM o"
	case "rowdistinct_nojit":
		filter = "n IS DISTINCT FROM o"
		set = " SET jit = off"
	case "rowdistinct_hash":
		filter = "n IS DISTINCT FROM o"
		set = " SET enable_mergejoin = off"
	case "rowdistinct_nojit_hash":
		filter = "n IS DISTINCT FROM o"
		set = " SET jit = off SET enable_mergejoin = off"
	default:
		panic("unknown variant " + variant)
	}
	return fmt.Sprintf(`CREATE OR REPLACE FUNCTION alt_upd() RETURNS trigger LANGUAGE plpgsql%s AS $$
DECLARE cnt bigint;
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') = 'on' THEN RETURN NULL; END IF;
  IF EXISTS (SELECT 1 FROM old_rows o WHERE NOT EXISTS (
               SELECT 1 FROM new_rows n
               WHERE (n.id) = (o.id))) THEN
    RAISE EXCEPTION 'hubsync: primary key of public.%s cannot change in statement mode';
  END IF;
  INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
  SELECT 'stocktake', current_setting('hubsync.node_id'), 'public.%s', 'U',
         jsonb_build_object('id', n.id),
         to_jsonb(n)
  FROM new_rows n
  JOIN old_rows o ON (o.id) = (n.id)
  WHERE %s;
  GET DIAGNOSTICS cnt = ROW_COUNT;
  IF cnt > 0 THEN PERFORM hs_register('stocktake', cnt); END IF;
  RETURN NULL;
END $$;`, set, table, table, filter) +
		fmt.Sprintf(`
CREATE TRIGGER hs_cap_upd AFTER UPDATE ON %s
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION alt_upd()`, quoteIdent(table))
}

// TestStmtProfile_Proposals measures end-to-end ratios for scratch trigger
// body changes against the product trigger, on all/some/none workloads.
func TestStmtProfile_Proposals(t *testing.T) {
	ctx := context.Background()
	variants := []string{
		"baseline",
		"rowdistinct",
		"rowdistinct_nojit",
		"rowdistinct_hash",
		"rowdistinct_nojit_hash",
	}
	digests := map[string]map[string]string{}
	for _, kind := range []string{"none", "some", "all"} {
		digests[kind] = map[string]string{}
		for _, variant := range variants {
			variant := variant
			t.Run(kind+"/"+variant, func(t *testing.T) {
				pool := profilePool(t)
				createProfileTable(t, pool, profileBare)
				createProfileTable(t, pool, profileCap)
				seedProfileTable(t, pool, profileBare)
				seedProfileTable(t, pool, profileCap)
				if variant == "baseline" {
					installStatementCapture(t, pool, profileCap)
				} else {
					mustExec(t, pool, altUpdateSQL(profileCap, variant))
				}

				bareSQL := workloadSQL(profileBare, kind)
				capSQL := workloadSQL(profileCap, kind)
				// warm-up
				bareWarm := timeUpdate(t, pool, bareSQL)
				capWarm := timeUpdate(t, pool, capSQL)
				t.Logf("warmup bare=%.3f ms captured=%.3f ms", bareWarm.ms, capWarm.ms)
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
				var digest string
				if err := pool.QueryRow(ctx, `SELECT md5(coalesce(string_agg(op::text || pk::text || row_data::text, '|' ORDER BY pk::text), '')) FROM hs_outbox`).Scan(&digest); err != nil {
					t.Fatalf("outbox digest: %v", err)
				}
				digests[kind][variant] = digest

				bare := make([]sample, 0, 3)
				captured := make([]sample, 0, 3)
				for i := 0; i < 3; i++ {
					bare = append(bare, timeUpdate(t, pool, bareSQL))
					captured = append(captured, timeUpdate(t, pool, capSQL))
				}
				logSamples(t, "bare["+kind+"/"+variant+"]", bare)
				logSamples(t, "captured["+kind+"/"+variant+"]", captured)
				t.Logf("ratio[%s/%s] median=%.3fx min=%.3fx (bare_med=%.3f ms captured_med=%.3f ms)",
					kind, variant, medianMS(captured)/medianMS(bare), minMS(captured)/minMS(bare),
					medianMS(bare), medianMS(captured))
			})
		}
	}
	// Row-distinct must produce identical outbox content to the product
	// trigger for these workloads.
	for _, kind := range []string{"none", "some", "all"} {
		base, ok := digests[kind]["baseline"]
		if !ok {
			continue
		}
		for _, variant := range variants {
			got, ran := digests[kind][variant]
			if ran && got != base {
				t.Errorf("outbox digest mismatch kind=%s variant=%s: %s != baseline %s",
					kind, variant, got, base)
			}
		}
	}
}

// TestStmtProfile_ProposalsIndex measures end-to-end ratios on the all-changed
// 30,000-row UPDATE with outbox index changes (scratch database only) and the
// best SQL change combined.
func TestStmtProfile_ProposalsIndex(t *testing.T) {
	ctx := context.Background()
	type scenario struct {
		name       string
		variant    string
		dropSec    bool
		fillfactor bool
	}
	scenarios := []scenario{
		{name: "baseline_sql", variant: "baseline"},
		{name: "drop_secondary", variant: "baseline", dropSec: true},
		{name: "fillfactor100", variant: "baseline", fillfactor: true},
		{name: "rowdistinct_nojit_hash", variant: "rowdistinct_nojit_hash"},
		{name: "rowdistinct_nojit_hash_drop_secondary", variant: "rowdistinct_nojit_hash", dropSec: true},
		{name: "rowdistinct_nojit_hash_fillfactor100", variant: "rowdistinct_nojit_hash", fillfactor: true},
	}
	for _, sc := range scenarios {
		sc := sc
		t.Run(sc.name, func(t *testing.T) {
			pool := profilePool(t)
			createProfileTable(t, pool, profileBare)
			createProfileTable(t, pool, profileCap)
			seedProfileTable(t, pool, profileBare)
			seedProfileTable(t, pool, profileCap)

			if sc.dropSec {
				mustExec(t, pool, `DROP INDEX IF EXISTS hs_outbox_txid_channel_seq_idx`)
			}
			if sc.fillfactor {
				// Set fillfactor 100 on every child index of hs_outbox and
				// rebuild so newly inserted rows pack pages.
				rows, err := pool.Query(ctx, `SELECT c.relname
					FROM pg_class c
					JOIN pg_index i ON i.indexrelid = c.oid
					JOIN pg_inherits h ON h.inhrelid = c.oid
					JOIN pg_class pc ON pc.oid = h.inhparent
					WHERE pc.relname IN ('hs_outbox_pkey', 'hs_outbox_txid_channel_seq_idx')`)
				if err != nil {
					t.Fatalf("list child indexes: %v", err)
				}
				var names []string
				for rows.Next() {
					var n string
					if err := rows.Scan(&n); err != nil {
						t.Fatalf("scan child index: %v", err)
					}
					names = append(names, n)
				}
				rows.Close()
				for _, n := range names {
					mustExec(t, pool, fmt.Sprintf(`ALTER INDEX %s SET (fillfactor = 100)`, quoteIdent(n)))
					mustExec(t, pool, fmt.Sprintf(`REINDEX INDEX %s`, quoteIdent(n)))
				}
				t.Logf("fillfactor=100 set on %v", names)
			}

			if sc.variant == "baseline" {
				installStatementCapture(t, pool, profileCap)
			} else {
				mustExec(t, pool, altUpdateSQL(profileCap, sc.variant))
			}

			kind := "all"
			bareSQL := workloadSQL(profileBare, kind)
			capSQL := workloadSQL(profileCap, kind)
			bareWarm := timeUpdate(t, pool, bareSQL)
			capWarm := timeUpdate(t, pool, capSQL)
			t.Logf("warmup bare=%.3f ms captured=%.3f ms", bareWarm.ms, capWarm.ms)
			if got := outboxCount(t, pool); got != profileRows {
				t.Fatalf("outbox rows after warm-up = %d, want %d", got, profileRows)
			}
			bare := make([]sample, 0, 3)
			captured := make([]sample, 0, 3)
			for i := 0; i < 3; i++ {
				bare = append(bare, timeUpdate(t, pool, bareSQL))
				captured = append(captured, timeUpdate(t, pool, capSQL))
			}
			logSamples(t, "bare["+sc.name+"]", bare)
			logSamples(t, "captured["+sc.name+"]", captured)
			t.Logf("ratio[%s] median=%.3fx min=%.3fx (bare_med=%.3f ms captured_med=%.3f ms)",
				sc.name, medianMS(captured)/medianMS(bare), minMS(captured)/minMS(bare),
				medianMS(bare), medianMS(captured))
		})
	}
}
