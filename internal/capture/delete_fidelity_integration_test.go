//go:build integration

package capture_test

import (
	"context"
	"strings"
	"testing"

	"hubsync/internal/capture"
	"hubsync/internal/testutil"
)

// TestTCAP7_DeleteRowDataFidelityBothModes: D-037 item 3 applies to DELETE
// row_data too. The old row image stored for a DELETE has the same fidelity
// marker and inline text replacements as the INSERT/UPDATE image, so route
// filters over deleted rows see exactly what they saw while the row existed.
func TestTCAP7_DeleteRowDataFidelityBothModes(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"row", "statement"} {
		t.Run(mode, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, "store1")
			if _, err := pool.Exec(ctx, `CREATE TABLE public.fxdel (
				id int PRIMARY KEY, j jsonb, ja jsonb[], f8 float8, f4 float4, x xml)`); err != nil {
				t.Fatalf("create table: %v", err)
			}
			installCaptureForTest(t, pool, capture.Table{
				Schema: "public", Name: "fxdel", Channel: "trading",
				PKCols: []string{"id"}, Mode: mode,
				JSONCompare: mode == "statement", // xml has no equality operator
			})
			const xmlVal = `<?xml version="1.0"?><r>&amp;</r>`
			if _, err := pool.Exec(ctx, `INSERT INTO public.fxdel VALUES
				(1, 'null'::jsonb, ARRAY['null'::jsonb], '-0'::float8, '-0'::float4, $1::xml)`, xmlVal); err != nil {
				t.Fatalf("insert: %v", err)
			}
			var key, ins string
			if err := pool.QueryRow(ctx, `SELECT hs_fx_key()`).Scan(&key); err != nil {
				t.Fatalf("hs_fx_key: %v", err)
			}
			if err := pool.QueryRow(ctx, `SELECT row_data::text FROM hs_outbox WHERE op = 'I'`).Scan(&ins); err != nil {
				t.Fatalf("read insert row_data: %v", err)
			}
			if _, err := pool.Exec(ctx, `DELETE FROM public.fxdel WHERE id = 1`); err != nil {
				t.Fatalf("delete: %v", err)
			}
			var del string
			if err := pool.QueryRow(ctx, `SELECT row_data::text FROM hs_outbox WHERE op = 'D'`).Scan(&del); err != nil {
				t.Fatalf("read delete row_data: %v", err)
			}
			for _, want := range []string{
				`"f8": "-0"`, `"f4": "-0"`,
				`"x": "<?xml version=\"1.0\"?><r>&amp;</r>"`,
				`"ja": "{\"null\"}"`,
			} {
				if !strings.Contains(del, want) {
					t.Errorf("delete row_data missing %s:\n%s", want, del)
				}
			}
			if del != ins {
				t.Errorf("delete row_data differs from insert row_data\ninsert: %s\ndelete: %s", ins, del)
			}
			// A route filter over the deleted old row sees the same values.
			var matched int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_outbox
				WHERE op = 'D'
				  AND row_data->>'f8' = '-0'
				  AND row_data->>'f4' = '-0'
				  AND row_data->>'x' = $1
				  AND jsonb_typeof(row_data->'j') = 'null'
				  AND row_data ? $2
				  AND row_data->$2->>'j' = 'null'`, xmlVal, key).Scan(&matched); err != nil {
				t.Fatalf("route filter query: %v", err)
			}
			if matched != 1 {
				t.Errorf("delete row_data matched route filter rows = %d, want 1", matched)
			}

			if mode == "row" {
				// A row-mode key change emits a DELETE for the old key; its
				// row_data must preserve fidelity too.
				if _, err := pool.Exec(ctx, `DELETE FROM hs_outbox`); err != nil {
					t.Fatalf("clear outbox: %v", err)
				}
				if _, err := pool.Exec(ctx, `INSERT INTO public.fxdel VALUES
					(2, 'null'::jsonb, ARRAY['null'::jsonb], '-0'::float8, '-0'::float4, $1::xml)`, xmlVal); err != nil {
					t.Fatalf("insert for key change: %v", err)
				}
				if _, err := pool.Exec(ctx, `UPDATE public.fxdel SET id = 3 WHERE id = 2`); err != nil {
					t.Fatalf("key change: %v", err)
				}
				var oldIns, oldDel string
				if err := pool.QueryRow(ctx, `SELECT row_data::text FROM hs_outbox
					WHERE op = 'I' AND pk = '{"id":2}'::jsonb`).Scan(&oldIns); err != nil {
					t.Fatalf("read key-change insert row_data: %v", err)
				}
				if err := pool.QueryRow(ctx, `SELECT row_data::text FROM hs_outbox
					WHERE op = 'D' AND pk = '{"id":2}'::jsonb`).Scan(&oldDel); err != nil {
					t.Fatalf("read key-change delete row_data: %v", err)
				}
				if oldDel != oldIns {
					t.Errorf("key-change delete row_data differs from insert\ninsert: %s\ndelete: %s", oldIns, oldDel)
				}
			}
		})
	}
}

// TestTCAP7_DeleteRowDataFidelityJSONBNullPK: a jsonb primary key holding the
// JSON null literal is marked in DELETE row_data as well as in the row image,
// like INSERT/UPDATE, so filters and consumers see JSON null rather than SQL
// NULL.
func TestTCAP7_DeleteRowDataFidelityJSONBNullPK(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"row", "statement"} {
		t.Run(mode, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, "store1")
			if _, err := pool.Exec(ctx, `CREATE TABLE public.fxdel_pk (
				k jsonb PRIMARY KEY, v text NOT NULL)`); err != nil {
				t.Fatalf("create table: %v", err)
			}
			installCaptureForTest(t, pool, capture.Table{
				Schema: "public", Name: "fxdel_pk", Channel: "trading",
				PKCols: []string{"k"}, Mode: mode,
			})
			if _, err := pool.Exec(ctx, `INSERT INTO public.fxdel_pk VALUES ('null'::jsonb, 'gone')`); err != nil {
				t.Fatalf("insert: %v", err)
			}
			if _, err := pool.Exec(ctx, `DELETE FROM public.fxdel_pk`); err != nil {
				t.Fatalf("delete: %v", err)
			}
			var key string
			if err := pool.QueryRow(ctx, `SELECT hs_fx_key()`).Scan(&key); err != nil {
				t.Fatalf("hs_fx_key: %v", err)
			}
			var pkOK, capped, markerOK, markerNull bool
			if err := pool.QueryRow(ctx, `SELECT
				jsonb_typeof(pk->'k') = 'null',
				pk = '{"k":null}'::jsonb,
				row_data ? $1,
				coalesce(row_data->$1->>'k', '') = 'null'
				FROM hs_outbox WHERE op = 'D'`, key).Scan(&pkOK, &capped, &markerOK, &markerNull); err != nil {
				t.Fatalf("read delete outbox row: %v", err)
			}
			if !pkOK || !capped {
				t.Errorf("delete pk lost JSON null: jsonNull=%v expected=%v", pkOK, capped)
			}
			if !markerOK || !markerNull {
				t.Errorf("delete row_data marker for jsonb-null pk missing: marker=%v value=%v", markerOK, markerNull)
			}
		})
	}
}

// TestTCAP13_NonKeyUpdateSkipsOldFidelityMerge: hs_capture_row only needs the
// merged OLD row for a DELETE or the delete half of a key-changing UPDATE. An
// ordinary non-key UPDATE must call hs_fx_merge once (for NEW), not twice, so
// hot updates on float/xml/jsonb tables do not pay a second dynamic
// jsonb_populate_record/EXECUTE. DELETE and key-changing UPDATE still merge OLD
// exactly once each.
func TestTCAP13_NonKeyUpdateSkipsOldFidelityMerge(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	if _, err := pool.Exec(ctx, `
		ALTER FUNCTION public.hs_fx_merge(anyelement, jsonb) RENAME TO hs_fx_merge_orig;
		CREATE TABLE public.merge_calls (j jsonb);
		CREATE FUNCTION public.hs_fx_merge(r anyelement, j jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
		BEGIN
			INSERT INTO public.merge_calls (j) VALUES (j);
			RETURN public.hs_fx_merge_orig(r, j);
		END $$;
		CREATE TABLE public.merge_perf (id int PRIMARY KEY, v text);`); err != nil {
		t.Fatalf("instrument hs_fx_merge: %v", err)
	}
	installCaptureForTest(t, pool, capture.Table{
		Schema: "public", Name: "merge_perf", Channel: "trading",
		PKCols: []string{"id"}, Mode: "row",
	})
	if _, err := pool.Exec(ctx, `INSERT INTO public.merge_perf VALUES (1, 'old')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM public.merge_calls`); err != nil {
		t.Fatalf("clear calls: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE public.merge_perf SET v = 'new' WHERE id = 1`); err != nil {
		t.Fatalf("non-key update: %v", err)
	}
	var calls int
	var oldMerged bool
	if err := pool.QueryRow(ctx, `SELECT count(*), coalesce(bool_or(j->>'v' = 'old'), false) FROM public.merge_calls`).Scan(&calls, &oldMerged); err != nil {
		t.Fatalf("read calls after non-key update: %v", err)
	}
	if calls != 1 || oldMerged {
		t.Errorf("non-key update hs_fx_merge calls = %d, old-row merged = %v; want 1 call (NEW only)", calls, oldMerged)
	}

	if _, err := pool.Exec(ctx, `INSERT INTO public.merge_perf VALUES (2, 'gone')`); err != nil {
		t.Fatalf("insert for delete: %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM public.merge_calls`); err != nil {
		t.Fatalf("clear calls before delete: %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM public.merge_perf WHERE id = 2`); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*), coalesce(bool_or(j->>'v' = 'gone'), false) FROM public.merge_calls`).Scan(&calls, &oldMerged); err != nil {
		t.Fatalf("read calls after delete: %v", err)
	}
	if calls != 1 || !oldMerged {
		t.Errorf("delete hs_fx_merge calls = %d, old-row merged = %v; want 1 call (OLD)", calls, oldMerged)
	}

	if _, err := pool.Exec(ctx, `INSERT INTO public.merge_perf VALUES (3, 'same')`); err != nil {
		t.Fatalf("insert for key change: %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM public.merge_calls`); err != nil {
		t.Fatalf("clear calls before key change: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE public.merge_perf SET id = 4 WHERE id = 3`); err != nil {
		t.Fatalf("key-changing update: %v", err)
	}
	var oldID, newID bool
	if err := pool.QueryRow(ctx, `SELECT count(*),
		coalesce(bool_or(j->>'id' = '3'), false),
		coalesce(bool_or(j->>'id' = '4'), false)
		FROM public.merge_calls`).Scan(&calls, &oldID, &newID); err != nil {
		t.Fatalf("read calls after key change: %v", err)
	}
	if calls != 2 || !oldID || !newID {
		t.Errorf("key-changing update hs_fx_merge calls = %d, old=%v new=%v; want 2 calls (OLD and NEW)", calls, oldID, newID)
	}
}
