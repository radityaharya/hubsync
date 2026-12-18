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
