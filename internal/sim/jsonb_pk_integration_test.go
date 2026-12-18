//go:build integration

package sim

import (
	"context"
	"encoding/json"
	"testing"

	"hubsync/internal/testutil"
)

// A jsonb primary key holding the JSON null literal is a real key value.
// Decoding the key with jsonb_populate_record alone turns it into SQL NULL,
// so the simulator's I6 final-row lookup and the negative-test restore helper
// miss the row.
func TestSimJSONBNullPrimaryKey(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("exec %q: %v", sql, err)
		}
	}
	mustExec(`CREATE TABLE public.jpk (
		k          jsonb PRIMARY KEY,
		v          text NOT NULL,
		updated_at timestamptz NOT NULL,
		updated_by text NOT NULL)`)
	mustExec(`INSERT INTO public.jpk VALUES ('null'::jsonb, 'final', '2026-03-01T00:00:00Z', 'hub')`)

	t.Run("buildRowByPKSQL", func(t *testing.T) {
		q, err := buildRowByPKSQL("public.jpk", []string{"k"})
		if err != nil {
			t.Fatalf("buildRowByPKSQL: %v", err)
		}
		var raw string
		if err := pool.QueryRow(ctx, q, `{"k":null}`).Scan(&raw); err != nil {
			t.Fatalf("lookup jsonb-null key: %v", err)
		}
		var row struct {
			K json.RawMessage `json:"k"`
			V string          `json:"v"`
		}
		if err := json.Unmarshal([]byte(raw), &row); err != nil {
			t.Fatalf("decode row %s: %v", raw, err)
		}
		if string(row.K) != "null" || row.V != "final" {
			t.Fatalf("row = (k %s, v %q), want (null, final)", row.K, row.V)
		}
	})

	t.Run("checkI6", func(t *testing.T) {
		mustExec(`INSERT INTO hs_channel (channel) VALUES ('trading')`)
		mustExec(`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
			VALUES ('public.jpk', 'trading', 'row', ARRAY['k'])`)
		mustExec(`INSERT INTO hs_route (table_name, from_group, to_group, lww)
			VALUES ('public.jpk', 'store', 'store', true)`)
		mustExec(`INSERT INTO hs_conflict_log
			(table_name, pk, origin, decision, local_row, incoming)
			VALUES ('public.jpk', '{"k":null}'::jsonb, 'store1', 'incoming_won',
			        '{"k":null,"v":"local","updated_at":"2026-01-01T00:00:00Z","updated_by":"hub"}'::jsonb,
			        '{"k":null,"v":"incoming","updated_at":"2026-02-01T00:00:00Z","updated_by":"store1"}'::jsonb)`)
		world := &World{Hub: &Node{ID: "hub", Group: "hub", Pool: pool}}
		vs, err := checkI6(ctx, world)
		if err != nil {
			t.Fatalf("checkI6: %v", err)
		}
		if len(vs) != 0 {
			t.Fatalf("checkI6 violations = %+v, want none", vs)
		}
	})

	t.Run("restore helper", func(t *testing.T) {
		q, err := buildRowByPKSQL("public.jpk", []string{"k"})
		if err != nil {
			t.Fatalf("buildRowByPKSQL: %v", err)
		}
		var rowJSON string
		if err := pool.QueryRow(ctx, q, `{"k":null}`).Scan(&rowJSON); err != nil {
			t.Fatalf("read row: %v", err)
		}
		delSQL, err := buildDeleteRowByPKSQL("public.jpk", []string{"k"})
		if err != nil {
			t.Fatalf("buildDeleteRowByPKSQL: %v", err)
		}
		execNoCapture(t, pool, delSQL, `{"k":null}`)
		var n int64
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM public.jpk`).Scan(&n); err != nil {
			t.Fatalf("count after delete: %v", err)
		}
		if n != 0 {
			t.Fatalf("rows after delete of jsonb-null key = %d, want 0", n)
		}
		insSQL, err := buildInsertRestoredRowSQL(ctx, pool, "public.jpk", []string{"k"})
		if err != nil {
			t.Fatalf("buildInsertRestoredRowSQL: %v", err)
		}
		execNoCapture(t, pool, insSQL, rowJSON)
		var v, updatedBy string
		if err := pool.QueryRow(ctx,
			`SELECT v, updated_by FROM public.jpk WHERE k IS NOT NULL AND jsonb_typeof(k) = 'null'`).Scan(&v, &updatedBy); err != nil {
			t.Fatalf("read restored jsonb-null row: %v", err)
		}
		if v != "final" || updatedBy != "hub" {
			t.Fatalf("restored row = (v %q, updated_by %q), want (final, hub)", v, updatedBy)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM public.jpk`).Scan(&n); err != nil {
			t.Fatalf("count after restore: %v", err)
		}
		if n != 1 {
			t.Fatalf("rows after restore = %d, want 1", n)
		}
	})
}
