//go:build integration

package apply_test

import (
	"fmt"
	"testing"

	"hubsync/internal/apply"
)

// A jsonb primary key holding the JSON null literal is a real key value (PK
// columns are NOT NULL), not SQL NULL. Reading it back with
// jsonb_populate_record alone turned it into SQL NULL, so deletes matched no
// row, the LWW conflict-log join found no local row, and the LWW relay
// dropped the row.
func TestTAPPLY_JSONBNullPrimaryKey(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.jpk (k jsonb PRIMARY KEY, v text)`)
			registerTable(t, pool, "app.jpk", "trading", "k")
			key := fidelityKey(t, pool)
			marker := fmt.Sprintf(`,%q:{"k":"null"}`, key)
			a := advApplier(t, pool, p.force)

			advMustApply(t, a,
				batchRow{table: "app.jpk", op: "I", pk: `{"k":null}`, row: `{"k":null,"v":"a"` + marker + `}`},
				batchRow{table: "app.jpk", op: "I", pk: `{"k":1}`, row: `{"k":1,"v":"keep"}`})
			if got := advScalar(t, pool, `SELECT count(*)::text FROM app.jpk WHERE k IS NOT NULL AND jsonb_typeof(k) = 'null' AND v = 'a'`); got != "1" {
				t.Fatalf("JSON null key rows = %s, want 1 (JSON null, not SQL NULL)", got)
			}

			advMustApply(t, a, batchRow{table: "app.jpk", op: "U", pk: `{"k":null}`,
				row: `{"k":null,"v":"b"` + marker + `}`})
			if got := advScalar(t, pool, `SELECT v FROM app.jpk WHERE k IS NOT NULL AND jsonb_typeof(k) = 'null'`); got != "b" {
				t.Fatalf("updated JSON null key v = %s, want b", got)
			}

			advMustApply(t, a, batchRow{table: "app.jpk", op: "D", pk: `{"k":null}`, row: `{"k":null,"v":"b"}`})
			if got := advScalar(t, pool, `SELECT count(*)::text FROM app.jpk`); got != "1" {
				t.Fatalf("rows after delete of JSON null key = %s, want 1", got)
			}
			if got := advScalar(t, pool, `SELECT v || ':' || k::text FROM app.jpk`); got != "keep:1" {
				t.Fatalf("remaining row = %s, want keep:1", got)
			}
		})
	}
}

func TestTAPPLY_JSONBNullPrimaryKeyLWW(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.jlww (
				k jsonb PRIMARY KEY, v text NOT NULL,
				updated_at timestamptz NOT NULL, updated_by text NOT NULL)`)
			registerTable(t, pool, "app.jlww", "trading", "k")
			mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww) VALUES
				('app.jlww', 'store', 'hub', true), ('app.jlww', 'store', 'store', true)`)
			mustExec(t, pool, `INSERT INTO app.jlww
				VALUES ('null'::jsonb, 'local', '2026-01-01T00:00:00Z', 'hub')`)

			key := fidelityKey(t, pool)
			marker := fmt.Sprintf(`,%q:{"k":"null"}`, key)
			row := func(v, at string) string {
				return fmt.Sprintf(`{"k":null,"v":%q,"updated_at":%q,"updated_by":"store1"%s}`, v, at, marker)
			}
			a := newApplier(t, pool, func(o *apply.Options) {
				o.ForceSequential = p.force
				o.Relay = true
			})

			advMustApply(t, a, batchRow{origin: "store1", table: "app.jlww", op: "U",
				pk: `{"k":null}`, row: row("incoming", "2026-02-01T00:00:00Z")})
			if got := advScalar(t, pool, `SELECT v FROM app.jlww WHERE k IS NOT NULL AND jsonb_typeof(k) = 'null'`); got != "incoming" {
				t.Fatalf("v after newer incoming = %s, want incoming", got)
			}
			if got := advScalar(t, pool, `SELECT count(*)::text FROM hs_conflict_log
				WHERE table_name = 'app.jlww' AND decision = 'incoming_won' AND jsonb_typeof(pk->'k') = 'null'`); got != "1" {
				t.Fatalf("incoming_won conflict rows = %s, want 1", got)
			}
			if got := advScalar(t, pool, `SELECT count(*)::text FROM hs_outbox
				WHERE table_name = 'app.jlww' AND origin = 'store1' AND op = 'U'
				  AND jsonb_typeof(pk->'k') = 'null' AND jsonb_typeof(row_data->'k') = 'null'`); got != "1" {
				t.Fatalf("relayed incoming-winner rows = %s, want 1", got)
			}

			advMustApply(t, a, batchRow{origin: "store1", table: "app.jlww", op: "U",
				pk: `{"k":null}`, row: row("stale", "2025-01-01T00:00:00Z")})
			if got := advScalar(t, pool, `SELECT v FROM app.jlww WHERE k IS NOT NULL AND jsonb_typeof(k) = 'null'`); got != "incoming" {
				t.Fatalf("v after older incoming = %s, want incoming", got)
			}
			if got := advScalar(t, pool, `SELECT count(*)::text FROM hs_conflict_log
				WHERE table_name = 'app.jlww' AND decision = 'local_won' AND jsonb_typeof(pk->'k') = 'null'`); got != "1" {
				t.Fatalf("local_won conflict rows = %s, want 1", got)
			}
			if got := advScalar(t, pool, `SELECT count(*)::text FROM hs_outbox
				WHERE table_name = 'app.jlww' AND origin = 'hub' AND op = 'U'
				  AND row_data->>'v' = 'incoming' AND jsonb_typeof(row_data->'k') = 'null'`); got != "1" {
				t.Fatalf("relayed hub-winner rows = %s, want 1", got)
			}
		})
	}
}
