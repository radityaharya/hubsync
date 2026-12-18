//go:build integration

package apply_test

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
)

// A relayed LWW row is the hub's post-apply row. It must carry the same value
// fidelity as a row capture writes (hs_fx_merge, D-037.3): float -0, a JSON null
// in a jsonb column and an XML declaration survive the hop to the other stores.
// Non-LWW relay copies the staged row verbatim and always did.

func setupRelayFidelityDB(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	p := setupDB(t)
	mustExec(t, p, `CREATE TABLE app.lwwfx (
		id text PRIMARY KEY, j jsonb, f8 float8, x xml,
		updated_at timestamptz NOT NULL, updated_by text NOT NULL)`)
	registerTable(t, p, "app.lwwfx", "trading", "id")
	mustExec(t, p, `INSERT INTO hs_route (table_name, from_group, to_group, lww) VALUES ('app.lwwfx', 'store', 'hub', true)`)
	mustExec(t, p, `INSERT INTO hs_route (table_name, from_group, to_group, lww) VALUES ('app.lwwfx', 'store', 'store', true)`)
	return p, fidelityKey(t, p)
}

func fxRow(id string, f8 string, at, by, marker string) string {
	return fmt.Sprintf(`{"id":%q,"j":null,"f8":%s,"x":"<?xml version=\"1.0\"?><r/>","updated_at":%q,"updated_by":%q,%s}`,
		id, f8, at, by, marker)
}

func TestApply_RelayLWWKeepsValueFidelity_IncomingWins(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool, key := setupRelayFidelityDB(t)
			marker := strconv.Quote(key) + `:{"j":"null"}`
			a := newApplier(t, pool, func(o *apply.Options) {
				o.Relay = true
				o.ForceSequential = p.force
			})
			advMustApply(t, a, batchRow{c: 1, seq: 1, origin: "store1", table: "app.lwwfx", op: "I",
				pk: `{"id":"a"}`, row: fxRow("a", `"-0"`, "2026-02-01T00:00:00Z", "store1", marker)})

			if got := advScalar(t, pool, `SELECT count(*) FROM hs_outbox WHERE origin = 'store1'`); got != "1" {
				t.Fatalf("relayed rows with the original origin = %s, want 1", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox o
				WHERE o.row_data = (SELECT hs_fx_merge(t, to_jsonb(t)) FROM app.lwwfx t WHERE t.id = 'a')`); got != 1 {
				t.Fatalf("relayed row_data differs from what capture would write for the applied row")
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE row_data ? hs_fx_key() AND row_data->>'f8' = '-0'`); got != 1 {
				t.Fatalf("relayed row lost the -0 or the jsonb-null marker")
			}
		})
	}
}

func TestApply_RelayLWWKeepsValueFidelity_HubWinnerRelayedBack(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool, key := setupRelayFidelityDB(t)
			mustExec(t, pool, `INSERT INTO app.lwwfx (id, j, f8, x, updated_at, updated_by)
				VALUES ('b', 'null'::jsonb, '-0'::float8, '<?xml version="1.0"?><r/>'::xml, '2026-03-01T00:00:00Z', 'hub')`)
			marker := strconv.Quote(key) + `:{"j":"null"}`
			a := newApplier(t, pool, func(o *apply.Options) {
				o.Relay = true
				o.ForceSequential = p.force
			})
			advMustApply(t, a, batchRow{c: 1, seq: 1, origin: "store1", table: "app.lwwfx", op: "U",
				pk: `{"id":"b"}`, row: fxRow("b", `1`, "2026-01-01T00:00:00Z", "store1", marker)})

			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE origin = 'hub'`); got != 1 {
				t.Fatalf("hub winner relayed rows = %d, want 1", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox o
				WHERE o.row_data = (SELECT hs_fx_merge(t, to_jsonb(t)) FROM app.lwwfx t WHERE t.id = 'b')`); got != 1 {
				t.Fatalf("relayed hub winner differs from what capture would write for the hub row")
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE row_data ? hs_fx_key() AND row_data->>'f8' = '-0'`); got != 1 {
				t.Fatalf("relayed hub winner lost the -0 or the jsonb-null marker")
			}
		})
	}
}
