//go:build integration

package apply_test

import "testing"

// Grouping by the decoded key must not evaluate the other columns' domains: the
// key object carries only the key columns, so a NOT NULL domain on a non-key
// column would reject every insert of that table.
func TestAdvDomainNotNull_NonKeyColumnDoesNotBreakApply(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE DOMAIN app.nonempty AS text NOT NULL CHECK (length(VALUE) > 0)`)
			mustExec(t, pool, `CREATE TABLE app.dn (id int PRIMARY KEY, label app.nonempty)`)
			registerTable(t, pool, "app.dn", "trading", "id")
			a := advApplier(t, pool, p.force)
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, table: "app.dn", op: "I", pk: `{"id":1}`, row: `{"id":1,"label":"ok"}`},
				batchRow{c: 2, seq: 1, table: "app.dn", op: "U", pk: `{"id":1}`, row: `{"id":1,"label":"two"}`},
			)
			advMustApply(t, a,
				batchRow{c: 3, seq: 1, table: "app.dn", op: "I", pk: `{"id":2}`, row: `{"id":2,"label":"x"}`},
			)
			advMustApply(t, a,
				batchRow{c: 4, seq: 1, table: "app.dn", op: "D", pk: `{"id":2}`, row: `{"id":2,"label":"x"}`},
			)
			if got := advScalar(t, pool, `SELECT label::text FROM app.dn WHERE id = 1`); got != "two" {
				t.Fatalf("label = %q, want two", got)
			}
			if got := advScalar(t, pool, `SELECT count(*)::text FROM app.dn`); got != "1" {
				t.Fatalf("rows = %s, want 1", got)
			}
		})
	}
}
