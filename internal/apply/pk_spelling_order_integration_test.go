//go:build integration

package apply_test

import "testing"

// The winner between two spellings of one int key must be the later change
// whichever spelling sorts first in jsonb order.
func TestAdvIntPK_SpellingOrderDoesNotPickTheWinner(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.ip (id int PRIMARY KEY, v text)`)
			registerTable(t, pool, "app.ip", "trading", "id")
			mustExec(t, pool, `INSERT INTO app.ip VALUES (1, 'old')`)
			a := advApplier(t, pool, p.force)
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, table: "app.ip", op: "U", pk: `{"id":"1"}`, row: `{"id":1,"v":"first"}`},
				batchRow{c: 2, seq: 1, table: "app.ip", op: "U", pk: `{"id":1}`, row: `{"id":1,"v":"last"}`},
			)
			if got := advScalar(t, pool, `SELECT count(*)||':'||min(v) FROM app.ip`); got != "1:last" {
				t.Fatalf("rows after two spellings = %s, want 1:last", got)
			}
		})
	}
}

// An insert followed by a delete that spells the key differently must leave
// no row.
func TestAdvIntPK_DeleteWithOtherSpellingDoesNotResurrect(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.ip (id int PRIMARY KEY, v text)`)
			registerTable(t, pool, "app.ip", "trading", "id")
			a := advApplier(t, pool, p.force)
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, table: "app.ip", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"x"}`},
				batchRow{c: 2, seq: 1, table: "app.ip", op: "D", pk: `{"id":"1"}`, row: `{"id":1,"v":"x"}`},
			)
			if got := advScalar(t, pool, `SELECT count(*) FROM app.ip`); got != "0" {
				t.Fatalf("rows after insert then delete = %s, want 0", got)
			}
		})
	}
}
