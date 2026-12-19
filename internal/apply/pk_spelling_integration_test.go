//go:build integration

package apply_test

import "testing"

// Two staged changes for one int key whose jsonb spells it differently
// ({"id":1} and {"id":"1"}) must collapse to the later one on both paths.
func TestAdvIntPK_JSONSpellingsCollapseToTheLastChange(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.ip (id int PRIMARY KEY, v text)`)
			registerTable(t, pool, "app.ip", "trading", "id")
			mustExec(t, pool, `INSERT INTO app.ip VALUES (1, 'old')`)
			a := advApplier(t, pool, p.force)
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, table: "app.ip", op: "U", pk: `{"id":1}`, row: `{"id":1,"v":"first"}`},
				batchRow{c: 2, seq: 1, table: "app.ip", op: "U", pk: `{"id":"1"}`, row: `{"id":1,"v":"last"}`},
			)
			if got := advScalar(t, pool, `SELECT count(*)||':'||min(v) FROM app.ip`); got != "1:last" {
				t.Fatalf("rows after two spellings = %s, want 1:last", got)
			}
		})
	}
}
