//go:build integration

package apply_test

import "testing"

// An unbounded bpchar key compares 'a' = 'a ' but jsonb text keeps both
// spellings. Two staged updates for one existing row, spelled differently, must
// collapse to the later one on both paths; the fast path's UPDATE ... FROM must
// not pick an arbitrary one of them.
func TestAdvBpcharPK_SpellingsCollapseToTheLastChange(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.bp (k bpchar PRIMARY KEY, v text)`)
			registerTable(t, pool, "app.bp", "trading", "k")
			mustExec(t, pool, `INSERT INTO app.bp VALUES ('a', 'old')`)
			a := advApplier(t, pool, p.force)
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, table: "app.bp", op: "U", pk: `{"k":"a"}`, row: `{"k":"a","v":"first"}`},
				batchRow{c: 2, seq: 1, table: "app.bp", op: "U", pk: `{"k":"a "}`, row: `{"k":"a ","v":"last"}`},
			)
			if got := advScalar(t, pool, `SELECT count(*)||':'||min(v) FROM app.bp`); got != "1:last" {
				t.Fatalf("rows after two spellings = %s, want 1:last", got)
			}
		})
	}
}
