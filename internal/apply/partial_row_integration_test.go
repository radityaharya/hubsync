//go:build integration

package apply_test

import "testing"

// A change that omits a NOT NULL column without a default must give the same
// outcome on both paths. The fast path updates existing rows, so it must not
// accept a row that the sequential INSERT ... ON CONFLICT refuses.
func TestAdvPartialRow_MissingNotNullColumnAgreesOnBothPaths(t *testing.T) {
	got := map[string]string{}
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.pn (id int PRIMARY KEY, v text NOT NULL, w text)`)
			registerTable(t, pool, "app.pn", "trading", "id")
			mustExec(t, pool, `INSERT INTO app.pn VALUES (1, 'old', 'x')`)
			a := advApplier(t, pool, p.force)
			res, err := advApply(t, a,
				batchRow{c: 1, seq: 1, table: "app.pn", op: "U", pk: `{"id":1}`, row: `{"id":1,"w":"y"}`},
			)
			got[p.name] = string(res) + "|" + advScalar(t, pool, `SELECT coalesce(w,'-') FROM app.pn WHERE id = 1`)
			if err != nil {
				got[p.name] += "|err"
			}
			t.Logf("%s: res=%q err=%v row w=%s", p.name, res, err, got[p.name])
		})
	}
	if got["fast"] != got["sequential"] {
		t.Fatalf("fast = %q, sequential = %q: the paths disagree", got["fast"], got["sequential"])
	}
}
