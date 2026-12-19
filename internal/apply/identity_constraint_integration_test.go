//go:build integration

package apply_test

import "testing"

// A non-key GENERATED ALWAYS AS IDENTITY column is not updated for an existing
// row, but the sequential INSERT ... ON CONFLICT still checks NOT NULL and
// CHECK on the proposed row. The fast path must refuse the same change.
func TestAdvIdentityColumn_ConstraintsAgreeOnBothPaths(t *testing.T) {
	for _, tc := range []struct{ name, row string }{
		{"null", `{"id":1,"seq":null,"v":"new"}`},
		{"check", `{"id":1,"seq":-1,"v":"new"}`},
	} {
		got := map[string]string{}
		for _, p := range advPaths {
			t.Run(tc.name+"/"+p.name, func(t *testing.T) {
				pool := setupDB(t)
				mustExec(t, pool, `CREATE TABLE app.idn (id int PRIMARY KEY, seq bigint GENERATED ALWAYS AS IDENTITY CHECK (seq > 0), v text)`)
				registerTable(t, pool, "app.idn", "trading", "id")
				mustExec(t, pool, `INSERT INTO app.idn (id, v) VALUES (1, 'old')`)
				a := advApplier(t, pool, p.force)
				_, err := advApply(t, a,
					batchRow{c: 1, seq: 1, table: "app.idn", op: "U", pk: `{"id":1}`, row: tc.row},
				)
				got[p.name] = advScalar(t, pool, `SELECT v FROM app.idn WHERE id = 1`)
				if err != nil {
					got[p.name] += "|err"
				}
			})
		}
		if got["fast"] != got["sequential"] {
			t.Fatalf("%s: fast = %q, sequential = %q: the paths disagree", tc.name, got["fast"], got["sequential"])
		}
	}
}
