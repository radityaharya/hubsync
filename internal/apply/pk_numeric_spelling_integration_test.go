//go:build integration

package apply_test

import "testing"

// Keys that compare equal in Postgres but are spelled differently in the wire
// JSON must collapse to the later change on both paths, like the bpchar case.
func TestAdvNumericPK_SpellingsCollapseToTheLastChange(t *testing.T) {
	cases := []struct {
		name, typ, seed, first, second string
	}{
		{"numeric trailing zeros", "numeric", "1", `1.0`, `1.00`},
		{"float8 negative zero", "float8", "0", `0`, `-0`},
		{"float8 exponent", "float8", "100", `100`, `1e2`},
	}
	for _, p := range advPaths {
		for _, c := range cases {
			t.Run(p.name+"/"+c.name, func(t *testing.T) {
				pool := setupDB(t)
				mustExec(t, pool, `CREATE TABLE app.np (k `+c.typ+` PRIMARY KEY, v text)`)
				registerTable(t, pool, "app.np", "trading", "k")
				mustExec(t, pool, `INSERT INTO app.np VALUES (`+c.seed+`, 'old')`)
				a := advApplier(t, pool, p.force)
				advMustApply(t, a,
					batchRow{c: 1, seq: 1, table: "app.np", op: "U", pk: `{"k":` + c.first + `}`, row: `{"k":` + c.first + `,"v":"first"}`},
					batchRow{c: 2, seq: 1, table: "app.np", op: "U", pk: `{"k":` + c.second + `}`, row: `{"k":` + c.second + `,"v":"last"}`},
				)
				if got := advScalar(t, pool, `SELECT count(*)||':'||min(v) FROM app.np`); got != "1:last" {
					t.Fatalf("rows after two spellings = %s, want 1:last", got)
				}
			})
		}
	}
}

// NaN and the infinities travel as JSON strings; two staged updates for the
// same special key must still end as one row holding the last value.
func TestAdvFloatSpecialPK_CollapseToTheLastChange(t *testing.T) {
	for _, p := range advPaths {
		for _, k := range []string{"NaN", "Infinity", "-Infinity"} {
			t.Run(p.name+"/"+k, func(t *testing.T) {
				pool := setupDB(t)
				mustExec(t, pool, `CREATE TABLE app.fp (k float8 PRIMARY KEY, v text)`)
				registerTable(t, pool, "app.fp", "trading", "k")
				mustExec(t, pool, `INSERT INTO app.fp VALUES ('`+k+`', 'old')`)
				a := advApplier(t, pool, p.force)
				advMustApply(t, a,
					batchRow{c: 1, seq: 1, table: "app.fp", op: "U", pk: `{"k":"` + k + `"}`, row: `{"k":"` + k + `","v":"first"}`},
					batchRow{c: 2, seq: 1, table: "app.fp", op: "U", pk: `{"k":"` + k + `"}`, row: `{"k":"` + k + `","v":"last"}`},
				)
				if got := advScalar(t, pool, `SELECT count(*)||':'||min(v) FROM app.fp`); got != "1:last" {
					t.Fatalf("rows = %s, want 1:last", got)
				}
			})
		}
	}
}
