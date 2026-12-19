//go:build integration

package apply_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
)

// createNDCollation creates a case-insensitive non-deterministic ICU collation
// in schema app. Skips only when this PostgreSQL build lacks ICU support.
func createNDCollation(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`CREATE COLLATION app.nd_ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)`)
	if err != nil {
		msg := strings.ToLower(err.Error())
		if strings.Contains(msg, "not supported") || strings.Contains(msg, "without icu") || strings.Contains(msg, "icu is not supported") {
			t.Skipf("PostgreSQL build lacks ICU support: %v", err)
		}
		t.Fatalf("create non-deterministic ICU collation: %v", err)
	}
}

func TestAdvNonCanonicalPK_SameBatch(t *testing.T) {
	type pkCase struct {
		name      string
		ddl       string
		table     string
		pkCol     string
		needICU   bool
		pkA       string
		pkB       string
		rowInsert string
		rowUpdate string
		rowDelete string
		wantVal   string
	}

	cases := []pkCase{
		{
			name:      "numeric_json_number",
			ddl:       `CREATE TABLE app.nc_num (k numeric PRIMARY KEY, v text)`,
			table:     "app.nc_num",
			pkCol:     "k",
			pkA:       `{"k":1.0}`,
			pkB:       `{"k":1.00}`,
			rowInsert: `{"k":1.0,"v":"a"}`,
			rowUpdate: `{"k":1.00,"v":"b"}`,
			rowDelete: `{"k":1.00,"v":"a"}`,
			wantVal:   "b",
		},
		{
			name:      "numeric_json_string",
			ddl:       `CREATE TABLE app.nc_nums (k numeric PRIMARY KEY, v text)`,
			table:     "app.nc_nums",
			pkCol:     "k",
			pkA:       `{"k":"1.0"}`,
			pkB:       `{"k":"1.00"}`,
			rowInsert: `{"k":"1.0","v":"a"}`,
			rowUpdate: `{"k":"1.00","v":"b"}`,
			rowDelete: `{"k":"1.00","v":"a"}`,
			wantVal:   "b",
		},
		{
			name:      "interval_postgres_vs_iso8601",
			ddl:       `CREATE TABLE app.nc_iv (k interval PRIMARY KEY, v text)`,
			table:     "app.nc_iv",
			pkCol:     "k",
			pkA:       `{"k":"1 day"}`,
			pkB:       `{"k":"P1D"}`,
			rowInsert: `{"k":"1 day","v":"a"}`,
			rowUpdate: `{"k":"P1D","v":"b"}`,
			rowDelete: `{"k":"P1D","v":"a"}`,
			wantVal:   "b",
		},
		{
			name:      "bytea_hex_vs_escape",
			ddl:       `CREATE TABLE app.nc_ba (k bytea PRIMARY KEY, v text)`,
			table:     "app.nc_ba",
			pkCol:     "k",
			pkA:       `{"k":"\\x6162"}`,
			pkB:       `{"k":"ab"}`,
			rowInsert: `{"k":"\\x6162","v":"a"}`,
			rowUpdate: `{"k":"ab","v":"b"}`,
			rowDelete: `{"k":"ab","v":"a"}`,
			wantVal:   "b",
		},
		{
			name:      "numrange",
			ddl:       `CREATE TABLE app.nc_nr (k numrange PRIMARY KEY, v text)`,
			table:     "app.nc_nr",
			pkCol:     "k",
			pkA:       `{"k":"[1.0,2.0)"}`,
			pkB:       `{"k":"[1.00,2.00)"}`,
			rowInsert: `{"k":"[1.0,2.0)","v":"a"}`,
			rowUpdate: `{"k":"[1.00,2.00)","v":"b"}`,
			rowDelete: `{"k":"[1.00,2.00)","v":"a"}`,
			wantVal:   "b",
		},
		{
			name:      "numeric_array",
			ddl:       `CREATE TABLE app.nc_narr (k numeric[] PRIMARY KEY, v text)`,
			table:     "app.nc_narr",
			pkCol:     "k",
			pkA:       `{"k":[1.0,2.0]}`,
			pkB:       `{"k":[1.00,2.00]}`,
			rowInsert: `{"k":[1.0,2.0],"v":"a"}`,
			rowUpdate: `{"k":[1.00,2.00],"v":"b"}`,
			rowDelete: `{"k":[1.00,2.00],"v":"a"}`,
			wantVal:   "b",
		},
		{
			name:      "numeric_array_text_spelling",
			ddl:       `CREATE TABLE app.nc_narrs (k numeric[] PRIMARY KEY, v text)`,
			table:     "app.nc_narrs",
			pkCol:     "k",
			pkA:       `{"k":"{1.0,2.0}"}`,
			pkB:       `{"k":"{1.00,2.00}"}`,
			rowInsert: `{"k":"{1.0,2.0}","v":"a"}`,
			rowUpdate: `{"k":"{1.00,2.00}","v":"b"}`,
			rowDelete: `{"k":"{1.00,2.00}","v":"a"}`,
			wantVal:   "b",
		},
		{
			name:      "timestamptz_array",
			ddl:       `CREATE TABLE app.nc_tarr (k timestamptz[] PRIMARY KEY, v text)`,
			table:     "app.nc_tarr",
			pkCol:     "k",
			pkA:       `{"k":["2026-01-01T00:00:00+00:00"]}`,
			pkB:       `{"k":["2026-01-01T01:00:00+01:00"]}`,
			rowInsert: `{"k":["2026-01-01T00:00:00+00:00"],"v":"a"}`,
			rowUpdate: `{"k":["2026-01-01T01:00:00+01:00"],"v":"b"}`,
			rowDelete: `{"k":["2026-01-01T01:00:00+01:00"],"v":"a"}`,
			wantVal:   "b",
		},
		{
			name:      "nondeterministic_icu_collation",
			ddl:       `CREATE TABLE app.nc_nd (k text COLLATE app.nd_ci PRIMARY KEY, v text)`,
			table:     "app.nc_nd",
			pkCol:     "k",
			needICU:   true,
			pkA:       `{"k":"abc"}`,
			pkB:       `{"k":"ABC"}`,
			rowInsert: `{"k":"abc","v":"a"}`,
			rowUpdate: `{"k":"ABC","v":"b"}`,
			rowDelete: `{"k":"ABC","v":"a"}`,
			wantVal:   "b",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, p := range advPaths {
				t.Run(p.name, func(t *testing.T) {
					t.Run("insert_update", func(t *testing.T) {
						pool := setupDB(t)
						if tc.needICU {
							createNDCollation(t, pool)
						}
						mustExec(t, pool, tc.ddl)
						registerTable(t, pool, tc.table, "trading", tc.pkCol)
						a := advApplier(t, pool, p.force)
						advMustApply(t, a,
							batchRow{c: 1, seq: 1, table: tc.table, op: "I", pk: tc.pkA, row: tc.rowInsert},
							batchRow{c: 2, seq: 1, table: tc.table, op: "U", pk: tc.pkB, row: tc.rowUpdate},
						)
						if got := advScalar(t, pool, `SELECT count(*)||':'||min(v) FROM `+tc.table); got != "1:"+tc.wantVal {
							t.Fatalf("rows after insert+update = %s, want 1:%s", got, tc.wantVal)
						}
					})
					t.Run("insert_delete", func(t *testing.T) {
						pool := setupDB(t)
						if tc.needICU {
							createNDCollation(t, pool)
						}
						mustExec(t, pool, tc.ddl)
						registerTable(t, pool, tc.table, "trading", tc.pkCol)
						a := advApplier(t, pool, p.force)
						advMustApply(t, a,
							batchRow{c: 1, seq: 1, table: tc.table, op: "I", pk: tc.pkA, row: tc.rowInsert},
							batchRow{c: 2, seq: 1, table: tc.table, op: "D", pk: tc.pkB, row: tc.rowDelete},
						)
						if got := mustCount(t, pool, `SELECT count(*) FROM `+tc.table); got != 0 {
							t.Fatalf("rows after insert+delete = %d, want 0 (silent row resurrection)", got)
						}
					})
				})
			}
		})
	}
}

func TestAdvNonCanonicalPK_RelayCollapsesSpellings(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.nc_rel (k interval PRIMARY KEY, v text)`)
			registerTable(t, pool, "app.nc_rel", "trading", "k")
			addRelayRoute(t, pool, "app.nc_rel")
			addStoreToHubRoute(t, pool, "app.nc_rel")
			a := newApplier(t, pool, func(o *apply.Options) {
				o.Relay = true
				o.ForceSequential = p.force
			})
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, origin: "store1", table: "app.nc_rel", op: "I", pk: `{"k":"1 day"}`, row: `{"k":"1 day","v":"a"}`},
				batchRow{c: 2, seq: 1, origin: "store1", table: "app.nc_rel", op: "U", pk: `{"k":"P1D"}`, row: `{"k":"P1D","v":"b"}`},
			)
			if got := advScalar(t, pool, `SELECT count(*)||':'||min(op)||':'||min(row_data->>'v') FROM hs_outbox`); got != "1:U:b" {
				t.Fatalf("relayed rows = %s, want one collapsed update (1:U:b)", got)
			}
		})
	}
}
