//go:build integration

package capture_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/capture"
	"hubsync/internal/testutil"
)

// installCaptureScript installs the generator output for tbl directly without
// going through hs_table or the catalog. Tests use it with JSONCompare set to
// reproduce the pre-F-003 generator (the JSONB comparison) on a twin table.
func installCaptureScript(t testing.TB, pool *pgxpool.Pool, tbl capture.Table) {
	t.Helper()
	script, err := capture.Install(tbl)
	if err != nil {
		t.Fatalf("capture.Install(%s): %v", tbl.Name, err)
	}
	ctx := context.Background()
	for i, fn := range script.Functions {
		if _, err := pool.Exec(ctx, fn); err != nil {
			t.Fatalf("create function %d on %s: %v", i+1, tbl.Name, err)
		}
	}
	for i, trig := range script.Triggers {
		if _, err := pool.Exec(ctx, trig); err != nil {
			t.Fatalf("create trigger %d on %s: %v", i+1, tbl.Name, err)
		}
	}
	if _, err := pool.Exec(ctx, script.NoTruncate); err != nil {
		t.Fatalf("create no_truncate on %s: %v", tbl.Name, err)
	}
}

// statementFunctionDef returns pg_get_functiondef of the generated function
// hs_cap_<table>_<suffix>.
func statementFunctionDef(t testing.TB, pool *pgxpool.Pool, schema, table, suffix string) string {
	t.Helper()
	name := capture.FunctionName(capture.Table{Schema: schema, Name: table}, suffix)
	var def string
	if err := pool.QueryRow(context.Background(), `
		SELECT pg_get_functiondef(p.oid)
		  FROM pg_proc p
		  JOIN pg_namespace n ON n.oid = p.pronamespace
		 WHERE n.nspname = $1 AND p.proname = $2`, schema, name).Scan(&def); err != nil {
		t.Fatalf("read function %s.%s: %v", schema, name, err)
	}
	return def
}

// The two UPDATE filters the statement-mode generator chooses between.
const (
	rowCompareFilter   = "ROW(hs__n.*) IS DISTINCT FROM ROW(hs__o.*)"
	jsonbCompareFilter = "hs__j.hs__j0 IS DISTINCT FROM to_jsonb(hs__o.*)"
)

func assertFunctionUsesRowCompare(t testing.TB, pool *pgxpool.Pool, schema, table string) {
	t.Helper()
	def := statementFunctionDef(t, pool, schema, table, "upd")
	// Generator aliases are hs__n / hs__o (D-037.2) and the filter also ORs in
	// the fidelity marker (D-037.3); the decision under test is row compare.
	if !strings.Contains(def, rowCompareFilter) {
		t.Errorf("%s.%s UPDATE function does not use the row comparison %q:\n%s", schema, table, rowCompareFilter, def)
	}
	if strings.Contains(def, jsonbCompareFilter) {
		t.Errorf("%s.%s UPDATE function still uses the to_jsonb filter:\n%s", schema, table, def)
	}
}

func assertFunctionUsesJSONBCompare(t testing.TB, pool *pgxpool.Pool, schema, table string) {
	t.Helper()
	def := statementFunctionDef(t, pool, schema, table, "upd")
	if !strings.Contains(def, jsonbCompareFilter) {
		t.Errorf("%s.%s UPDATE function does not fall back to the to_jsonb filter %q:\n%s", schema, table, jsonbCompareFilter, def)
	}
	if strings.Contains(def, rowCompareFilter) {
		t.Errorf("%s.%s UPDATE function uses the row comparison:\n%s", schema, table, def)
	}
}

func assertStatementFunctionsDisableJIT(t testing.TB, pool *pgxpool.Pool, schema, table string) {
	t.Helper()
	for _, suffix := range []string{"ins", "upd", "del"} {
		def := statementFunctionDef(t, pool, schema, table, suffix)
		if !strings.Contains(def, "SET jit TO 'off'") && !strings.Contains(def, "SET jit = off") {
			t.Errorf("%s.%s %s function lacks SET jit = off:\n%s", schema, table, suffix, def)
		}
		if !strings.Contains(def, "SET standard_conforming_strings TO 'on'") && !strings.Contains(def, "SET standard_conforming_strings = on") {
			t.Errorf("%s.%s %s function lacks SET standard_conforming_strings = on:\n%s", schema, table, suffix, def)
		}
	}
}

func statementTableDDL(table string, extra string) string {
	return fmt.Sprintf(`CREATE TABLE %s (id int PRIMARY KEY, %s)`, table, extra)
}

// TestTCAP4_StatementRowCompareFallbackDecision checks the catalog decision:
// ordinary columns use the row comparison, a json/xml/point column (or an
// array of one) keeps the JSONB comparison, and an update that changes
// nothing writes no outbox row in either case.
func TestTCAP4_StatementRowCompareFallbackDecision(t *testing.T) {
	pool := testutil.NewMigratedDB(t, testNodeID)

	t.Run("ordinary table uses row comparison", func(t *testing.T) {
		table := "public.stmt_safe"
		createSyncedTable(t, pool, table, tradingChannel, "statement",
			statementTableDDL(table, `a int, b bigint, c numeric(10,2), d text, e varchar(16), f bool, g date, h timestamptz, r int4range`), "id")
		assertFunctionUsesRowCompare(t, pool, "public", "stmt_safe")
		assertStatementFunctionsDisableJIT(t, pool, "public", "stmt_safe")

		mustExec(t, pool, `INSERT INTO public.stmt_safe (id, a, b, c, d, e, f, g, h, r)
			VALUES (1, 10, 20, 30.50, 'x', 'y', true, '2026-01-01', '2026-01-01 00:00:00+00', '[1,3)')`)
		clearCapture(t, pool)
		mustExec(t, pool, `UPDATE public.stmt_safe SET a = 10, b = 20, c = 30.50, d = 'x', e = 'y', f = true,
			g = '2026-01-01', h = '2026-01-01 00:00:00+00', r = '[1,3)' WHERE id = 1`)
		if got := captureOutboxRows(t, pool, table); len(got) != 0 {
			t.Fatalf("no-op update wrote %d outbox rows, want 0: %+v", len(got), got)
		}
		mustExec(t, pool, `UPDATE public.stmt_safe SET a = 11 WHERE id = 1`)
		if got := captureOutboxRows(t, pool, table); len(got) != 1 {
			t.Fatalf("changed update wrote %d outbox rows, want 1: %+v", len(got), got)
		}
		mustExec(t, pool, `UPDATE public.stmt_safe SET r = '[2,4)' WHERE id = 1`)
		if got := captureOutboxRows(t, pool, table); len(got) != 2 {
			t.Fatalf("range change wrote %d total outbox rows, want 2: %+v", len(got), got)
		}
	})

	unsafe := []struct {
		name   string
		column string
		oldVal string
		newVal string
	}{
		{name: "json column", column: "payload json", oldVal: `'{"a":1}'::json`, newVal: `'{"a":2}'::json`},
		{name: "xml column", column: "payload xml", oldVal: `'<a/>'::xml`, newVal: `'<b/>'::xml`},
		{name: "point column", column: "payload point", oldVal: `'(1,2)'::point`, newVal: `'(1,3)'::point`},
		{name: "json array column", column: "payload json[]", oldVal: `ARRAY['{"a":1}'::json]`, newVal: `ARRAY['{"a":2}'::json]`},
	}
	for _, tc := range unsafe {
		t.Run(tc.name+" falls back to JSONB comparison", func(t *testing.T) {
			schema, table, err := parseTableTestName("public.stmt_" + strings.NewReplacer(" ", "_").Replace(tc.name))
			if err != nil {
				t.Fatal(err)
			}
			full := schema + "." + table
			createSyncedTable(t, pool, full, tradingChannel, "statement",
				statementTableDDL(full, `a int, `+tc.column), "id")
			assertFunctionUsesJSONBCompare(t, pool, schema, table)
			assertStatementFunctionsDisableJIT(t, pool, schema, table)

			mustExec(t, pool, fmt.Sprintf(`INSERT INTO %s (id, a, payload) VALUES (1, 10, %s)`, full, tc.oldVal))
			clearCapture(t, pool)
			mustExec(t, pool, fmt.Sprintf(`UPDATE %s SET a = 10, payload = %s WHERE id = 1`, full, tc.oldVal))
			if got := captureOutboxRows(t, pool, full); len(got) != 0 {
				t.Fatalf("no-op update wrote %d outbox rows, want 0: %+v", len(got), got)
			}
			// Changing the plain column also runs through the fallback filter.
			mustExec(t, pool, fmt.Sprintf(`UPDATE %s SET a = 11 WHERE id = 1`, full))
			if got := captureOutboxRows(t, pool, full); len(got) != 1 {
				t.Fatalf("change to plain column wrote %d outbox rows, want 1", len(got))
			}
			clearCapture(t, pool)
			mustExec(t, pool, fmt.Sprintf(`UPDATE %s SET payload = %s WHERE id = 1`, full, tc.newVal))
			if got := captureOutboxRows(t, pool, full); len(got) != 1 {
				t.Fatalf("change to payload wrote %d outbox rows, want 1", len(got))
			}
		})
	}
}

func parseTableTestName(qualified string) (schema, table string, err error) {
	schema, table, ok := strings.Cut(qualified, ".")
	if !ok || schema == "" || table == "" {
		return "", "", fmt.Errorf("table %q is not schema.table", qualified)
	}
	return schema, table, nil
}

// normalisedTwinRows maps twin tables to one logical table name, clears the
// origin and canonicalises pk and row_data, so two twins with different table
// names can be compared on count, op, pk and row_data.
func normalisedTwinRows(t testing.TB, pool *pgxpool.Pool, table string) []outboxRow {
	t.Helper()
	rows := captureOutboxRows(t, pool, table)
	out := make([]outboxRow, len(rows))
	for i, r := range rows {
		r.TableName = "public.twin"
		r.Origin = ""
		out[i] = r
	}
	return canonicalOutboxRows(t, out)
}

// seedTwinRows inserts id=1 with column set to oldExpr into both twins, clears
// capture, updates the column to newExpr on both, and returns the outbox rows.
func seedTwinRows(t *testing.T, pool *pgxpool.Pool, oldTable, newTable, column, oldExpr, newExpr string) (oldRows, newRows []outboxRow) {
	t.Helper()
	for _, table := range []string{oldTable, newTable} {
		mustExec(t, pool, fmt.Sprintf(`DELETE FROM %s`, table))
		mustExec(t, pool, fmt.Sprintf(`INSERT INTO %s (id, %s) VALUES (1, %s)`, table, column, oldExpr))
	}
	clearCapture(t, pool)
	for _, table := range []string{oldTable, newTable} {
		mustExec(t, pool, fmt.Sprintf(`UPDATE %s SET %s = %s WHERE id = 1`, table, column, newExpr))
	}
	return normalisedTwinRows(t, pool, oldTable), normalisedTwinRows(t, pool, newTable)
}

type updatePair struct {
	name         string
	column       string
	oldExpr      string
	newExpr      string
	wantCaptured int
	note         string
}

// TestTCAP7_StatementRowCompareEquivalence checks that the new row comparison
// captures the same outbox rows as the old to_jsonb comparison over a table
// of many column types and seeded edge pairs, plus a seeded random property
// loop.
func TestTCAP7_StatementRowCompareEquivalence(t *testing.T) {
	pool := testutil.NewMigratedDB(t, testNodeID)

	mustExec(t, pool, `CREATE DOMAIN public.hs_test_int AS int`)
	mustExec(t, pool, `CREATE TYPE public.hs_test_mood AS ENUM ('ok', 'bad')`)
	cols := `c_int int, c_bigint bigint, c_num102 numeric(10,2), c_num numeric, c_f8 float8,
		c_text text, c_varchar varchar(32), c_bool bool, c_date date,
		c_tstz timestamptz, c_ts timestamp, c_jsonb jsonb, c_int_arr int[],
		c_text_arr text[], c_uuid uuid, c_bytea bytea,
		c_dom public.hs_test_int, c_enum public.hs_test_mood`
	oldTable, newTable := "public.twin_old", "public.twin_new"
	createSyncedTable(t, pool, newTable, tradingChannel, "statement",
		statementTableDDL(newTable, cols), "id")
	mustExec(t, pool, statementTableDDL(oldTable, cols))
	installCaptureScript(t, pool, capture.Table{
		Schema: "public", Name: "twin_old", Channel: tradingChannel,
		PKCols: []string{"id"}, Mode: "statement", JSONCompare: true,
	})
	assertFunctionUsesRowCompare(t, pool, "public", "twin_new")
	assertFunctionUsesJSONBCompare(t, pool, "public", "twin_old")
	assertStatementFunctionsDisableJIT(t, pool, "public", "twin_new")
	assertStatementFunctionsDisableJIT(t, pool, "public", "twin_old")

	// Observed edge behaviour on PostgreSQL 18 (to_jsonb comparison and row
	// comparison agree in every case):
	//   numeric 1.0 -> 1.00 / 1: equal under both numeric equality and JSONB
	//     numeric equality; neither comparison captures (wantCaptured 0),
	//     although the numeric display scale differs.
	//   numeric NaN -> NaN and float8 NaN -> NaN: NaN equals NaN in
	//     PostgreSQL and in JSONB; neither captures.
	//   float8 0 -> -0: SQL equality and to_jsonb both treat them equal, but
	//     the fidelity marker of migration 00007 (D-037.3) sees the change, so
	//     both comparisons capture it and -0 arrives unchanged.
	//   jsonb {"a":1.0} -> {"a":1.00}: JSONB numeric equality ignores scale;
	//     neither captures.
	//   timestamptz same instant with different offsets: both comparisons
	//     equal; neither captures.
	cases := []updatePair{
		{name: "int equal", column: "c_int", oldExpr: "1", newExpr: "1", wantCaptured: 0},
		{name: "int changed", column: "c_int", oldExpr: "1", newExpr: "2", wantCaptured: 1},
		{name: "int null to value", column: "c_int", oldExpr: "NULL", newExpr: "1", wantCaptured: 1},
		{name: "int value to null", column: "c_int", oldExpr: "1", newExpr: "NULL", wantCaptured: 1},
		{name: "bigint equal", column: "c_bigint", oldExpr: "9007199254740993", newExpr: "9007199254740993", wantCaptured: 0},
		{name: "bigint changed beyond float precision", column: "c_bigint", oldExpr: "9007199254740993", newExpr: "9007199254740994", wantCaptured: 1},
		{name: "numeric(10,2) equal", column: "c_num102", oldExpr: "1.00", newExpr: "1.00", wantCaptured: 0},
		{name: "numeric(10,2) changed", column: "c_num102", oldExpr: "1.00", newExpr: "2.00", wantCaptured: 1},
		{name: "numeric 1.0 to 1.00", column: "c_num", oldExpr: "1.0", newExpr: "1.00", wantCaptured: 0,
			note: "JSONB numeric equality ignores display scale; both comparisons see equal"},
		{name: "numeric 1.0 to 1", column: "c_num", oldExpr: "1.0", newExpr: "1", wantCaptured: 0,
			note: "numeric equality and JSONB equality ignore display scale"},
		{name: "numeric changed", column: "c_num", oldExpr: "1.0", newExpr: "1.1", wantCaptured: 1},
		{name: "numeric NaN to NaN", column: "c_num", oldExpr: `'NaN'::numeric`, newExpr: `'NaN'::numeric`, wantCaptured: 0,
			note: "NaN equals NaN in numeric and JSONB"},
		{name: "numeric NaN to value", column: "c_num", oldExpr: `'NaN'::numeric`, newExpr: "1", wantCaptured: 1},
		{name: "float8 0 to -0", column: "c_f8", oldExpr: `'0'::float8`, newExpr: `'-0'::float8`, wantCaptured: 1,
			note: "SQL equality and to_jsonb treat -0 and 0 equal, but the fidelity marker (D-037.3) sees the change, so both generators capture it"},
		{name: "float8 NaN to NaN", column: "c_f8", oldExpr: `'NaN'::float8`, newExpr: `'NaN'::float8`, wantCaptured: 0,
			note: "NaN equals NaN in float8 and JSONB"},
		{name: "float8 NaN to value", column: "c_f8", oldExpr: `'NaN'::float8`, newExpr: "1.0", wantCaptured: 1},
		{name: "float8 infinity to infinity", column: "c_f8", oldExpr: `'Infinity'::float8`, newExpr: `'Infinity'::float8`, wantCaptured: 0},
		{name: "float8 infinity to negative infinity", column: "c_f8", oldExpr: `'Infinity'::float8`, newExpr: `'-Infinity'::float8`, wantCaptured: 1},
		{name: "text equal", column: "c_text", oldExpr: `'a'`, newExpr: `'a'`, wantCaptured: 0},
		{name: "text changed", column: "c_text", oldExpr: `'a'`, newExpr: `'b'`, wantCaptured: 1},
		{name: "text null to value", column: "c_text", oldExpr: "NULL", newExpr: `'a'`, wantCaptured: 1},
		{name: "text value to null", column: "c_text", oldExpr: `'a'`, newExpr: "NULL", wantCaptured: 1},
		{name: "varchar equal", column: "c_varchar", oldExpr: `'a'`, newExpr: `'a'`, wantCaptured: 0},
		{name: "varchar changed", column: "c_varchar", oldExpr: `'a'`, newExpr: `'b'`, wantCaptured: 1},
		{name: "bool equal", column: "c_bool", oldExpr: "true", newExpr: "true", wantCaptured: 0},
		{name: "bool changed", column: "c_bool", oldExpr: "true", newExpr: "false", wantCaptured: 1},
		{name: "date equal", column: "c_date", oldExpr: `'2026-01-01'`, newExpr: `'2026-01-01'`, wantCaptured: 0},
		{name: "date changed", column: "c_date", oldExpr: `'2026-01-01'`, newExpr: `'2026-01-02'`, wantCaptured: 1},
		{name: "timestamptz same instant different offset", column: "c_tstz",
			oldExpr: `'2026-01-01 00:00:00+00'`, newExpr: `'2026-01-01 07:00:00+07'`, wantCaptured: 0},
		{name: "timestamptz changed", column: "c_tstz",
			oldExpr: `'2026-01-01 00:00:00+00'`, newExpr: `'2026-01-01 00:00:01+00'`, wantCaptured: 1},
		{name: "timestamp no fractional to .000", column: "c_ts",
			oldExpr: `'2026-01-01 00:00:00'`, newExpr: `'2026-01-01 00:00:00.000'`, wantCaptured: 0},
		{name: "timestamp changed", column: "c_ts",
			oldExpr: `'2026-01-01 00:00:00'`, newExpr: `'2026-01-01 00:00:00.001'`, wantCaptured: 1},
		{name: "jsonb key order changed", column: "c_jsonb",
			oldExpr: `'{"a":1,"b":2}'::jsonb`, newExpr: `'{"b":2,"a":1}'::jsonb`, wantCaptured: 0},
		{name: "jsonb value changed", column: "c_jsonb",
			oldExpr: `'{"a":1}'::jsonb`, newExpr: `'{"a":2}'::jsonb`, wantCaptured: 1},
		{name: "jsonb numeric scale", column: "c_jsonb",
			oldExpr: `'{"a":1.0}'::jsonb`, newExpr: `'{"a":1.00}'::jsonb`, wantCaptured: 0,
			note: "JSONB numeric equality ignores scale"},
		{name: "int array equal", column: "c_int_arr", oldExpr: `ARRAY[1,2]`, newExpr: `ARRAY[1,2]`, wantCaptured: 0},
		{name: "int array changed", column: "c_int_arr", oldExpr: `ARRAY[1,2]`, newExpr: `ARRAY[1,3]`, wantCaptured: 1},
		{name: "int array null element vs empty", column: "c_int_arr",
			oldExpr: `ARRAY[NULL::int]`, newExpr: `ARRAY[]::int[]`, wantCaptured: 1},
		{name: "text array equal", column: "c_text_arr", oldExpr: `ARRAY['a','b']`, newExpr: `ARRAY['a','b']`, wantCaptured: 0},
		{name: "text array changed", column: "c_text_arr", oldExpr: `ARRAY['a','b']`, newExpr: `ARRAY['a','c']`, wantCaptured: 1},
		{name: "uuid equal", column: "c_uuid",
			oldExpr: `'0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f'`, newExpr: `'0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f'`, wantCaptured: 0},
		{name: "uuid changed", column: "c_uuid",
			oldExpr: `'0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f'`, newExpr: `'0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e60'`, wantCaptured: 1},
		{name: "bytea equal", column: "c_bytea", oldExpr: `'\x0102'::bytea`, newExpr: `'\x0102'::bytea`, wantCaptured: 0},
		{name: "bytea changed", column: "c_bytea", oldExpr: `'\x0102'::bytea`, newExpr: `'\x0103'::bytea`, wantCaptured: 1},
		{name: "domain equal", column: "c_dom", oldExpr: `1::public.hs_test_int`, newExpr: `1::public.hs_test_int`, wantCaptured: 0},
		{name: "domain changed", column: "c_dom", oldExpr: `1::public.hs_test_int`, newExpr: `2::public.hs_test_int`, wantCaptured: 1},
		{name: "enum equal", column: "c_enum", oldExpr: `'ok'::public.hs_test_mood`, newExpr: `'ok'::public.hs_test_mood`, wantCaptured: 0},
		{name: "enum changed", column: "c_enum", oldExpr: `'ok'::public.hs_test_mood`, newExpr: `'bad'::public.hs_test_mood`, wantCaptured: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			oldRows, newRows := seedTwinRows(t, pool, oldTable, newTable, tc.column, tc.oldExpr, tc.newExpr)
			if len(newRows) < len(oldRows) {
				t.Errorf("row compare captured fewer rows than JSONB compare: new=%d old=%d (%s)",
					len(newRows), len(oldRows), tc.note)
			}
			if len(oldRows) != tc.wantCaptured || len(newRows) != tc.wantCaptured {
				t.Errorf("captured rows old=%d new=%d, want both %d (%s)",
					len(oldRows), len(newRows), tc.wantCaptured, tc.note)
			}
			if !reflect.DeepEqual(oldRows, newRows) {
				t.Errorf("outbox rows differ\nold (to_jsonb): %+v\nnew (row compare): %+v", oldRows, newRows)
			}
		})
	}

	t.Run("seeded random pairs property", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(0x4d34, 0x73746d66))
		type gen struct {
			column string
			exprs  []string
		}
		gens := []gen{
			{column: "c_int", exprs: []string{"NULL", "0", "1", "-1", "42", "2147483647"}},
			{column: "c_bigint", exprs: []string{"NULL", "0", "1", "9007199254740993", "9223372036854775807"}},
			{column: "c_num102", exprs: []string{"NULL", "0.00", "1.00", "1.50", "-9.99"}},
			{column: "c_num", exprs: []string{"NULL", "0", "1", "1.0", "1.00", "1.000", "1.1", "'NaN'::numeric"}},
			{column: "c_f8", exprs: []string{"NULL", "0", "'-0'::float8", "1.0", "0.1", "'NaN'::float8", "'Infinity'::float8", "'-Infinity'::float8"}},
			{column: "c_text", exprs: []string{"NULL", "''", "'a'", "'A'", "'a '", "'a''b'"}},
			{column: "c_varchar", exprs: []string{"NULL", "''", "'a'", "'A'", "'abc'"}},
			{column: "c_bool", exprs: []string{"NULL", "true", "false"}},
			{column: "c_date", exprs: []string{"NULL", "'2026-01-01'", "'2026-01-02'"}},
			{column: "c_tstz", exprs: []string{"NULL", "'2026-01-01 00:00:00+00'", "'2026-01-01 07:00:00+07'", "'2026-01-01 00:00:00.001+00'"}},
			{column: "c_ts", exprs: []string{"NULL", "'2026-01-01 00:00:00'", "'2026-01-01 00:00:00.000'", "'2026-01-01 00:00:00.001'"}},
			{column: "c_jsonb", exprs: []string{"NULL", `'{}'::jsonb`, `'{"a":1}'::jsonb`, `'{"a":1.0}'::jsonb`, `'{"a":1.00}'::jsonb`, `'{"a":2}'::jsonb`, `'[1,2]'::jsonb`}},
			{column: "c_int_arr", exprs: []string{"NULL", `ARRAY[]::int[]`, `ARRAY[1,2]`, `ARRAY[1,3]`, `ARRAY[NULL::int]`}},
			{column: "c_text_arr", exprs: []string{"NULL", `ARRAY[]::text[]`, `ARRAY['a']`, `ARRAY['b']`, `ARRAY[NULL::text]`}},
			{column: "c_uuid", exprs: []string{"NULL", `'0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f'`, `'0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e60'`}},
			{column: "c_bytea", exprs: []string{"NULL", `'\x'::bytea`, `'\x0102'::bytea`, `'\x0103'::bytea`}},
			{column: "c_dom", exprs: []string{"NULL", `1::public.hs_test_int`, `2::public.hs_test_int`}},
			{column: "c_enum", exprs: []string{"NULL", `'ok'::public.hs_test_mood`, `'bad'::public.hs_test_mood`}},
		}
		for i := 0; i < 80; i++ {
			g := gens[rng.IntN(len(gens))]
			oldExpr := g.exprs[rng.IntN(len(g.exprs))]
			newExpr := g.exprs[rng.IntN(len(g.exprs))]
			oldRows, newRows := seedTwinRows(t, pool, oldTable, newTable, g.column, oldExpr, newExpr)
			if !reflect.DeepEqual(oldRows, newRows) {
				t.Fatalf("iteration %d %s %s -> %s: outbox rows differ\nold: %+v\nnew: %+v",
					i, g.column, oldExpr, newExpr, oldRows, newRows)
			}
		}
	})
}

// TestTCAP7_RowCompareFallsBackWhenEqualityIsCoarserThanJSONB documents types
// where n IS DISTINCT FROM o would see equal while to_jsonb text and the
// stored destination differ: citext (case-insensitive), interval (1 day =
// 24 hours but different stored values and JSONB text) and text with a
// nondeterministic collation. The installer must keep the JSONB comparison
// for these tables so no change old capture saw is missed.
func TestTCAP7_RowCompareFallsBackWhenEqualityIsCoarserThanJSONB(t *testing.T) {
	pool := testutil.NewMigratedDB(t, testNodeID)
	ctx := context.Background()

	runFallback := func(t *testing.T, table, columnDDL, column string, sameExprOld, sameExprNew, eqSQL string) {
		t.Run("old and new capture equal case", func(t *testing.T) {
			oldTable, newTable := "public."+table+"_old", "public."+table+"_new"
			createSyncedTable(t, pool, newTable, tradingChannel, "statement",
				statementTableDDL(newTable, `c `+columnDDL), "id")
			assertFunctionUsesJSONBCompare(t, pool, "public", table+"_new")
			mustExec(t, pool, statementTableDDL(oldTable, `c `+columnDDL))
			installCaptureScript(t, pool, capture.Table{
				Schema: "public", Name: table + "_old", Channel: tradingChannel,
				PKCols: []string{"id"}, Mode: "statement", JSONCompare: true,
			})
			clearCapture(t, pool)
			oldRows, newRows := seedTwinRows(t, pool, oldTable, newTable, "c", sameExprOld, sameExprNew)
			if !reflect.DeepEqual(oldRows, newRows) {
				t.Errorf("outbox rows differ\nold: %+v\nnew: %+v", oldRows, newRows)
			}
			if len(oldRows) != 1 || len(newRows) != 1 {
				t.Errorf("captured rows old=%d new=%d, want 1 each (the change is visible in to_jsonb text and the stored value)",
					len(oldRows), len(newRows))
			}
			var equal bool
			if err := pool.QueryRow(ctx, eqSQL).Scan(&equal); err != nil {
				t.Fatalf("query equality %q: %v", eqSQL, err)
			}
			if !equal {
				t.Errorf("precondition failed: row equality is not coarser for %s", table)
			}
		})
	}

	t.Run("citext", func(t *testing.T) {
		if _, err := pool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS citext`); err != nil {
			t.Skipf("citext extension not available: %v", err)
		}
		runFallback(t, "twin_citext", "citext", "c",
			`'A'::citext`, `'a'::citext`, `SELECT 'A'::citext IS NOT DISTINCT FROM 'a'::citext`)
	})

	t.Run("interval", func(t *testing.T) {
		runFallback(t, "twin_interval", "interval", "c",
			`'1 day'::interval`, `'24 hours'::interval`,
			`SELECT '1 day'::interval IS NOT DISTINCT FROM '24 hours'::interval`)
	})

	t.Run("numeric range", func(t *testing.T) {
		runFallback(t, "twin_numrange", "numrange", "c",
			`'[1.0,2.0)'::numrange`, `'[1.00,2.00)'::numrange`,
			`SELECT '[1.0,2.0)'::numrange IS NOT DISTINCT FROM '[1.00,2.00)'::numrange`)
	})

	t.Run("nondeterministic text collation", func(t *testing.T) {
		_, err := pool.Exec(ctx,
			`CREATE COLLATION public.hs_test_ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)`)
		if err != nil {
			t.Skipf("nondeterministic ICU collation not available: %v", err)
		}
		runFallback(t, "twin_nondet", "text COLLATE public.hs_test_ci", "c",
			`'A'::text`, `'a'::text`, `SELECT 'A'::text COLLATE public.hs_test_ci IS NOT DISTINCT FROM 'a'::text COLLATE public.hs_test_ci`)
	})
}
