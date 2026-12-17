//go:build integration

package capture_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/capture"
	"hubsync/internal/testutil"
)

func installCaptureForTest(t *testing.T, pool *pgxpool.Pool, tbl capture.Table) {
	t.Helper()
	script, err := capture.Install(tbl)
	if err != nil {
		t.Fatalf("capture.Install: %v", err)
	}
	ctx := context.Background()
	for i, stmt := range script.Functions {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("create function %d: %v\n%s", i+1, err, stmt)
		}
	}
	for i, stmt := range script.Triggers {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("create trigger %d: %v\n%s", i+1, err, stmt)
		}
	}
	if _, err := pool.Exec(ctx, script.NoTruncate); err != nil {
		t.Fatalf("create no_truncate trigger: %v", err)
	}
}

func quoteAll(cols []string) string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = `"` + strings.ReplaceAll(c, `"`, `""`) + `"`
	}
	return strings.Join(out, ", ")
}

// TestTCAP7_StatementAliasesDoNotCollide builds a table whose columns are ALL
// identifiers the statement-mode generator introduces (plus the legacy n/o
// names) and runs insert, update and delete through the generated triggers in
// both capture modes. SQLSTATE 42702 or a non-object row_data would fail.
func TestTCAP7_StatementAliasesDoNotCollide(t *testing.T) {
	cols := append([]string{"id", "n", "o", "row", "op", "pk", "tg_op", "cnt", "channel", "seq"}, capture.GeneratorAliases()...)
	// dedupe (new_rows/old_rows etc. are unique; be safe)
	seen := map[string]bool{}
	var unique []string
	for _, c := range cols {
		if !seen[c] {
			seen[c] = true
			unique = append(unique, c)
		}
	}
	cols = unique
	ctx := context.Background()
	for _, mode := range []string{"row", "statement"} {
		t.Run(mode, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, "store1")
			table := "aliases_" + mode
			defs := make([]string, len(cols))
			for i, c := range cols {
				typ := "text"
				if c == "hs__j" {
					typ = "jsonb"
				}
				defs[i] = fmt.Sprintf("%q %s", c, typ)
			}
			ddl := fmt.Sprintf(`CREATE TABLE public.%s (%s, PRIMARY KEY ("hs__pk"))`, table, strings.Join(defs, ", "))
			if _, err := pool.Exec(ctx, ddl); err != nil {
				t.Fatalf("create table: %v", err)
			}
			installCaptureForTest(t, pool, capture.Table{
				Schema: "public", Name: table, Channel: "trading",
				PKCols: []string{"hs__pk"}, Mode: mode,
			})

			colList := quoteAll(cols)
			placeholders := make([]string, len(cols))
			args := make([]any, len(cols))
			for i, c := range cols {
				placeholders[i] = fmt.Sprintf("$%d", i+1)
				switch c {
				case "hs__pk":
					args[i] = "k1"
				case "id":
					args[i] = "1"
				case "hs__j":
					args[i] = `{"k":1}`
				default:
					args[i] = "v-" + c
				}
			}
			ins := fmt.Sprintf(`INSERT INTO public.%s (%s) VALUES (%s)`, table, colList, strings.Join(placeholders, ", "))
			if _, err := pool.Exec(ctx, ins, args...); err != nil {
				t.Fatalf("insert through generated trigger: %v", err)
			}
			if _, err := pool.Exec(ctx, fmt.Sprintf(`UPDATE public.%s SET "n" = 'changed', "hs__j" = '{"k":2}' WHERE "hs__pk" = 'k1'`, table)); err != nil {
				t.Fatalf("update through generated trigger: %v", err)
			}
			if _, err := pool.Exec(ctx, fmt.Sprintf(`DELETE FROM public.%s WHERE "hs__pk" = 'k1'`, table)); err != nil {
				t.Fatalf("delete through generated trigger: %v", err)
			}

			rows, err := pool.Query(ctx, `SELECT op, pk->>'hs__pk', jsonb_typeof(row_data) FROM hs_outbox WHERE table_name = $1 ORDER BY seq`, "public."+table)
			if err != nil {
				t.Fatalf("read outbox: %v", err)
			}
			defer rows.Close()
			var ops []string
			for rows.Next() {
				var op, pk, typ string
				if err := rows.Scan(&op, &pk, &typ); err != nil {
					t.Fatalf("scan outbox: %v", err)
				}
				if pk != "k1" {
					t.Errorf("outbox pk = %q, want k1", pk)
				}
				if typ != "object" {
					t.Errorf("outbox row_data type = %q, want object", typ)
				}
				ops = append(ops, strings.TrimSpace(op))
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows outbox: %v", err)
			}
			if got, want := strings.Join(ops, ","), "I,U,D"; got != want {
				t.Fatalf("outbox ops = %q, want %q", got, want)
			}
		})
	}
}

// TestTCAP7_StatementModeRowLimitMatchesRowMode: D-037 item 2. Statement mode
// enforces the same 1 MiB row limit as row mode at write time with the same
// error text; nothing is captured and the write rolls back.
func TestTCAP7_StatementModeRowLimitMatchesRowMode(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"row", "statement"} {
		t.Run(mode, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, "store1")
			if _, err := pool.Exec(ctx, `CREATE TABLE public.sized (id int PRIMARY KEY, v text)`); err != nil {
				t.Fatalf("create table: %v", err)
			}
			installCaptureForTest(t, pool, capture.Table{
				Schema: "public", Name: "sized", Channel: "trading",
				PKCols: []string{"id"}, Mode: mode,
			})
			_, err := pool.Exec(ctx, `INSERT INTO public.sized VALUES (1, repeat('x', 2 * 1048576))`)
			if err == nil || !strings.Contains(err.Error(), "hubsync: row in public.sized exceeds 1 MiB") {
				t.Fatalf("oversize insert error = %v, want 1 MiB rejection", err)
			}
			var n int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM public.sized`).Scan(&n); err != nil {
				t.Fatalf("count rows: %v", err)
			}
			if n != 0 {
				t.Fatalf("rows after rejected insert = %d, want 0", n)
			}
		})
	}
}

// TestTCAP7_ValueFidelityCaptureBothModes: both row mode (migration 00007's
// hs_capture_row) and statement mode emit the fidelity marker for a scalar
// jsonb JSON null and the exact text inline for float -0, XML declaration and
// jsonb[] element 'null'.
func TestTCAP7_ValueFidelityCaptureBothModes(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"row", "statement"} {
		t.Run(mode, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, "store1")
			if _, err := pool.Exec(ctx, `CREATE TABLE public.fxv (
				id int PRIMARY KEY, j jsonb, ja jsonb[], f8 float8, f4 float4, x xml)`); err != nil {
				t.Fatalf("create table: %v", err)
			}
			installCaptureForTest(t, pool, capture.Table{
				Schema: "public", Name: "fxv", Channel: "trading",
				PKCols: []string{"id"}, Mode: mode,
				JSONCompare: mode == "statement", // xml has no equality operator
			})
			if _, err := pool.Exec(ctx, `INSERT INTO public.fxv VALUES
				(1, 'null'::jsonb, ARRAY['null'::jsonb], '-0'::float8, '-0'::float4, '<?xml version="1.0"?><r>&amp;</r>')`); err != nil {
				t.Fatalf("insert: %v", err)
			}
			var data string
			if err := pool.QueryRow(ctx, `SELECT row_data::text FROM hs_outbox WHERE op = 'I'`).Scan(&data); err != nil {
				t.Fatalf("read outbox: %v", err)
			}
			var key string
			if err := pool.QueryRow(ctx, `SELECT hs_fx_key()`).Scan(&key); err != nil {
				t.Fatalf("hs_fx_key: %v", err)
			}
			for _, want := range []string{
				`"f8": "-0"`, `"f4": "-0"`,
				`"x": "<?xml version=\"1.0\"?><r>&amp;</r>"`,
				`"ja": "{\"null\"}"`,
				fmt.Sprintf(`%q: {"j": "null"}`, key),
			} {
				if !strings.Contains(data, want) {
					t.Errorf("row_data missing %s:\n%s", want, data)
				}
			}
			// An update that only to_jsonb-visible values do not change (-0 to 0)
			// is still captured.
			if _, err := pool.Exec(ctx, `UPDATE public.fxv SET f8 = '0' WHERE id = 1`); err != nil {
				t.Fatalf("update: %v", err)
			}
			var n int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_outbox WHERE op = 'U'`).Scan(&n); err != nil {
				t.Fatalf("count updates: %v", err)
			}
			if n != 1 {
				t.Fatalf("captured updates for -0 to 0 = %d, want 1", n)
			}
		})
	}
}
