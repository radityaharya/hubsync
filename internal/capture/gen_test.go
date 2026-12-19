package capture

import (
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var updateGolden = flag.Bool("update", false, "rewrite golden files in testdata")

func checkGolden(t *testing.T, name, got string) {
	t.Helper()
	full := filepath.Join("testdata", name)
	if *updateGolden {
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(full, []byte(got), 0o644); err != nil {
			t.Fatalf("write golden %s: %v", name, err)
		}
		return
	}
	want, err := os.ReadFile(full)
	if err != nil {
		t.Fatalf("read golden %s: %v (run go test -run <test> -update to create it)", name, err)
	}
	if got != string(want) {
		t.Errorf("golden %s mismatch\n--- got ---\n%s\n--- want ---\n%s", name, got, string(want))
	}
}

func formatScript(s Script) string {
	var b strings.Builder
	b.WriteString("-- Functions\n")
	if len(s.Functions) == 0 {
		b.WriteString("-- (none)\n")
	} else {
		for i, stmt := range s.Functions {
			if i > 0 {
				b.WriteString("\n")
			}
			b.WriteString(stmt)
			b.WriteString("\n")
		}
	}
	b.WriteString("\n-- Triggers\n")
	if len(s.Triggers) == 0 {
		b.WriteString("-- (none)\n")
	} else {
		for i, stmt := range s.Triggers {
			if i > 0 {
				b.WriteString("\n")
			}
			b.WriteString(stmt)
			b.WriteString("\n")
		}
	}
	b.WriteString("\n-- NoTruncate\n")
	b.WriteString(s.NoTruncate)
	b.WriteString("\n")
	return b.String()
}

func formatRemove(remove, expected []string) string {
	var b strings.Builder
	b.WriteString("-- Remove\n")
	for _, stmt := range remove {
		b.WriteString(stmt)
		b.WriteString("\n")
	}
	b.WriteString("\n-- ExpectedTriggerNames\n")
	for _, name := range expected {
		b.WriteString(name)
		b.WriteString("\n")
	}
	return b.String()
}

// TestTCAP7_StatementModeStocktakeLineMatchesSpecReference checks that the
// generated statement-mode SQL for stocktake_line equals the reference SQL in
// docs/spec.md section 4 up to the normalisations documented on normalizeSQL.
// The spec shows the ins and upd functions and all triggers, and describes del
// only in a comment; del is covered by the golden test below.
func TestTCAP4_StatementFunctionsUseRowCompareAndDisableJIT(t *testing.T) {
	tbl := Table{
		Schema:  "public",
		Name:    "stocktake_line",
		Channel: "stocktake",
		PKCols:  []string{"store_id", "stocktake_id", "line_no"},
		Mode:    "statement",
	}
	script, err := Install(tbl)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if len(script.Functions) != 3 {
		t.Fatalf("Functions = %d, want 3", len(script.Functions))
	}
	for i, fn := range script.Functions {
		if !strings.Contains(fn, "LANGUAGE plpgsql SET jit = off SET standard_conforming_strings = on SET search_path = pg_catalog, public, pg_temp AS $$") {
			t.Errorf("Functions[%d] lacks function-level SET jit = off / standard_conforming_strings = on / safe search_path:\n%s", i, fn)
		}
		if strings.Contains(fn, "enable_mergejoin") {
			t.Errorf("Functions[%d] sets enable_mergejoin, which F-003 did not approve", i)
		}
	}
	upd := script.Functions[1]
	if !strings.Contains(upd, "ROW(hs__n.*) IS DISTINCT FROM ROW(hs__o.*)") {
		t.Errorf("UPDATE function does not use the row comparison filter:\n%s", upd)
	}
	if strings.Contains(upd, "to_jsonb(hs__n.*) IS DISTINCT FROM to_jsonb(hs__o.*)") {
		t.Errorf("UPDATE function still uses the JSONB comparison:\n%s", upd)
	}
	for _, alias := range GeneratorAliases() {
		if !strings.Contains(upd+script.Functions[0]+script.Functions[2], alias) {
			t.Errorf("statement-mode SQL does not use generator alias %q", alias)
		}
	}
}

func TestTCAP4_StatementUpdateFunctionCanKeepJSONBCompare(t *testing.T) {
	tbl := Table{
		Schema:      "public",
		Name:        "events",
		Channel:     "trading",
		PKCols:      []string{"id"},
		Mode:        "statement",
		JSONCompare: true,
	}
	script, err := Install(tbl)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if len(script.Functions) != 3 {
		t.Fatalf("Functions = %d, want 3", len(script.Functions))
	}
	upd := script.Functions[1]
	if !strings.Contains(upd, "hs__j.hs__j0 IS DISTINCT FROM to_jsonb(hs__o.*)") {
		t.Errorf("UPDATE function does not use the JSONB comparison:\n%s", upd)
	}
	if strings.Contains(upd, "ROW(hs__n.*) IS DISTINCT FROM ROW(hs__o.*)") {
		t.Errorf("UPDATE function uses the row comparison despite JSONCompare:\n%s", upd)
	}
	if !strings.Contains(upd, "LANGUAGE plpgsql SET jit = off SET standard_conforming_strings = on SET search_path = pg_catalog, public, pg_temp AS $$") {
		t.Errorf("UPDATE function lacks function-level SET options:\n%s", upd)
	}
}

func TestTCAP7_StatementModeStocktakeLineMatchesSpecReference(t *testing.T) {
	tbl := Table{
		Schema:  "public",
		Name:    "stocktake_line",
		Channel: "stocktake",
		PKCols:  []string{"store_id", "stocktake_id", "line_no"},
		Mode:    "statement",
		// The spec reference shows the fallback JSONB comparison; F-003 keeps
		// that comparison for tables whose columns lack a btree equality
		// operator, while row-comparable tables use n IS DISTINCT FROM o.
		JSONCompare: true,
	}
	script, err := Install(tbl)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if len(script.Functions) != 3 {
		t.Fatalf("Functions = %d, want 3", len(script.Functions))
	}

	var generated []string
	generated = append(generated, script.Functions[0], script.Functions[1]) // ins, upd
	for _, stmt := range script.Triggers {
		trimmed := strings.TrimSpace(stmt)
		if strings.HasPrefix(trimmed, "CREATE TRIGGER") ||
			strings.Contains(trimmed, "ENABLE ALWAYS TRIGGER") {
			generated = append(generated, stmt)
		}
	}
	idx := strings.Index(script.NoTruncate, "CREATE TRIGGER")
	if idx < 0 {
		t.Fatalf("NoTruncate has no CREATE TRIGGER: %q", script.NoTruncate)
	}
	generated = append(generated, script.NoTruncate[idx:])

	ref, err := os.ReadFile(filepath.Join("testdata", "stocktake_line_reference.sql"))
	if err != nil {
		t.Fatalf("read spec reference: %v", err)
	}

	got := normalizeSQL(strings.Join(generated, "\n"))
	want := normalizeSQL(string(ref))
	if got != want {
		t.Errorf("generated SQL differs from spec reference after normalisation\n--- got ---\n%s\n--- want ---\n%s", got, want)
	}
}

// normalizeSQL makes the spec reference and generated SQL comparable:
//   - all whitespace runs collapse to one space;
//   - double quotes are removed so generated always-quoted identifiers match
//     the unquoted identifiers in the reference;
//   - CREATE OR REPLACE FUNCTION becomes CREATE FUNCTION, because the reference
//     shows initial creation while generated functions are reinstalled
//     idempotently with CREATE OR REPLACE.
func normalizeSQL(s string) string {
	s = strings.ReplaceAll(s, "CREATE OR REPLACE FUNCTION", "CREATE FUNCTION")
	s = strings.ReplaceAll(s, `"`, "")
	return strings.Join(strings.Fields(s), " ")
}

func TestCaptureGen_InstallGolden(t *testing.T) {
	cases := []struct {
		name   string
		table  Table
		golden string
	}{
		{
			name: "row mode single-column primary key",
			table: Table{
				Schema:  "public",
				Name:    "sale",
				Channel: "trading",
				PKCols:  []string{"sale_id"},
				Mode:    "row",
			},
			golden: "row_single_pk.golden",
		},
		{
			name: "row mode composite primary key",
			table: Table{
				Schema:  "public",
				Name:    "sale",
				Channel: "trading",
				PKCols:  []string{"site_id", "sale_id"},
				Mode:    "row",
			},
			golden: "row_composite_pk.golden",
		},
		{
			name: "statement mode stocktake_line composite key",
			table: Table{
				Schema:  "public",
				Name:    "stocktake_line",
				Channel: "stocktake",
				PKCols:  []string{"store_id", "stocktake_id", "line_no"},
				Mode:    "statement",
			},
			golden: "statement_stocktake_line.golden",
		},
		{
			name: "identifiers needing quoting",
			table: Table{
				Schema:  "public",
				Name:    `Odd Table`,
				Channel: "trading",
				PKCols:  []string{"Select", `weird "col"`},
				Mode:    "statement",
			},
			golden: "quoted_identifiers.golden",
		},
		{
			name: "long table name hashes function name",
			table: Table{
				Schema:  "public",
				Name:    "very_long_table_name_that_makes_the_generated_function_name_exceed_sixty_three_bytes",
				Channel: "trading",
				PKCols:  []string{"id"},
				Mode:    "statement",
			},
			golden: "long_function_name.golden",
		},
		{
			name: "sql injection attempts in identifiers stay quoted",
			table: Table{
				Schema:  `pub lic`,
				Name:    `t; DROP TABLE x; --`,
				Channel: "trading",
				PKCols:  []string{`col'; DROP TABLE x; --`},
				Mode:    "row",
			},
			golden: "injection_identifiers.golden",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			script, err := Install(tc.table)
			if err != nil {
				t.Fatalf("Install: %v", err)
			}
			checkGolden(t, tc.golden, formatScript(script))
		})
	}
}

func TestCaptureGen_RemoveAndExpectedTriggerNamesGolden(t *testing.T) {
	cases := []struct {
		name   string
		table  Table
		golden string
	}{
		{
			name: "row mode",
			table: Table{
				Schema:  "public",
				Name:    "sale",
				Channel: "trading",
				PKCols:  []string{"sale_id"},
				Mode:    "row",
			},
			golden: "remove_row.golden",
		},
		{
			name: "statement mode",
			table: Table{
				Schema:  "public",
				Name:    "stocktake_line",
				Channel: "stocktake",
				PKCols:  []string{"store_id", "stocktake_id", "line_no"},
				Mode:    "statement",
			},
			golden: "remove_statement.golden",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			names := ExpectedTriggerNames(tc.table)
			if !sortedStrings(names) {
				t.Errorf("ExpectedTriggerNames not sorted: %v", names)
			}
			checkGolden(t, tc.golden, formatRemove(Remove(tc.table), names))
		})
	}
}

func sortedStrings(s []string) bool {
	for i := 1; i < len(s); i++ {
		if s[i-1] > s[i] {
			return false
		}
	}
	return true
}

func TestCaptureGen_ValidationErrors(t *testing.T) {
	valid := func() Table {
		return Table{
			Schema:  "public",
			Name:    "sale",
			Channel: "trading",
			PKCols:  []string{"sale_id"},
			Mode:    "row",
		}
	}
	cases := []struct {
		name    string
		mutate  func(*Table)
		wantErr error
	}{
		{
			name:    "bad mode",
			mutate:  func(tbl *Table) { tbl.Mode = "trigger" },
			wantErr: ErrInvalidMode,
		},
		{
			name:    "empty mode",
			mutate:  func(tbl *Table) { tbl.Mode = "" },
			wantErr: ErrInvalidMode,
		},
		{
			name:    "nil primary key",
			mutate:  func(tbl *Table) { tbl.PKCols = nil },
			wantErr: ErrNoPrimaryKey,
		},
		{
			name:    "empty primary key slice",
			mutate:  func(tbl *Table) { tbl.PKCols = []string{} },
			wantErr: ErrNoPrimaryKey,
		},
		{
			name:    "empty primary key column",
			mutate:  func(tbl *Table) { tbl.PKCols = []string{"sale_id", ""} },
			wantErr: ErrEmptyName,
		},
		{
			name:    "empty schema",
			mutate:  func(tbl *Table) { tbl.Schema = "" },
			wantErr: ErrEmptyName,
		},
		{
			name:    "empty table name",
			mutate:  func(tbl *Table) { tbl.Name = "" },
			wantErr: ErrEmptyName,
		},
		{
			name:    "dot in schema",
			mutate:  func(tbl *Table) { tbl.Schema = "my.schema" },
			wantErr: ErrAmbiguousName,
		},
		{
			name:    "dot in table name",
			mutate:  func(tbl *Table) { tbl.Name = "my.table" },
			wantErr: ErrAmbiguousName,
		},
		{
			name:    "double quote in schema",
			mutate:  func(tbl *Table) { tbl.Schema = `my"schema` },
			wantErr: ErrAmbiguousName,
		},
		{
			name:    "double quote in table name",
			mutate:  func(tbl *Table) { tbl.Name = `with"quote` },
			wantErr: ErrAmbiguousName,
		},
		{
			name:    "empty channel",
			mutate:  func(tbl *Table) { tbl.Channel = "" },
			wantErr: ErrInvalidChannel,
		},
		{
			name:    "uppercase channel",
			mutate:  func(tbl *Table) { tbl.Channel = "Trading" },
			wantErr: ErrInvalidChannel,
		},
		{
			name:    "channel starts with digit",
			mutate:  func(tbl *Table) { tbl.Channel = "1trading" },
			wantErr: ErrInvalidChannel,
		},
		{
			name:    "channel with dash",
			mutate:  func(tbl *Table) { tbl.Channel = "trad-ing" },
			wantErr: ErrInvalidChannel,
		},
		{
			name:    "channel too long",
			mutate:  func(tbl *Table) { tbl.Channel = strings.Repeat("a", 32) },
			wantErr: ErrInvalidChannel,
		},
		{
			name:    "sql injection in channel is rejected",
			mutate:  func(tbl *Table) { tbl.Channel = "x'; DROP TABLE hs_outbox; --" },
			wantErr: ErrInvalidChannel,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tbl := valid()
			tc.mutate(&tbl)
			_, err := Install(tbl)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Install error = %v, want %v", err, tc.wantErr)
			}
		})
	}

	t.Run("31-character channel is valid", func(t *testing.T) {
		tbl := valid()
		tbl.Channel = strings.Repeat("a", 31)
		if _, err := Install(tbl); err != nil {
			t.Fatalf("Install: %v", err)
		}
	})

	t.Run("statement mode valid", func(t *testing.T) {
		tbl := valid()
		tbl.Mode = "statement"
		if _, err := Install(tbl); err != nil {
			t.Fatalf("Install: %v", err)
		}
	})
}

func TestCaptureGen_FunctionNameTruncation(t *testing.T) {
	long := Table{
		Schema:  "public",
		Name:    "very_long_table_name_that_makes_the_generated_function_name_exceed_sixty_three_bytes",
		Channel: "trading",
		PKCols:  []string{"id"},
		Mode:    "statement",
	}
	short := Table{Schema: "public", Name: "sale"}
	if got, want := FunctionName(short, "row"), "hs_cap_sale_row"; got != want {
		t.Errorf("FunctionName(short, row) = %q, want %q", got, want)
	}
	if got, want := FunctionName(short, "ins"), "hs_cap_sale_ins"; got != want {
		t.Errorf("FunctionName(short, ins) = %q, want %q", got, want)
	}

	ins := FunctionName(long, "ins")
	if ins != FunctionName(long, "ins") {
		t.Error("FunctionName is not deterministic")
	}
	if len(ins) > 63 {
		t.Errorf("FunctionName length = %d, want <= 63: %q", len(ins), ins)
	}
	if !strings.HasPrefix(ins, "hs_cap_") {
		t.Errorf("FunctionName = %q, want hs_cap_ prefix", ins)
	}
	if ins == "hs_cap_"+long.Name+"_ins" {
		t.Error("long function name was not truncated")
	}
	if upd := FunctionName(long, "upd"); upd == ins {
		t.Error("different suffixes produced the same truncated function name")
	}
	for _, suffix := range []string{"ins", "upd", "del"} {
		name := FunctionName(long, suffix)
		if len(name) > 63 {
			t.Errorf("FunctionName(%q) length = %d, want <= 63: %q", suffix, len(name), name)
		}
	}
}

func TestCaptureGen_InstallScriptShape(t *testing.T) {
	cases := []struct {
		name  string
		table Table
	}{
		{
			name: "row mode",
			table: Table{
				Schema:  "public",
				Name:    "sale",
				Channel: "trading",
				PKCols:  []string{"site_id", "sale_id"},
				Mode:    "row",
			},
		},
		{
			name: "statement mode",
			table: Table{
				Schema:  "public",
				Name:    "stocktake_line",
				Channel: "stocktake",
				PKCols:  []string{"store_id", "stocktake_id", "line_no"},
				Mode:    "statement",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			script, err := Install(tc.table)
			if err != nil {
				t.Fatalf("Install: %v", err)
			}
			for i, fn := range script.Functions {
				if !strings.HasPrefix(fn, "CREATE OR REPLACE FUNCTION ") {
					t.Errorf("Functions[%d] is not CREATE OR REPLACE FUNCTION: %q", i, fn)
				}
				if !strings.Contains(fn, "IF public.hs_applying() THEN RETURN NULL; END IF;") {
					t.Errorf("Functions[%d] lacks qualified role-aware applying guard", i)
				}
				if strings.Contains(fn, "current_setting('hubsync.applying', true)") {
					t.Errorf("Functions[%d] checks hubsync.applying directly instead of public.hs_applying()", i)
				}
				if strings.Count(fn, "public.hs_register(") != 1 || !strings.Contains(fn, "IF hs__cnt > 0 THEN") {
					t.Errorf("Functions[%d] does not call public.hs_register only when cnt > 0", i)
				}
				if !strings.Contains(fn, "INSERT INTO public.hs_outbox ") {
					t.Errorf("Functions[%d] does not qualify public.hs_outbox", i)
				}
				if !strings.Contains(fn, "SET standard_conforming_strings = on") {
					t.Errorf("Functions[%d] lacks function-level SET standard_conforming_strings = on", i)
				}
				if !strings.Contains(fn, "current_setting('hubsync.node_id')") {
					t.Errorf("Functions[%d] lacks node_id origin", i)
				}
				if !strings.HasSuffix(fn, "END $$;") {
					t.Errorf("Functions[%d] does not end with END $$;", i)
				}
			}
			if tc.table.Mode == "row" && len(script.Functions) != 0 {
				t.Errorf("row mode Functions = %d, want 0", len(script.Functions))
			}
			if tc.table.Mode == "statement" && len(script.Functions) != 3 {
				t.Errorf("statement mode Functions = %d, want 3", len(script.Functions))
			}

			seenCreate := false
			creates, always := 0, 0
			for i, stmt := range script.Triggers {
				if strings.HasPrefix(stmt, "DROP TRIGGER IF EXISTS ") {
					if seenCreate {
						t.Errorf("Triggers[%d] drop appears after create", i)
					}
					continue
				}
				if strings.HasPrefix(stmt, "CREATE TRIGGER ") {
					seenCreate = true
					creates++
					continue
				}
				if strings.Contains(stmt, "ENABLE ALWAYS TRIGGER ") {
					always++
					continue
				}
				t.Errorf("Triggers[%d] unexpected statement: %q", i, stmt)
			}
			if creates == 0 || always != creates {
				t.Errorf("Triggers creates=%d always=%d, want one ENABLE ALWAYS per trigger", creates, always)
			}
			if strings.Count(script.NoTruncate, "DROP TRIGGER IF EXISTS ") != 1 {
				t.Errorf("NoTruncate lacks idempotent drop: %q", script.NoTruncate)
			}
			if !strings.Contains(script.NoTruncate, "CREATE TRIGGER ") ||
				!strings.Contains(script.NoTruncate, "BEFORE TRUNCATE") ||
				!strings.Contains(script.NoTruncate, "hs_block_truncate()") ||
				!strings.Contains(script.NoTruncate, "ENABLE ALWAYS TRIGGER") {
				t.Errorf("NoTruncate is not the hs_no_truncate always trigger: %q", script.NoTruncate)
			}
		})
	}
}

func TestCaptureGen_RemoveDropsTriggersBeforeFunctions(t *testing.T) {
	tbl := Table{
		Schema:  "public",
		Name:    "stocktake_line",
		Channel: "stocktake",
		PKCols:  []string{"store_id", "stocktake_id", "line_no"},
		Mode:    "statement",
	}
	stmts := Remove(tbl)
	seenFunc := false
	for i, stmt := range stmts {
		if strings.HasPrefix(stmt, "DROP FUNCTION IF EXISTS ") {
			seenFunc = true
			continue
		}
		if strings.HasPrefix(stmt, "DROP TRIGGER IF EXISTS ") {
			if seenFunc {
				t.Errorf("Remove[%d] drops a trigger after a function", i)
			}
			continue
		}
		t.Errorf("Remove[%d] unexpected statement: %q", i, stmt)
	}
	if countPrefix(stmts, "DROP FUNCTION IF EXISTS ") != 3 {
		t.Errorf("Remove statement mode functions = %d, want 3", countPrefix(stmts, "DROP FUNCTION IF EXISTS "))
	}
	row := Remove(Table{Schema: "public", Name: "sale", Channel: "trading", PKCols: []string{"id"}, Mode: "row"})
	if countPrefix(row, "DROP FUNCTION IF EXISTS ") != 0 {
		t.Errorf("row mode Remove should not drop shared functions: %v", row)
	}
	if countPrefix(row, "DROP TRIGGER IF EXISTS ") != 5 {
		t.Errorf("row mode Remove triggers = %d, want 5 (both modes plus no_truncate)", countPrefix(row, "DROP TRIGGER IF EXISTS "))
	}
}

func TestCaptureGen_RemoveFunctionsForOrphan(t *testing.T) {
	tbl := Table{Schema: "select", Name: "Mixed Case"}
	stmts := RemoveFunctions(tbl)
	want := []string{
		`DROP FUNCTION IF EXISTS public."hs_cap_select.Mixed Case_ins"();`,
		`DROP FUNCTION IF EXISTS public."hs_cap_select.Mixed Case_upd"();`,
		`DROP FUNCTION IF EXISTS public."hs_cap_select.Mixed Case_del"();`,
	}
	if len(stmts) != len(want) {
		t.Fatalf("RemoveFunctions statements = %d, want %d: %v", len(stmts), len(want), stmts)
	}
	for i := range want {
		if stmts[i] != want[i] {
			t.Errorf("RemoveFunctions[%d] = %q, want %q", i, stmts[i], want[i])
		}
	}
}

func countPrefix(stmts []string, prefix string) int {
	n := 0
	for _, s := range stmts {
		if strings.HasPrefix(s, prefix) {
			n++
		}
	}
	return n
}

// TestCaptureGen_D028_CanonicalTableName: the table name a statement-mode
// function writes into hs_outbox is the unquoted <schema>.<relname> (D-028
// item 5), whatever quoting the identifiers need as SQL text.
func TestCaptureGen_D028_CanonicalTableName(t *testing.T) {
	cases := []struct {
		schema, name, want string
	}{
		{"public", "sale", "public.sale"},
		{"app", "order", "app.order"},
		{"public", "user", "public.user"},
		{"public", "Mixed Case", "public.Mixed Case"},
		{"select", "from", "select.from"},
		{"public", "T\u00e4ble \u00fcnic\u00f6de", "public.T\u00e4ble \u00fcnic\u00f6de"},
	}
	for _, tc := range cases {
		t.Run(tc.want, func(t *testing.T) {
			if got := CanonicalName(tc.schema, tc.name); got != tc.want {
				t.Fatalf("CanonicalName = %q, want %q", got, tc.want)
			}
			script, err := Install(Table{Schema: tc.schema, Name: tc.name, Channel: "trading", PKCols: []string{"id"}, Mode: "statement"})
			if err != nil {
				t.Fatalf("Install: %v", err)
			}
			if len(script.Functions) != 3 {
				t.Fatalf("Functions = %d, want 3", len(script.Functions))
			}
			lit := sqlLiteral(tc.want)
			for i, fn := range script.Functions {
				if !strings.Contains(fn, ", "+lit+", ") {
					t.Errorf("function %d does not write canonical table name %s:\n%s", i, lit, fn)
				}
			}
		})
	}
}

// TestCaptureGen_D028_FunctionNameIncludesSchema: statement-mode functions of
// same-named tables in different schemas must not collide (they used to share
// hs_cap_<table>_<suffix>, so the second install overwrote the first and the
// first table captured under the other table's name). Tables in schema public
// keep their historical function names.
func TestCaptureGen_D028_FunctionNameIncludesSchema(t *testing.T) {
	pub := Table{Schema: "public", Name: "order"}
	sel := Table{Schema: "select", Name: "order"}
	if got, want := FunctionName(pub, "ins"), "hs_cap_order_ins"; got != want {
		t.Errorf("FunctionName(public.order) = %q, want unchanged %q", got, want)
	}
	if FunctionName(pub, "ins") == FunctionName(sel, "ins") {
		t.Errorf("public.order and select.order share function name %q", FunctionName(pub, "ins"))
	}
	// A public table can never be named like a non-public one: names with a
	// dot are rejected, and only non-public function names contain a dot.
	if strings.Contains(FunctionName(pub, "ins"), ".") || !strings.Contains(FunctionName(sel, "ins"), ".") {
		t.Errorf("function names public=%q select=%q", FunctionName(pub, "ins"), FunctionName(sel, "ins"))
	}
	long := Table{Schema: "some_schema", Name: strings.Repeat("n", 70)}
	other := Table{Schema: "other_schema", Name: strings.Repeat("n", 70)}
	if a, b := FunctionName(long, "ins"), FunctionName(other, "ins"); a == b || len(a) > 63 || len(b) > 63 {
		t.Errorf("long names: %q (%d) vs %q (%d)", a, len(a), b, len(b))
	}
}
