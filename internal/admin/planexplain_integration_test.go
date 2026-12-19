//go:build integration

package admin_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"hubsync/internal/admin"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
)

func TestM2Explain_FilterInvalidSQL(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public.bad (id int PRIMARY KEY, store_id text)`)
	plancheckExec(t, pool, `INSERT INTO public.bad (id, store_id) VALUES (1, 'SECRET-ROW-VALUE')`)

	// Syncconf rejects a bare column name before the database EXPLAIN path.
	_, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.bad:
    channel: c
routes:
  - tables: [public.bad]
    flows: [hub->store]
    filter: "store_id = = :target"
`))
	if err == nil {
		t.Fatal("syncconf.Parse of bare column filter = nil error, want rejection")
	}
	if !errors.Is(err, syncconf.ErrInvalid) {
		t.Errorf("syncconf.Parse error = %v, want errors.Is(err, syncconf.ErrInvalid)", err)
	}
	if !strings.Contains(err.Error(), "store_id") {
		t.Errorf("syncconf.Parse error = %q, want it to report the offending token as-is", err.Error())
	}

	tests := []struct {
		name     string
		filter   string
		contains string
	}{
		{
			name:     "syntax error reaches EXPLAIN",
			filter:   "o.op = = :target",
			contains: "syntax error",
		},
		{
			name:     "type error reaches EXPLAIN",
			filter:   "(o.row_data->>'store_id')::int = true",
			contains: "operator does not exist",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.bad:
    channel: c
routes:
  - tables: [public.bad]
    flows: [hub->store]
    filter: "` + tc.filter + `"
`))
			if err != nil {
				t.Fatalf("syncconf.Parse: %v", err)
			}
			problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
			if err != nil {
				t.Fatalf("CheckDesired: %v", err)
			}
			assertProblems(t, problems, []wantProblem{{
				severity: admin.SeverityError,
				code:     "filter_invalid_sql",
				table:    "public.bad",
				contains: []string{"public.bad:hub->store", tc.contains},
			}})
			for _, p := range problems {
				if strings.Contains(p.Message, "SECRET-ROW-VALUE") {
					t.Errorf("problem message = %q, must not contain row data", p.Message)
				}
			}

			_, err = admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
			if !errors.Is(err, admin.ErrPlanErrors) {
				t.Fatalf("Apply error = %v, want errors.Is(err, admin.ErrPlanErrors)", err)
			}
			if ch, tb, rt := syncCounts(t, pool); ch != 0 || tb != 0 || rt != 0 {
				t.Errorf("counts after refused apply = %d/%d/%d, want 0/0/0", ch, tb, rt)
			}
			if v := syncVersion(t, pool); v != 0 {
				t.Errorf("config_version after refused apply = %d, want 0", v)
			}
		})
	}
}

func TestM2Explain_FilterUnknownColumn(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public.orders (id int PRIMARY KEY, price int)`)
	plancheckExec(t, pool, `CREATE TABLE public.good (id int PRIMARY KEY, store_id text)`)

	t.Run("typo column", func(t *testing.T) {
		f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.orders:
    channel: c
routes:
  - tables: [public.orders]
    flows: [hub->store]
    filter: "o.row_data->>'store_id' = :target"
`))
		if err != nil {
			t.Fatalf("syncconf.Parse: %v", err)
		}
		problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
		if err != nil {
			t.Fatalf("CheckDesired: %v", err)
		}
		assertProblems(t, problems, []wantProblem{{
			severity: admin.SeverityError,
			code:     "filter_unknown_column",
			table:    "public.orders",
			contains: []string{"store_id"},
		}})
	})

	t.Run("known column is clean", func(t *testing.T) {
		f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.good:
    channel: c
routes:
  - tables: [public.good]
    flows: [hub->store]
    filter: "o.row_data->>'store_id' = :target"
`))
		if err != nil {
			t.Fatalf("syncconf.Parse: %v", err)
		}
		problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
		if err != nil {
			t.Fatalf("CheckDesired: %v", err)
		}
		assertProblems(t, problems, nil)
	})

	t.Run("wrong case column is unknown", func(t *testing.T) {
		f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.good:
    channel: c
routes:
  - tables: [public.good]
    flows: [hub->store]
    filter: "o.row_data->>'Store_Id' = :target"
`))
		if err != nil {
			t.Fatalf("syncconf.Parse: %v", err)
		}
		problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
		if err != nil {
			t.Fatalf("CheckDesired: %v", err)
		}
		assertProblems(t, problems, []wantProblem{{
			severity: admin.SeverityError,
			code:     "filter_unknown_column",
			table:    "public.good",
			contains: []string{"Store_Id"},
		}})
		_, err = admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
		if !errors.Is(err, admin.ErrPlanErrors) {
			t.Fatalf("Apply error = %v, want errors.Is(err, admin.ErrPlanErrors)", err)
		}
		if v := syncVersion(t, pool); v != 0 {
			t.Errorf("config_version after refused apply = %d, want 0", v)
		}
	})

	t.Run("parenthesized unknown column is rejected", func(t *testing.T) {
		f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.orders:
    channel: c
routes:
  - tables: [public.orders]
    flows: [hub->store]
    filter: "(o.row_data)->>'store_id' = :target"
`))
		if err != nil {
			t.Fatalf("syncconf.Parse: %v", err)
		}
		problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
		if err != nil {
			t.Fatalf("CheckDesired: %v", err)
		}
		assertProblems(t, problems, []wantProblem{{
			severity: admin.SeverityError,
			code:     "filter_unknown_column",
			table:    "public.orders",
			contains: []string{"store_id"},
		}})
		_, err = admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
		if !errors.Is(err, admin.ErrPlanErrors) {
			t.Fatalf("Apply error = %v, want errors.Is(err, admin.ErrPlanErrors)", err)
		}
	})

	t.Run("parenthesized known column is clean", func(t *testing.T) {
		f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.good:
    channel: c
routes:
  - tables: [public.good]
    flows: [hub->store]
    filter: "((o.row_data))->>'store_id' = :target"
`))
		if err != nil {
			t.Fatalf("syncconf.Parse: %v", err)
		}
		problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
		if err != nil {
			t.Fatalf("CheckDesired: %v", err)
		}
		assertProblems(t, problems, nil)
	})
}

func explainBigConfig(table string) *syncconf.File {
	raw := `version: 1
channels:
  c: {}
tables:
  ` + table + `:
    channel: c
routes:
  - tables: [` + table + `]
    flows: [hub->store]
    filter: "o.row_data->>'store_id' = :target"
`
	f, err := syncconf.Parse([]byte(raw))
	if err != nil {
		panic("explainBigConfig: " + err.Error())
	}
	return f
}

func TestM2Explain_FilterSeqScanWarning(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public.big (id int PRIMARY KEY, store_id text NOT NULL)`)
	plancheckExec(t, pool, `INSERT INTO public.big (id, store_id)
		SELECT g, 'store-' || (g % 10) FROM generate_series(1, 200000) AS g`)
	plancheckExec(t, pool, `ANALYZE public.big`)

	f := explainBigConfig("public.big")
	plan, err := admin.Plan(ctx, pool, f)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	assertProblems(t, plan.Problems, []wantProblem{{
		severity: admin.SeverityWarning,
		code:     "filter_seq_scan_warning",
		table:    "public.big",
		contains: []string{"route filter on public.big has no supporting index (store_id); initial loads will scan the whole table"},
	}})

	// A warning does not block admin apply.
	res, err := admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("Apply with warning: %v", err)
	}
	if res.ConfigVersion != 1 {
		t.Errorf("ConfigVersion = %d, want 1", res.ConfigVersion)
	}
	if ch, tb, rt := syncCounts(t, pool); ch != 1 || tb != 1 || rt != 1 {
		t.Errorf("counts after apply = %d/%d/%d, want 1/1/1", ch, tb, rt)
	}
}

func TestM2Explain_FilterSeqScanWarning_Indexed(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public.big_idx (id int PRIMARY KEY, store_id text NOT NULL)`)
	plancheckExec(t, pool, `INSERT INTO public.big_idx (id, store_id)
		SELECT g, 'store-' || (g % 10) FROM generate_series(1, 200000) AS g`)
	plancheckExec(t, pool, `CREATE INDEX big_idx_store_id_idx ON public.big_idx (store_id)`)
	plancheckExec(t, pool, `ANALYZE public.big_idx`)

	f := explainBigConfig("public.big_idx")
	problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
	if err != nil {
		t.Fatalf("CheckDesired: %v", err)
	}
	assertProblems(t, problems, nil)
}

// A filter accepted at runtime must not fail the table-filter EXPLAIN merely
// because :target immediately follows a word or number. Before bindTargetParameter
// added token-boundary spaces, "AND:target" became "AND$1::text".
func TestM2Explain_BoundaryFilterNoFalseInvalidSQL(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public.big_boundary (id int PRIMARY KEY, store_id text NOT NULL)`)
	plancheckExec(t, pool, `INSERT INTO public.big_boundary (id, store_id)
		SELECT g, 'store-' || (g % 10) FROM generate_series(1, 200000) AS g`)
	plancheckExec(t, pool, `ANALYZE public.big_boundary`)

	f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.big_boundary:
    channel: c
routes:
  - tables: [public.big_boundary]
    flows: [hub->store]
    filter: "o.row_data->>'store_id' = :target AND:target IS NOT NULL"
`))
	if err != nil {
		t.Fatalf("syncconf.Parse: %v", err)
	}
	problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
	if err != nil {
		t.Fatalf("CheckDesired: %v", err)
	}
	assertProblems(t, problems, []wantProblem{{
		severity: admin.SeverityWarning,
		code:     "filter_seq_scan_warning",
		table:    "public.big_boundary",
		contains: []string{"route filter on public.big_boundary has no supporting index (store_id)"},
	}})
}

// A filter without :target has no $1 placeholder in the per-table EXPLAIN
// query. On the large-table seq-scan-warning path, admin plan must execute that
// EXPLAIN with no arguments instead of failing with "expected 0 arguments, got
// 1"; a filter with :target must still bind the plan-check argument.
func TestM2Explain_NoTargetFilterSeqScanWarning(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name   string
		table  string
		filter string
	}{
		{
			name:   "without target",
			table:  "public.big_no_target",
			filter: `o.row_data->>'store_id' = 'store-1'`,
		},
		{
			name:   "with target",
			table:  "public.big_with_target",
			filter: `o.row_data->>'store_id' = :target`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, "hub")
			plancheckExec(t, pool, `CREATE TABLE `+tc.table+` (id int PRIMARY KEY, store_id text NOT NULL)`)
			plancheckExec(t, pool, `INSERT INTO `+tc.table+` (id, store_id)
				SELECT g, 'store-' || (g % 10) FROM generate_series(1, 200000) AS g`)
			plancheckExec(t, pool, `ANALYZE `+tc.table)

			f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  ` + tc.table + `:
    channel: c
routes:
  - tables: [` + tc.table + `]
    flows: [hub->store]
    filter: "` + tc.filter + `"
`))
			if err != nil {
				t.Fatalf("syncconf.Parse: %v", err)
			}
			problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
			if err != nil {
				t.Fatalf("CheckDesired: %v", err)
			}
			assertProblems(t, problems, []wantProblem{{
				severity: admin.SeverityWarning,
				code:     "filter_seq_scan_warning",
				table:    tc.table,
				contains: []string{"route filter on " + tc.table + " has no supporting index (store_id)"},
			}})
		})
	}
}

// A legal table name may contain the {{filter}} placeholder text. The
// seq-scan warning path builds a per-table EXPLAIN query; it must substitute
// the table and filter in one pass so the table name is not rewritten into a
// syntax error reported as filter_invalid_sql.
func TestM2Explain_TableFilterPlaceholderInTableName(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public."x{{filter}}y" (id int PRIMARY KEY, store_id text NOT NULL)`)
	plancheckExec(t, pool, `INSERT INTO public."x{{filter}}y" (id, store_id)
		SELECT g, 'store-' || (g % 10) FROM generate_series(1, 100001) AS g`)
	plancheckExec(t, pool, `ANALYZE public."x{{filter}}y"`)

	f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  "public.x{{filter}}y":
    channel: c
routes:
  - tables: ["public.x{{filter}}y"]
    flows: [hub->store]
    filter: "o.row_data->>'store_id' = :target"
`))
	if err != nil {
		t.Fatalf("syncconf.Parse: %v", err)
	}
	problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
	if err != nil {
		t.Fatalf("CheckDesired: %v", err)
	}
	assertProblems(t, problems, []wantProblem{{
		severity: admin.SeverityWarning,
		code:     "filter_seq_scan_warning",
		table:    "public.x{{filter}}y",
		contains: []string{"route filter on public.x{{filter}}y has no supporting index (store_id)"},
	}})

	res, err := admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("Apply with warning: %v", err)
	}
	if res.ConfigVersion != 1 {
		t.Errorf("ConfigVersion = %d, want 1", res.ConfigVersion)
	}
}

// TestM2Explain_StandardStringsOffBackslashFilter: the route-filter EXPLAIN
// transactions embed table names and filter literals as SQL string literals. A
// filter literal ending in a backslash is valid under
// standard_conforming_strings=on but leaves the quote escaped under off, so
// EXPLAIN reports a false filter_invalid_sql. The explain transaction must pin
// standard_conforming_strings=on before running either generated query.
func TestM2Explain_StandardStringsOffBackslashFilter(t *testing.T) {
	ctx := context.Background()

	t.Run("outbox and table filter explain", func(t *testing.T) {
		base := testutil.NewMigratedDB(t, "hub")
		plancheckExec(t, base, `CREATE TABLE public.explain_bs_small (id int PRIMARY KEY, store_id text NOT NULL, note text NOT NULL)`)
		pool := conflictPoolWithStandardStringsOff(t, base)

		f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.explain_bs_small:
    channel: c
routes:
  - tables: [public.explain_bs_small]
    flows: [hub->store]
    filter: "o.row_data->>'store_id' = :target AND o.row_data->>'note' = 'x\\'"
`))
		if err != nil {
			t.Fatalf("syncconf.Parse: %v", err)
		}
		problems, err := admin.Plan(ctx, pool, f)
		if err != nil {
			t.Fatalf("Plan with standard_conforming_strings=off: %v", err)
		}
		assertProblems(t, problems.Problems, nil)

		res, err := admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
		if err != nil {
			t.Fatalf("Apply with standard_conforming_strings=off: %v", err)
		}
		if res.ConfigVersion != 1 {
			t.Errorf("ConfigVersion = %d, want 1", res.ConfigVersion)
		}
	})

	t.Run("table filter seq scan warning", func(t *testing.T) {
		base := testutil.NewMigratedDB(t, "hub")
		plancheckExec(t, base, `CREATE TABLE public.explain_bs_big (id int PRIMARY KEY, store_id text NOT NULL, note text NOT NULL)`)
		plancheckExec(t, base, `INSERT INTO public.explain_bs_big (id, store_id, note)
			SELECT g, 'store-' || (g % 10), 'n' FROM generate_series(1, 200000) AS g`)
		plancheckExec(t, base, `ANALYZE public.explain_bs_big`)
		pool := conflictPoolWithStandardStringsOff(t, base)

		f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.explain_bs_big:
    channel: c
routes:
  - tables: [public.explain_bs_big]
    flows: [hub->store]
    filter: "o.row_data->>'store_id' = :target AND o.row_data->>'note' = 'x\\'"
`))
		if err != nil {
			t.Fatalf("syncconf.Parse: %v", err)
		}
		problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
		if err != nil {
			t.Fatalf("CheckDesired with standard_conforming_strings=off: %v", err)
		}
		assertProblems(t, problems, []wantProblem{{
			severity: admin.SeverityWarning,
			code:     "filter_seq_scan_warning",
			table:    "public.explain_bs_big",
			contains: []string{"route filter on public.explain_bs_big has no supporting index (store_id, note)"},
		}})
	})
}

func TestM2Explain_LWWColumnsMissing(t *testing.T) {
	ctx := context.Background()

	t.Run("missing columns refuse apply", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, "hub")
		plancheckExec(t, pool, `CREATE TABLE public.cust_missing (id int PRIMARY KEY, name text)`)
		f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.cust_missing:
    channel: c
routes:
  - tables: [public.cust_missing]
    flows: [store->hub, hub->store, store->store]
    lww: true
`))
		if err != nil {
			t.Fatalf("syncconf.Parse: %v", err)
		}
		problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
		if err != nil {
			t.Fatalf("CheckDesired: %v", err)
		}
		assertProblems(t, problems, []wantProblem{
			{severity: admin.SeverityError, code: "lww_columns_missing", table: "public.cust_missing", contains: []string{"updated_at"}},
			{severity: admin.SeverityError, code: "lww_columns_missing", table: "public.cust_missing", contains: []string{"updated_by"}},
			{severity: admin.SeverityError, code: "lww_columns_missing", table: "public.cust_missing", contains: []string{"deleted_at"}},
		})

		_, err = admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
		if !errors.Is(err, admin.ErrPlanErrors) {
			t.Fatalf("Apply error = %v, want errors.Is(err, admin.ErrPlanErrors)", err)
		}
		if v := syncVersion(t, pool); v != 0 {
			t.Errorf("config_version after refused apply = %d, want 0", v)
		}
	})

	t.Run("wrong type or nullable", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, "hub")
		plancheckExec(t, pool, `CREATE TABLE public.cust_bad (
			id int PRIMARY KEY,
			updated_at text NOT NULL,
			updated_by text,
			deleted_at date
		)`)
		f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.cust_bad:
    channel: c
routes:
  - tables: [public.cust_bad]
    flows: [store->hub, hub->store, store->store]
    lww: true
`))
		if err != nil {
			t.Fatalf("syncconf.Parse: %v", err)
		}
		problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
		if err != nil {
			t.Fatalf("CheckDesired: %v", err)
		}
		assertProblems(t, problems, []wantProblem{
			{severity: admin.SeverityError, code: "lww_columns_missing", table: "public.cust_bad", contains: []string{"updated_at"}},
			{severity: admin.SeverityError, code: "lww_columns_missing", table: "public.cust_bad", contains: []string{"updated_by"}},
			{severity: admin.SeverityError, code: "lww_columns_missing", table: "public.cust_bad", contains: []string{"deleted_at"}},
		})
	})

	t.Run("mixed case columns are missing", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, "hub")
		plancheckExec(t, pool, `CREATE TABLE public.cust_case (
			id int PRIMARY KEY,
			"Updated_At" timestamptz NOT NULL,
			"Updated_By" text NOT NULL,
			"Deleted_At" timestamptz
		)`)
		f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.cust_case:
    channel: c
routes:
  - tables: [public.cust_case]
    flows: [store->hub, hub->store, store->store]
    lww: true
`))
		if err != nil {
			t.Fatalf("syncconf.Parse: %v", err)
		}
		problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
		if err != nil {
			t.Fatalf("CheckDesired: %v", err)
		}
		assertProblems(t, problems, []wantProblem{
			{severity: admin.SeverityError, code: "lww_columns_missing", table: "public.cust_case", contains: []string{"updated_at"}},
			{severity: admin.SeverityError, code: "lww_columns_missing", table: "public.cust_case", contains: []string{"updated_by"}},
			{severity: admin.SeverityError, code: "lww_columns_missing", table: "public.cust_case", contains: []string{"deleted_at"}},
		})
		_, err = admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
		if !errors.Is(err, admin.ErrPlanErrors) {
			t.Fatalf("Apply error = %v, want errors.Is(err, admin.ErrPlanErrors)", err)
		}
		if v := syncVersion(t, pool); v != 0 {
			t.Errorf("config_version after refused apply = %d, want 0", v)
		}
	})

	t.Run("complete columns apply", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, "hub")
		plancheckExec(t, pool, `CREATE TABLE public.cust_ok (
			id int PRIMARY KEY,
			updated_at timestamptz NOT NULL,
			updated_by text NOT NULL,
			deleted_at timestamptz
		)`)
		f, err := syncconf.Parse([]byte(`version: 1
channels:
  c: {}
tables:
  public.cust_ok:
    channel: c
routes:
  - tables: [public.cust_ok]
    flows: [store->hub, hub->store, store->store]
    lww: true
`))
		if err != nil {
			t.Fatalf("syncconf.Parse: %v", err)
		}
		problems, err := admin.CheckDesired(ctx, pool, f.Normalize())
		if err != nil {
			t.Fatalf("CheckDesired: %v", err)
		}
		assertProblems(t, problems, nil)
		res, err := admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
		if err != nil {
			t.Fatalf("Apply lww config: %v", err)
		}
		if res.ConfigVersion != 1 {
			t.Errorf("ConfigVersion = %d, want 1", res.ConfigVersion)
		}
	})
}
