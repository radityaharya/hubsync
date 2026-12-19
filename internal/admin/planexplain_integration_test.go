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
