package admin

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"hubsync/internal/syncconf"
)

type explainCall struct {
	query string
	args  []any
}

type fakeExplainStore struct {
	columns      map[string][]tableColumn
	stats        map[string]tableStat
	explainFn    func(ctx context.Context, query string, args ...any) (string, error)
	explainCalls []explainCall
}

func (f *fakeExplainStore) tableColumns(context.Context, []string, []string) (map[string][]tableColumn, error) {
	return f.columns, nil
}

func (f *fakeExplainStore) tableStats(context.Context, []string, []string) (map[string]tableStat, error) {
	return f.stats, nil
}

func (f *fakeExplainStore) explain(ctx context.Context, query string, args ...any) (string, error) {
	f.explainCalls = append(f.explainCalls, explainCall{query: query, args: append([]any(nil), args...)})
	if f.explainFn != nil {
		return f.explainFn(ctx, query, args...)
	}
	return `[{"Plan":{"Node Type":"Result"}}]`, nil
}

func explainRouteDesired(table, from, to, filter string, lww bool) syncconf.Desired {
	return syncconf.Desired{
		Channels: []syncconf.ChannelRow{{Channel: "c", Priority: 100, MaxRows: 20000, MaxBytes: 33554432, Enabled: true}},
		Tables:   []syncconf.TableRow{{Table: table, Channel: "c", Capture: "row"}},
		Routes: []syncconf.RouteRow{{
			Table: table, FromGroup: from, ToGroup: to, Filter: filter, LWW: lww, Enabled: true,
		}},
	}
}

func explainRelations(tables ...string) map[string]relationInfo {
	out := make(map[string]relationInfo, len(tables))
	for _, t := range tables {
		out[t] = relationInfo{present: true, relkind: "r"}
	}
	return out
}

func TestM2Explain_FilterInvalidSQL(t *testing.T) {
	const secret = "SECRET-ROW-VALUE"
	d := explainRouteDesired("public.price", "hub", "store",
		`o.row_data->>'store_id' = :target AND o.op <> 'SECRET-ROW-VALUE'`, false)
	rels := explainRelations("public.price")

	tests := []struct {
		name         string
		explainErr   error
		wantProblems int
		wantErr      bool
		contains     []string
	}{
		{
			name:         "syntax error becomes filter problem",
			explainErr:   &pgconn.PgError{Severity: "ERROR", Code: "42601", Message: `syntax error at or near "="`},
			wantProblems: 1,
			contains:     []string{"public.price:hub->store", `syntax error at or near "="`},
		},
		{
			name:         "undefined column type error becomes filter problem",
			explainErr:   &pgconn.PgError{Severity: "ERROR", Code: "42883", Message: "operator does not exist: integer = boolean"},
			wantProblems: 1,
			contains:     []string{"public.price:hub->store", "operator does not exist: integer = boolean"},
		},
		{
			name:       "non-postgres error is returned",
			explainErr: errors.New("connection reset"),
			wantErr:    true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeExplainStore{
				columns: map[string][]tableColumn{
					"public.price": {{Name: "store_id", Type: "text", NotNull: true}},
				},
				stats: map[string]tableStat{
					"public.price": {RelTuples: 10},
				},
				explainFn: func(context.Context, string, ...any) (string, error) {
					return "", tc.explainErr
				},
			}
			problems, err := checkPlanExplainWith(context.Background(), store, d, rels)
			if tc.wantErr {
				if err == nil {
					t.Fatal("checkPlanExplainWith error = nil, want error")
				}
				if !containsSub(err.Error(), "connection reset") {
					t.Errorf("error = %q, want it to contain connection reset", err.Error())
				}
				return
			}
			if err != nil {
				t.Fatalf("checkPlanExplainWith: %v", err)
			}
			if len(problems) != tc.wantProblems {
				t.Fatalf("problems = %+v, want %d", problems, tc.wantProblems)
			}
			for _, p := range problems {
				if p.Severity != SeverityError || p.Code != "filter_invalid_sql" || p.Table != "public.price" {
					t.Errorf("problem = %+v, want error filter_invalid_sql on public.price", p)
				}
				for _, sub := range tc.contains {
					if !strings.Contains(p.Message, sub) {
						t.Errorf("message = %q, want substring %q", p.Message, sub)
					}
				}
				if strings.Contains(p.Message, secret) {
					t.Errorf("message = %q, must not contain filter literal %q", p.Message, secret)
				}
			}
			if len(store.explainCalls) == 0 {
				t.Fatal("EXPLAIN was not called")
			}
			first := store.explainCalls[0]
			if !strings.Contains(first.query, "hs_outbox") {
				t.Errorf("EXPLAIN query = %q, want hs_outbox", first.query)
			}
			if len(first.args) != 1 || first.args[0] != "plan-check" {
				t.Errorf("EXPLAIN args = %#v, want [plan-check]", first.args)
			}
		})
	}
}

func TestM2Explain_FilterUnknownColumn(t *testing.T) {
	const secret = "SECRET-ROW-VALUE"
	tests := []struct {
		name       string
		table      string
		filter     string
		columns    []tableColumn
		wantCols   []string
		wantCode   string
		wantAbsent []string
	}{
		{
			name:       "row_data typo",
			table:      "public.price",
			filter:     `o.row_data->>'store_id' = :target AND o.row_data->>'note' <> 'SECRET-ROW-VALUE'`,
			columns:    []tableColumn{{Name: "product_id", Type: "uuid", NotNull: true}},
			wantCols:   []string{"store_id", "note"},
			wantCode:   "filter_unknown_column",
			wantAbsent: []string{secret},
		},
		{
			name:     "known row_data column",
			table:    "public.price",
			filter:   `o.row_data->>'store_id' = :target`,
			columns:  []tableColumn{{Name: "store_id", Type: "text", NotNull: true}},
			wantCode: "",
		},
		{
			name:     "pk typo",
			table:    "public.price",
			filter:   `o.pk->>'product_id' = :target`,
			columns:  []tableColumn{{Name: "price_id", Type: "int", NotNull: true}},
			wantCols: []string{"product_id"},
			wantCode: "filter_unknown_column",
		},
		{
			name:     "row_data key is case sensitive",
			table:    "public.price",
			filter:   `o.row_data->>'Store_Id' = :target`,
			columns:  []tableColumn{{Name: "store_id", Type: "text", NotNull: true}},
			wantCols: []string{"Store_Id"},
			wantCode: "filter_unknown_column",
		},
		{
			name:     "quoted mixed case column matches exact key",
			table:    "public.price",
			filter:   `o.row_data->>'Store_Id' = :target`,
			columns:  []tableColumn{{Name: "Store_Id", Type: "text", NotNull: true}},
			wantCode: "",
		},
		{
			name:     "parenthesized row_data typo",
			table:    "public.price",
			filter:   `(o.row_data)->>'store_id' = :target`,
			columns:  []tableColumn{{Name: "product_id", Type: "uuid", NotNull: true}},
			wantCols: []string{"store_id"},
			wantCode: "filter_unknown_column",
		},
		{
			name:     "cast parenthesized row_data typo",
			table:    "public.price",
			filter:   `(o.row_data::text)->>'store_id' = :target`,
			columns:  []tableColumn{{Name: "product_id", Type: "uuid", NotNull: true}},
			wantCols: []string{"store_id"},
			wantCode: "filter_unknown_column",
		},
		{
			name:     "postfix cast row_data typo",
			table:    "public.price",
			filter:   `o.row_data::text->>'store_id' = :target`,
			columns:  []tableColumn{{Name: "product_id", Type: "uuid", NotNull: true}},
			wantCols: []string{"store_id"},
			wantCode: "filter_unknown_column",
		},
		{
			name:     "CAST expression typo",
			table:    "public.price",
			filter:   `CAST(o.row_data AS text)->>'store_id' = :target`,
			columns:  []tableColumn{{Name: "product_id", Type: "uuid", NotNull: true}},
			wantCols: []string{"store_id"},
			wantCode: "filter_unknown_column",
		},
		{
			name:     "parenthesized pk typo",
			table:    "public.price",
			filter:   `(o.pk)->>'product_id' = :target`,
			columns:  []tableColumn{{Name: "price_id", Type: "int", NotNull: true}},
			wantCols: []string{"product_id"},
			wantCode: "filter_unknown_column",
		},
		{
			name:     "cast parenthesized known column",
			table:    "public.price",
			filter:   `(o.row_data::text)->>'store_id' = :target`,
			columns:  []tableColumn{{Name: "store_id", Type: "text", NotNull: true}},
			wantCode: "",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := explainRouteDesired(tc.table, "hub", "store", tc.filter, false)
			store := &fakeExplainStore{
				columns: map[string][]tableColumn{tc.table: tc.columns},
				stats:   map[string]tableStat{tc.table: {RelTuples: 10}},
			}
			problems, err := checkPlanExplainWith(context.Background(), store, d, explainRelations(tc.table))
			if err != nil {
				t.Fatalf("checkPlanExplainWith: %v", err)
			}
			if tc.wantCode == "" {
				if len(problems) != 0 {
					t.Fatalf("problems = %+v, want none", problems)
				}
				return
			}
			if len(problems) != len(tc.wantCols) {
				t.Fatalf("problems = %+v, want %d", problems, len(tc.wantCols))
			}
			for i, p := range problems {
				if p.Severity != SeverityError || p.Code != tc.wantCode || p.Table != tc.table {
					t.Errorf("problem = %+v, want error %s on %s", p, tc.wantCode, tc.table)
				}
				if !strings.Contains(p.Message, tc.wantCols[i]) {
					t.Errorf("message = %q, want column %q", p.Message, tc.wantCols[i])
				}
				for _, absent := range tc.wantAbsent {
					if strings.Contains(p.Message, absent) {
						t.Errorf("message = %q, must not contain %q", p.Message, absent)
					}
				}
			}
		})
	}
}

func TestM2Explain_TableFilterNoTargetPassesZeroArgs(t *testing.T) {
	d := explainRouteDesired("public.price", "hub", "store", `o.row_data->>'active' = 'true'`, false)
	store := &fakeExplainStore{
		columns: map[string][]tableColumn{
			"public.price": {{Name: "active", Type: "boolean", NotNull: true}},
		},
		stats: map[string]tableStat{
			"public.price": {RelTuples: 200000},
		},
	}
	if _, err := checkPlanExplainWith(context.Background(), store, d, explainRelations("public.price")); err != nil {
		t.Fatalf("checkPlanExplainWith: %v", err)
	}
	if len(store.explainCalls) != 2 {
		t.Fatalf("explainCalls = %d, want 2 (outbox + table)", len(store.explainCalls))
	}
	if got := len(store.explainCalls[0].args); got != 1 {
		t.Fatalf("outbox EXPLAIN args = %d, want 1", got)
	}
	if got := len(store.explainCalls[1].args); got != 0 {
		t.Fatalf("table EXPLAIN args without :target = %d, want 0 (query=%s)", got, store.explainCalls[1].query)
	}
}

func TestM2Explain_FilterSeqScanWarning(t *testing.T) {
	const resultPlan = `[{"Plan":{"Node Type":"Result"}}]`
	seqPlan := func(relation string) string {
		return `[{"Plan":{"Node Type":"Seq Scan","Relation Name":"` + relation + `","Schema":"public"}}]`
	}
	tests := []struct {
		name        string
		filter      string
		stat        tableStat
		tablePlan   string
		wantWarn    bool
		wantColumns []string
	}{
		{
			name:        "large unindexed seq scan warns",
			filter:      `o.row_data->>'store_id' = :target`,
			stat:        tableStat{RelTuples: 200000},
			tablePlan:   seqPlan("price"),
			wantWarn:    true,
			wantColumns: []string{"store_id"},
		},
		{
			name:      "index leading first filter column suppresses warning",
			filter:    `o.row_data->>'store_id' = :target`,
			stat:      tableStat{RelTuples: 200000, IndexFirstCols: []string{"", "store_id"}},
			tablePlan: seqPlan("price"),
		},
		{
			name:      "small table does not warn",
			filter:    `o.row_data->>'store_id' = :target`,
			stat:      tableStat{RelTuples: 1000},
			tablePlan: seqPlan("price"),
		},
		{
			name:      "exactly threshold does not warn",
			filter:    `o.row_data->>'store_id' = :target`,
			stat:      tableStat{RelTuples: 100000},
			tablePlan: seqPlan("price"),
		},
		{
			name:      "index scan plan does not warn",
			filter:    `o.row_data->>'store_id' = :target`,
			stat:      tableStat{RelTuples: 200000},
			tablePlan: `[{"Plan":{"Node Type":"Index Scan","Relation Name":"price"}}]`,
		},
		{
			name:        "nested seq scan warns",
			filter:      `o.row_data->>'store_id' = :target`,
			stat:        tableStat{RelTuples: 200000},
			tablePlan:   `[{"Plan":{"Node Type":"Nested Loop","Plans":[{"Node Type":"Seq Scan","Relation Name":"price"}]}}]`,
			wantWarn:    true,
			wantColumns: []string{"store_id"},
		},
		{
			name:      "seq scan on another relation does not warn",
			filter:    `o.row_data->>'store_id' = :target`,
			stat:      tableStat{RelTuples: 200000},
			tablePlan: seqPlan("other"),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := explainRouteDesired("public.price", "hub", "store", tc.filter, false)
			store := &fakeExplainStore{
				columns: map[string][]tableColumn{
					"public.price": {{Name: "store_id", Type: "text", NotNull: true}},
				},
				stats: map[string]tableStat{"public.price": tc.stat},
				explainFn: func(_ context.Context, query string, _ ...any) (string, error) {
					if strings.Contains(query, "hs_outbox") {
						return resultPlan, nil
					}
					return tc.tablePlan, nil
				},
			}
			problems, err := checkPlanExplainWith(context.Background(), store, d, explainRelations("public.price"))
			if err != nil {
				t.Fatalf("checkPlanExplainWith: %v", err)
			}
			if !tc.wantWarn {
				if len(problems) != 0 {
					t.Fatalf("problems = %+v, want none", problems)
				}
				return
			}
			if len(problems) != 1 {
				t.Fatalf("problems = %+v, want one warning", problems)
			}
			p := problems[0]
			if p.Severity != SeverityWarning || p.Code != "filter_seq_scan_warning" || p.Table != "public.price" {
				t.Errorf("problem = %+v, want warning filter_seq_scan_warning on public.price", p)
			}
			wantMsg := "route filter on public.price has no supporting index (" +
				strings.Join(tc.wantColumns, ", ") + "); initial loads will scan the whole table"
			if p.Message != wantMsg {
				t.Errorf("message = %q, want %q", p.Message, wantMsg)
			}
			var appQuery string
			for _, c := range store.explainCalls {
				if !strings.Contains(c.query, "hs_outbox") {
					appQuery = c.query
					if len(c.args) != 1 || c.args[0] != "plan-check" {
						t.Errorf("application EXPLAIN args = %#v, want [plan-check]", c.args)
					}
				}
			}
			if appQuery == "" {
				t.Fatal("application EXPLAIN was not called")
			}
			if !strings.Contains(appQuery, "$1::text") {
				t.Errorf("application EXPLAIN query = %q, want $1::text parameter", appQuery)
			}
			if !strings.Contains(appQuery, `"public"."price"`) {
				t.Errorf("application EXPLAIN query = %q, want quoted public.price", appQuery)
			}
		})
	}
}

func TestM2Explain_LWWColumnsMissing(t *testing.T) {
	tests := []struct {
		name     string
		lww      bool
		columns  []tableColumn
		wantCols []string
	}{
		{
			name: "missing updated_at and deleted_at",
			lww:  true,
			columns: []tableColumn{
				{Name: "updated_by", Type: "text", NotNull: true},
			},
			wantCols: []string{"updated_at", "deleted_at"},
		},
		{
			name: "all required columns present",
			lww:  true,
			columns: []tableColumn{
				{Name: "updated_at", Type: "timestamptz", NotNull: true},
				{Name: "updated_by", Type: "text", NotNull: true},
				{Name: "deleted_at", Type: "timestamptz", NotNull: false},
			},
		},
		{
			name: "wrong type and nullable",
			lww:  true,
			columns: []tableColumn{
				{Name: "updated_at", Type: "text", NotNull: true},
				{Name: "updated_by", Type: "text", NotNull: false},
				{Name: "deleted_at", Type: "timestamptz", NotNull: false},
			},
			wantCols: []string{"updated_at", "updated_by"},
		},
		{
			name: "non lww route does not require columns",
			lww:  false,
			columns: []tableColumn{
				{Name: "id", Type: "int", NotNull: true},
			},
		},
		{
			name: "mixed case lww column names are missing",
			lww:  true,
			columns: []tableColumn{
				{Name: "Updated_At", Type: "timestamptz", NotNull: true},
				{Name: "Updated_By", Type: "text", NotNull: true},
				{Name: "Deleted_At", Type: "timestamptz", NotNull: false},
			},
			wantCols: []string{"updated_at", "updated_by", "deleted_at"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := explainRouteDesired("public.customer", "store", "hub", "", tc.lww)
			// Three expanded LWW routes share the same table; checks must not
			// duplicate the missing column problems.
			if tc.lww {
				d.Routes = append(d.Routes,
					syncconf.RouteRow{Table: "public.customer", FromGroup: "hub", ToGroup: "store", LWW: true, Enabled: true},
					syncconf.RouteRow{Table: "public.customer", FromGroup: "store", ToGroup: "store", LWW: true, Enabled: true},
				)
			}
			store := &fakeExplainStore{
				columns: map[string][]tableColumn{"public.customer": tc.columns},
				stats:   map[string]tableStat{"public.customer": {RelTuples: 1}},
			}
			problems, err := checkPlanExplainWith(context.Background(), store, d, explainRelations("public.customer"))
			if err != nil {
				t.Fatalf("checkPlanExplainWith: %v", err)
			}
			if len(problems) != len(tc.wantCols) {
				t.Fatalf("problems = %+v, want %d", problems, len(tc.wantCols))
			}
			for _, p := range problems {
				if p.Severity != SeverityError || p.Code != "lww_columns_missing" || p.Table != "public.customer" {
					t.Errorf("problem = %+v, want error lww_columns_missing on public.customer", p)
				}
				found := false
				for _, col := range tc.wantCols {
					if strings.Contains(p.Message, col) {
						found = true
						break
					}
				}
				if !found {
					t.Errorf("message = %q, want one of %v", p.Message, tc.wantCols)
				}
			}
		})
	}
}

func TestPlanExplain_CompositePKPassedToTableQuery(t *testing.T) {
	d := explainRouteDesired("public.items", "hub", "store", `o.pk->>'store_id' = :target`, false)
	rels := map[string]relationInfo{
		"public.items": {present: true, relkind: "r", pkCols: []string{"tenant_id", "store_id"}},
	}
	store := &fakeExplainStore{
		columns: map[string][]tableColumn{
			"public.items": {
				{Name: "tenant_id", Type: "text", NotNull: true},
				{Name: "store_id", Type: "text", NotNull: true},
			},
		},
		stats: map[string]tableStat{
			"public.items": {RelTuples: 200000, IndexFirstCols: []string{"tenant_id"}},
		},
		explainFn: func(_ context.Context, query string, _ ...any) (string, error) {
			if strings.Contains(query, "hs_outbox") {
				return `[{"Plan":{"Node Type":"Result"}}]`, nil
			}
			return `[{"Plan":{"Node Type":"Seq Scan","Relation Name":"items","Schema":"public"}}]`, nil
		},
	}
	problems, err := checkPlanExplainWith(context.Background(), store, d, rels)
	if err != nil {
		t.Fatalf("checkPlanExplainWith: %v", err)
	}
	if len(problems) != 1 || problems[0].Code != "filter_seq_scan_warning" {
		t.Fatalf("problems = %+v, want one filter_seq_scan_warning", problems)
	}
	var appQuery string
	for _, c := range store.explainCalls {
		if !strings.Contains(c.query, "hs_outbox") {
			appQuery = c.query
		}
	}
	wantPK := `jsonb_build_object('tenant_id', t."tenant_id", 'store_id', t."store_id") AS pk`
	if !strings.Contains(appQuery, wantPK) {
		t.Errorf("application EXPLAIN query = %q, want %q", appQuery, wantPK)
	}
}

func containsSub(s, sub string) bool {
	return strings.Contains(s, sub)
}
