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

// bindTargetParameter must keep the substituted expression a token of its own,
// matching load.RewriteFilter and route.substituteTarget. Without a separating
// space "AND:target" became "AND$1::text", which PostgreSQL lexes as the
// identifier "and$1" followed by "::text".
func TestM2Explain_BindTargetParameterTokenBoundaries(t *testing.T) {
	cases := []struct {
		name, expr, want string
	}{
		{
			name: "basic unchanged",
			expr: `o.row_data->>'store_id' = :target AND o.op = 'I'`,
			want: `o.row_data->>'store_id' = $1::text AND o.op = 'I'`,
		},
		{
			name: "keyword before target",
			expr: `o.row_data->>'store_id' = :target AND:target IS NULL`,
			want: `o.row_data->>'store_id' = $1::text AND $1::text IS NULL`,
		},
		{
			name: "number before target",
			expr: `o.op = 'I' AND 1:target`,
			want: `o.op = 'I' AND 1 $1::text`,
		},
		{
			name: "literal before target",
			expr: `o.op = 'I' AND 'a':target`,
			want: `o.op = 'I' AND 'a' $1::text`,
		},
		{
			name: "literal after target",
			expr: `o.row_data->>'x' = :target'abc'`,
			want: `o.row_data->>'x' = $1::text 'abc'`,
		},
		{
			name: "two targets",
			expr: `o.row_data->>'x' = :target:target`,
			want: `o.row_data->>'x' = $1::text $1::text`,
		},
		{
			name: "inside string literal untouched",
			expr: `o.row_data->>'x' = ':target' AND o.row_data->>'store_id' = :target`,
			want: `o.row_data->>'x' = ':target' AND o.row_data->>'store_id' = $1::text`,
		},
		{
			name: "cast unchanged",
			expr: `(o.row_data->>'store_id')::text = :target::text`,
			want: `(o.row_data->>'store_id')::text = $1::text::text`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := bindTargetParameter(tc.expr)
			if err != nil {
				t.Fatalf("bindTargetParameter(%q): %v", tc.expr, err)
			}
			if got != tc.want {
				t.Errorf("bindTargetParameter(%q)\n got %q\nwant %q", tc.expr, got, tc.want)
			}
			if strings.Contains(got, "AND$1") || strings.Contains(got, "1$1") {
				t.Errorf("bindTargetParameter glued token to $1: %q", got)
			}
		})
	}
}

func TestM2Explain_TableFilterQueryTokenBoundaries(t *testing.T) {
	q, err := tableFilterExplainQuery("public.Price",
		`o.row_data->>'store_id' = :target AND:target IS NULL`)
	if err != nil {
		t.Fatalf("tableFilterExplainQuery: %v", err)
	}
	if !strings.Contains(q, `"public"."Price"`) ||
		!strings.Contains(q, "AND $1::text IS NULL") ||
		!strings.Contains(q, "= $1::text AND") {
		t.Errorf("tableFilterExplainQuery = %q", q)
	}
	if strings.Contains(q, "AND$1") {
		t.Errorf("tableFilterExplainQuery glued token to $1: %q", q)
	}
}

// A legal identifier may itself contain placeholder text such as {{filter}},
// and must be substituted in one pass so the filter is not inserted inside the
// quoted table identifier and the WHERE placeholder is not left behind.
func TestM2Explain_TableFilterQueryDoesNotRescanIdentifiers(t *testing.T) {
	q, err := tableFilterExplainQuery("public.x{{filter}}y",
		`o.row_data->>'store_id' = :target`)
	if err != nil {
		t.Fatalf("tableFilterExplainQuery: %v", err)
	}
	if !strings.Contains(q, `"public"."x{{filter}}y"`) {
		t.Errorf("tableFilterExplainQuery corrupted table identifier: %q", q)
	}
	if !strings.Contains(q, "WHERE (o.row_data->>'store_id' = $1::text)") {
		t.Errorf("tableFilterExplainQuery lost filter placeholder: %q", q)
	}
	if strings.Contains(q, "WHERE ({{filter}})") {
		t.Errorf("tableFilterExplainQuery left placeholder behind: %q", q)
	}

	// Placeholder text in a filter literal must stay literal too.
	q, err = tableFilterExplainQuery("public.plain",
		`o.op = '{{table}}' AND o.row_data->>'store_id' = :target`)
	if err != nil {
		t.Fatalf("tableFilterExplainQuery filter placeholder: %v", err)
	}
	if !strings.Contains(q, `"public"."plain"`) || !strings.Contains(q, `o.op = '{{table}}'`) {
		t.Errorf("tableFilterExplainQuery rewrote filter literal: %q", q)
	}
}

// The per-table filter EXPLAIN only has a $1 placeholder when the filter uses
// :target. Passing an argument to a query with no placeholder fails before
// PostgreSQL runs it ("expected 0 arguments, got 1"); a no-:target filter on
// the seq-scan-warning path must execute with no arguments.
func TestM2Explain_TableFilterExplainArgsMatchPlaceholder(t *testing.T) {
	const seqPlan = `[{"Plan":{"Node Type":"Seq Scan","Relation Name":"price","Schema":"public"}}]`
	const resultPlan = `[{"Plan":{"Node Type":"Result"}}]`
	cases := []struct {
		name     string
		filter   string
		wantArgs int
	}{
		{name: "without target", filter: `o.row_data->>'store_id' = 'store-1'`, wantArgs: 0},
		{name: "with target", filter: `o.row_data->>'store_id' = :target`, wantArgs: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := explainRouteDesired("public.price", "hub", "store", tc.filter, false)
			store := &fakeExplainStore{
				columns: map[string][]tableColumn{
					"public.price": {{Name: "store_id", Type: "text", NotNull: true}},
				},
				stats: map[string]tableStat{"public.price": {RelTuples: 200000}},
				explainFn: func(_ context.Context, query string, args ...any) (string, error) {
					if strings.Contains(query, "hs_outbox") {
						return resultPlan, nil
					}
					if strings.Contains(query, "$1") {
						if len(args) != 1 {
							return "", errors.New("query with $1 needs one argument")
						}
					} else if len(args) != 0 {
						return "", errors.New("expected 0 arguments, got 1")
					}
					return seqPlan, nil
				},
			}
			problems, err := checkPlanExplainWith(context.Background(), store, d, explainRelations("public.price"))
			if err != nil {
				t.Fatalf("checkPlanExplainWith: %v", err)
			}
			if len(problems) != 1 || problems[0].Code != "filter_seq_scan_warning" {
				t.Fatalf("problems = %+v, want one filter_seq_scan_warning", problems)
			}
			appCalls := 0
			for _, c := range store.explainCalls {
				if strings.Contains(c.query, "hs_outbox") {
					continue
				}
				appCalls++
				if len(c.args) != tc.wantArgs {
					t.Errorf("application EXPLAIN args = %#v, want %d", c.args, tc.wantArgs)
				}
			}
			if appCalls != 1 {
				t.Fatalf("application EXPLAIN calls = %d, want 1", appCalls)
			}
		})
	}
}

func containsSub(s, sub string) bool {
	return strings.Contains(s, sub)
}
