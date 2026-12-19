package admin

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/config"
	"hubsync/internal/syncconf"
)

func TestAdminPlanErrorHelpers(t *testing.T) {
	errP := Problem{Severity: SeverityError, Code: "table_missing", Table: "public.a", Message: "missing"}
	warnP := Problem{Severity: SeverityWarning, Code: "table_no_route", Table: "public.b", Message: "no route"}

	if hasErrorProblems(nil) {
		t.Error("hasErrorProblems(nil) = true, want false")
	}
	if hasErrorProblems([]Problem{warnP}) {
		t.Error("hasErrorProblems(warning only) = true, want false")
	}
	if !hasErrorProblems([]Problem{warnP, errP}) {
		t.Error("hasErrorProblems(mixed) = false, want true")
	}
	if got := planProblemError([]Problem{warnP}); got != nil {
		t.Errorf("planProblemError(warnings) = %v, want nil", got)
	}
	err := planProblemError([]Problem{warnP, errP})
	if err == nil {
		t.Fatal("planProblemError(mixed) = nil, want *PlanError")
	}
	pe, ok := err.(*PlanError)
	if !ok {
		t.Fatalf("planProblemError type = %T, want *PlanError", err)
	}
	if len(pe.Problems) != 1 || pe.Problems[0] != errP {
		t.Errorf("PlanError.Problems = %+v, want only the error problem", pe.Problems)
	}
	if !errors.Is(err, ErrPlanErrors) {
		t.Errorf("errors.Is(PlanError, ErrPlanErrors) = false")
	}
	if !strings.Contains(pe.Error(), ErrPlanErrors.Error()) || !strings.Contains(pe.Error(), errP.String()) {
		t.Errorf("PlanError.Error() = %q", pe.Error())
	}
	if pe.Unwrap() != ErrPlanErrors {
		t.Errorf("PlanError.Unwrap() = %v, want ErrPlanErrors", pe.Unwrap())
	}
}

func TestAdminPlanExplainParsingHelpers(t *testing.T) {
	pathCases := []struct {
		in   string
		want string
	}{
		{"store_id", "store_id"},
		{"{store_id,0}", "store_id"},
		{`{"store,id",0}`, "store,id"},
		{`{"a,b"}`, "a,b"},
		{"{a}", "a"},
		{"{}", ""},
		{"  a  ", "a"},
	}
	for _, tc := range pathCases {
		if got := firstPathComponent(tc.in); got != tc.want {
			t.Errorf("firstPathComponent(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	literalCases := []struct {
		in      string
		wantVal string
		wantOk  bool
	}{
		{`'abc'`, "abc", true},
		{`'it''s'`, "it's", true},
		{`''`, "", true},
		{`'unclosed`, "", false},
		{`abc`, "", false},
		{``, "", false},
	}
	for _, tc := range literalCases {
		got, _, ok := parseFilterStringLiteral(tc.in)
		if got != tc.wantVal || ok != tc.wantOk {
			t.Errorf("parseFilterStringLiteral(%q) = (%q, %v), want (%q, %v)", tc.in, got, ok, tc.wantVal, tc.wantOk)
		}
	}

	keyCases := []struct {
		name   string
		rest   string
		want   string
		wantOK bool
	}{
		{name: "arrow text", rest: `->>'store_id'`, want: "store_id", wantOK: true},
		{name: "arrow json", rest: `->'store_id'`, want: "store_id", wantOK: true},
		{name: "arrow whitespace", rest: ` ->>  'store_id'`, want: "store_id", wantOK: true},
		{name: "path text first component", rest: `#>>'{store_id,0}'`, want: "store_id", wantOK: true},
		{name: "path json first component", rest: `#>'{a,b}'`, want: "a", wantOK: true},
		{name: "exists any", rest: `?|'{a,b}'`, want: "a", wantOK: true},
		{name: "exists all", rest: `?&'{a,b}'`, want: "a", wantOK: true},
		{name: "key exists", rest: `?'store_id'`, want: "store_id", wantOK: true},
		{name: "empty literal", rest: `->>''`, want: "", wantOK: false},
		{name: "empty path", rest: `#>>'{}'`, want: "", wantOK: false},
		{name: "no operator", rest: ` = 'x'`, want: "", wantOK: false},
		{name: "non literal", rest: `->>store_id`, want: "", wantOK: false},
	}
	for _, tc := range keyCases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := firstJSONKey(tc.rest)
			if got != tc.want || ok != tc.wantOK {
				t.Errorf("firstJSONKey(%q) = (%q, %v), want (%q, %v)", tc.rest, got, ok, tc.want, tc.wantOK)
			}
		})
	}

	cols, err := referencedFilterColumns(
		`o.row_data->>'store_id' = :target AND o.pk->>'product_id' = :target AND o.row_data->>'store_id' = 'x' AND o.op = 'I'`)
	if err != nil {
		t.Fatalf("referencedFilterColumns: %v", err)
	}
	if !reflect.DeepEqual(cols, []string{"store_id", "product_id"}) {
		t.Errorf("referencedFilterColumns = %v, want [store_id product_id]", cols)
	}
	none, err := referencedFilterColumns(`o.op = 'I' AND :target = 'x'`)
	if err != nil {
		t.Fatalf("referencedFilterColumns non-columns: %v", err)
	}
	if len(none) != 0 {
		t.Errorf("referencedFilterColumns non-columns = %v, want empty", none)
	}
}

func TestAdminPlanExplainSQLRewriting(t *testing.T) {
	bound, hasTarget, err := bindTargetParameter(`o.row_data->>'store_id' = :target AND o.op = 'I'`)
	if err != nil {
		t.Fatalf("bindTargetParameter: %v", err)
	}
	if !hasTarget || bound != `o.row_data->>'store_id' = $1::text AND o.op = 'I'` {
		t.Errorf("bindTargetParameter = (%q, %v)", bound, hasTarget)
	}
	if _, _, err := bindTargetParameter(`o.row_data->>'store_id' = :bogus`); err == nil ||
		!strings.Contains(err.Error(), "only :target") {
		t.Errorf("bindTargetParameter unsupported err = %v", err)
	}

	rewritten, found := replaceTargetParam("WHERE $4 AND o.table_name = '$4' AND x = $40 AND y = $4")
	if !found {
		t.Fatal("replaceTargetParam found = false, want true")
	}
	if !strings.Contains(rewritten, "WHERE $1") || !strings.Contains(rewritten, "y = $1") {
		t.Errorf("replaceTargetParam = %q, want $4 replaced by $1", rewritten)
	}
	if !strings.Contains(rewritten, "'$4'") || !strings.Contains(rewritten, "$40") {
		t.Errorf("replaceTargetParam rewrote quoted or $40 occurrence: %q", rewritten)
	}

	q, err := outboxExplainQuery("AND o.origin <> $4 AND (o.table_name = 'public.a')")
	if err != nil {
		t.Fatalf("outboxExplainQuery: %v", err)
	}
	if !strings.Contains(q, "o.origin <> $1") || strings.Contains(q, "{{predicate}}") {
		t.Errorf("outboxExplainQuery = %q", q)
	}
	if _, err := outboxExplainQuery("AND true"); err == nil {
		t.Error("outboxExplainQuery without $4 = nil error, want error")
	}

	tq, hasTarget, err := tableFilterExplainQuery("public.Price", []string{"tenant_id", "store_id"}, `o.row_data->>'store_id' = :target`)
	if err != nil {
		t.Fatalf("tableFilterExplainQuery: %v", err)
	}
	if !hasTarget || !strings.Contains(tq, `"public"."Price"`) || !strings.Contains(tq, "$1::text") ||
		!strings.Contains(tq, `jsonb_build_object('tenant_id', t."tenant_id", 'store_id', t."store_id") AS pk`) {
		t.Errorf("tableFilterExplainQuery = (%q, %v)", tq, hasTarget)
	}
	emptyPK, _, err := tableFilterExplainQuery("public.price", nil, `o.op = 'I'`)
	if err != nil {
		t.Fatalf("tableFilterExplainQuery empty pk: %v", err)
	}
	if !strings.Contains(emptyPK, `'{}'::jsonb AS pk`) {
		t.Errorf("tableFilterExplainQuery empty pk = %q, want '{}'::jsonb AS pk", emptyPK)
	}
	quotedPK, _, err := tableFilterExplainQuery("public.price", []string{`it's`, `weird"col`, `odd id`}, `o.pk->>'it''s' = :target AND o.row_data->>'note' <> '{{pk_expr}}'`)
	if err != nil {
		t.Fatalf("tableFilterExplainQuery quoted pk: %v", err)
	}
	wantQuotedPK := `jsonb_build_object('it''s', t."it's", 'weird"col', t."weird""col", 'odd id', t."odd id") AS pk`
	if !strings.Contains(quotedPK, wantQuotedPK) {
		t.Errorf("tableFilterExplainQuery quoted pk = %q, want %q", quotedPK, wantQuotedPK)
	}
	if !strings.Contains(quotedPK, `'{{pk_expr}}'`) {
		t.Errorf("tableFilterExplainQuery clobbered literal placeholder in filter: %q", quotedPK)
	}
	if _, _, err := tableFilterExplainQuery("a.b.c", nil, `o.op = 'I'`); err == nil {
		t.Error("tableFilterExplainQuery bad table = nil error, want error")
	}
	if _, _, err := tableFilterExplainQuery("public.price", nil, `o.op = :bogus`); err == nil {
		t.Error("tableFilterExplainQuery bad param = nil error, want error")
	}
}

func TestPlanExplain_BindTargetParameterGlue(t *testing.T) {
	cases := []struct {
		name      string
		expr      string
		want      string
		wantParam bool
	}{
		{
			name:      "bare target",
			expr:      `:target`,
			want:      `$1::text`,
			wantParam: true,
		},
		{
			name:      "AND directly before target",
			expr:      `o.row_data->>'a' = 'x' AND:target = 'y'`,
			want:      `o.row_data->>'a' = 'x' AND $1::text = 'y'`,
			wantParam: true,
		},
		{
			name:      "digit directly before target",
			expr:      `1:target`,
			want:      `1 $1::text`,
			wantParam: true,
		},
		{
			name:      "single quote directly before target",
			expr:      `'x':target`,
			want:      `'x' $1::text`,
			wantParam: true,
		},
		{
			name:      "space around target stays single spaced",
			expr:      `o.row_data->>'a' = :target AND o.op = 'I'`,
			want:      `o.row_data->>'a' = $1::text AND o.op = 'I'`,
			wantParam: true,
		},
		{
			name:      "no target param",
			expr:      `o.op = 'I'`,
			want:      `o.op = 'I'`,
			wantParam: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, hasTarget, err := bindTargetParameter(tc.expr)
			if err != nil {
				t.Fatalf("bindTargetParameter(%q): %v", tc.expr, err)
			}
			if hasTarget != tc.wantParam || got != tc.want {
				t.Errorf("bindTargetParameter(%q) = (%q, %v), want (%q, %v)",
					tc.expr, got, hasTarget, tc.want, tc.wantParam)
			}
		})
	}

	// syncconf.FilterTokens rejects '$' and non-ASCII outside literals, so
	// verify the byte predicates directly for the full character classes.
	for _, c := range []byte{'a', 'Z', '0', '9', '_', '.', '\'', '$', 0x80, 0xff} {
		if !filterParamGluesBefore(c) {
			t.Errorf("filterParamGluesBefore(%q) = false, want true", c)
		}
	}
	for _, c := range []byte{' ', '\t', '=', '(', ')', ',', '+'} {
		if filterParamGluesBefore(c) {
			t.Errorf("filterParamGluesBefore(%q) = true, want false", c)
		}
	}
	for _, c := range []byte{'a', 'Z', '0', '9', '_', '$', 0x80, 0xff} {
		if !filterParamGluesAfter(c) {
			t.Errorf("filterParamGluesAfter(%q) = false, want true", c)
		}
	}
	for _, c := range []byte{' ', '\t', '=', '(', ')', '.', '\'', ',', '+'} {
		if filterParamGluesAfter(c) {
			t.Errorf("filterParamGluesAfter(%q) = true, want false", c)
		}
	}
}

func TestAdminExplainHasSeqScan(t *testing.T) {
	cases := []struct {
		name    string
		raw     string
		schema  string
		table   string
		want    bool
		wantErr bool
	}{
		{name: "top seq scan", raw: `[{"Plan":{"Node Type":"Seq Scan","Relation Name":"price","Schema":"public"}}]`, schema: "public", table: "price", want: true},
		{name: "nested seq scan without schema", raw: `[{"Plan":{"Node Type":"Hash Join","Plans":[{"Node Type":"Seq Scan","Relation Name":"price"}]}}]`, schema: "public", table: "price", want: true},
		{name: "other relation", raw: `[{"Plan":{"Node Type":"Seq Scan","Relation Name":"other","Schema":"public"}}]`, schema: "public", table: "price", want: false},
		{name: "other schema", raw: `[{"Plan":{"Node Type":"Seq Scan","Relation Name":"price","Schema":"app"}}]`, schema: "public", table: "price", want: false},
		{name: "index scan", raw: `[{"Plan":{"Node Type":"Index Scan","Relation Name":"price"}}]`, schema: "public", table: "price", want: false},
		{name: "invalid json", raw: `{`, schema: "public", table: "price", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := explainHasSeqScan(tc.raw, tc.schema, tc.table)
			if tc.wantErr {
				if err == nil {
					t.Fatal("explainHasSeqScan = nil error, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("explainHasSeqScan: %v", err)
			}
			if got != tc.want {
				t.Errorf("explainHasSeqScan = %v, want %v", got, tc.want)
			}
		})
	}

	if got := normalizeTableKey("price"); got != "public.price" {
		t.Errorf("normalizeTableKey(price) = %q, want public.price", got)
	}
	if got := normalizeTableKey("a.b.c"); got != "a.b.c" {
		t.Errorf("normalizeTableKey(a.b.c) = %q, want unchanged", got)
	}
	if got := routeLabel(syncconf.RouteRow{Table: "public.price", FromGroup: "hub", ToGroup: "store"}); got != "public.price:hub->store" {
		t.Errorf("routeLabel = %q", got)
	}
}

func TestAdminSyncDiffHelpers(t *testing.T) {
	if got := pkColsDisplay([]string{"id", "line"}); got != "{id,line}" {
		t.Errorf("pkColsDisplay = %q, want {id,line}", got)
	}
	if got := pkColsDisplay(nil); got != "{}" {
		t.Errorf("pkColsDisplay(nil) = %q, want {}", got)
	}

	changes := []syncconf.Change{
		{Kind: syncconf.Remove, Object: "route", Key: "public.b:hub->store"},
		{Kind: syncconf.Add, Object: "table", Key: "public.c"},
		{Kind: syncconf.Modify, Object: "table", Key: "public.a", Field: "capture"},
		{Kind: syncconf.Modify, Object: "table", Key: "public.a", Field: "channel"},
		{Kind: syncconf.Add, Object: "channel", Key: "trading"},
		{Kind: syncconf.Add, Object: "other", Key: "z"},
	}
	if changeObjectRank("channel") >= changeObjectRank("table") ||
		changeObjectRank("table") >= changeObjectRank("route") {
		t.Errorf("changeObjectRank order = channel %d table %d route %d",
			changeObjectRank("channel"), changeObjectRank("table"), changeObjectRank("route"))
	}
	sortChanges(changes)
	var got []string
	for _, c := range changes {
		got = append(got, c.Object+":"+c.Key+":"+c.Field)
	}
	want := []string{"channel:trading:", "table:public.a:capture", "table:public.a:channel", "table:public.c:", "route:public.b:hub->store:", "other:z:"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("sortChanges = %v, want %v", got, want)
	}

	a, m, r := countChanges(changes)
	if a != 3 || m != 2 || r != 1 {
		t.Errorf("countChanges = add %d modify %d remove %d, want 3/2/1", a, m, r)
	}
	if hasRisk(nil, syncconf.RiskConfirm) || hasRisk(changes, syncconf.RiskConfirm) {
		t.Error("hasRisk = true, want false for risk-free changes")
	}
	if !hasRisk([]syncconf.Change{{Risk: syncconf.RiskBlocked}}, syncconf.RiskBlocked) {
		t.Error("hasRisk(blocked) = false, want true")
	}

	if got := changeSummary(syncconf.Change{Kind: syncconf.Modify, Object: "table", Key: "public.t", Field: "capture", Old: "row", New: "statement"}); got != "modify table public.t capture: row -> statement" {
		t.Errorf("changeSummary = %q", got)
	}
	if got := changeSummary(syncconf.Change{Kind: syncconf.Add, Object: "channel", Key: "trading"}); got != "add channel trading" {
		t.Errorf("changeSummary = %q", got)
	}

	blocked := []syncconf.Change{
		{Kind: syncconf.Modify, Object: "table", Key: "public.a", Field: "channel", Old: "x", New: "y", Risk: syncconf.RiskBlocked},
		{Kind: syncconf.Add, Object: "channel", Key: "c", Risk: syncconf.RiskNone},
	}
	err := blockedError(blocked)
	if !errors.Is(err, ErrBlocked) || !strings.Contains(err.Error(), "public.a") || strings.Contains(err.Error(), "channel c") {
		t.Errorf("blockedError = %v", err)
	}
	confirm := []syncconf.Change{
		{Kind: syncconf.Remove, Object: "table", Key: "public.old", Risk: syncconf.RiskConfirm},
		{Kind: syncconf.Add, Object: "channel", Key: "c", Risk: syncconf.RiskNone},
	}
	err = needsConfirmError(confirm)
	if !errors.Is(err, ErrNeedsConfirm) || !strings.Contains(err.Error(), "public.old") || strings.Contains(err.Error(), "channel c") {
		t.Errorf("needsConfirmError = %v", err)
	}

	desired := syncconf.Desired{Tables: []syncconf.TableRow{{Table: "a.b.c", Channel: "c"}}}
	if _, err := CheckDesired(context.Background(), nil, desired); err == nil {
		t.Error("CheckDesired invalid table name = nil error, want error")
	}
}

func TestAdminBackfillSQLHelpers(t *testing.T) {
	createSQL, err := buildBackfillCreateCursorSQL("Weird.Schema", `weird"table`, []string{"id", "note'col"})
	if err != nil {
		t.Fatalf("buildBackfillCreateCursorSQL: %v", err)
	}
	for _, want := range []string{
		"CREATE TEMP TABLE hs_backfill_cursor",
		`"Weird.Schema"."weird""table"`,
		`t."id" AS pk0`,
		`t."note'col" AS pk1`,
	} {
		if !strings.Contains(createSQL, want) {
			t.Errorf("create cursor SQL missing %q:\n%s", want, createSQL)
		}
	}
	errCases := []struct {
		name string
		call func() error
	}{
		{name: "chunk no pk", call: func() error { _, err := buildBackfillChunkSQL("public", "t", nil); return err }},
		{name: "chunk empty col", call: func() error { _, err := buildBackfillChunkSQL("public", "t", []string{""}); return err }},
		{name: "cursor no pk", call: func() error { _, err := buildBackfillCreateCursorSQL("public", "t", nil); return err }},
		{name: "cursor empty col", call: func() error { _, err := buildBackfillCreateCursorSQL("public", "t", []string{""}); return err }},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.call(); err == nil {
				t.Fatal("got nil error, want error")
			}
		})
	}
}

func TestAdminBatchHelperFunctions(t *testing.T) {
	ops := NewBatchOps(nil)
	if ops.Logger == nil || ops.Clock == nil {
		t.Errorf("NewBatchOps defaults: logger=%v clock=%v", ops.Logger, ops.Clock)
	}

	ctx := context.Background()
	if _, err := ops.List(ctx, BatchFilter{}); err == nil || !strings.Contains(err.Error(), "nil pool") {
		t.Errorf("ops.List nil pool err = %v", err)
	}
	if err := (&BatchOps{}).Retry(ctx, uuid.Nil, "by"); err == nil || !strings.Contains(err.Error(), "nil pool") {
		t.Errorf("Retry nil pool err = %v", err)
	}
	if err := RetryBatch(ctx, nil, uuid.Nil, "by"); err == nil || !strings.Contains(err.Error(), "nil pool") {
		t.Errorf("RetryBatch nil pool err = %v", err)
	}
	if err := SkipBatch(ctx, nil, uuid.Nil, "by"); err == nil || !strings.Contains(err.Error(), "nil pool") {
		t.Errorf("SkipBatch nil pool err = %v", err)
	}
	if _, err := ListBatches(ctx, nil, BatchFilter{}); err == nil {
		t.Error("ListBatches nil pool = nil error, want error")
	}
	if _, err := List(ctx, nil, 0); err == nil {
		t.Error("List dead letters nil pool = nil error, want error")
	}
	if _, err := Get(ctx, nil, 1); err == nil {
		t.Error("Get dead letter nil pool = nil error, want error")
	}
	if err := Record(ctx, nil, DeadLetter{}); err == nil || !strings.Contains(err.Error(), "nil tx") {
		t.Errorf("Record nil tx err = %v", err)
	}
	if _, err := OnRowError(ctx, nil); err == nil || !strings.Contains(err.Error(), "nil querier") {
		t.Errorf("OnRowError nil querier err = %v", err)
	}

	if got := string(trimSpaceJSON([]byte(" \t\r\n{\"a\":1}\n "))); got != `{"a":1}` {
		t.Errorf("trimSpaceJSON = %q", got)
	}
	if got := trimSpaceJSON([]byte(" \n ")); len(got) != 0 {
		t.Errorf("trimSpaceJSON all space = %q, want empty", got)
	}
	runes := []string{"hello", "héllo", "日本語"}
	for _, s := range runes {
		if got := truncateRunes(s, 0); got != "" {
			t.Errorf("truncateRunes(%q, 0) = %q, want empty", s, got)
		}
		if got := truncateRunes(s, 2); string([]rune(got)) != string([]rune(s)[:min(2, len([]rune(s)))]) {
			t.Errorf("truncateRunes(%q, 2) = %q", s, got)
		}
	}

	onRowCases := []struct {
		name    string
		row     pgx.Row
		want    string
		wantErr error
	}{
		{name: "missing key is block", row: errRow{err: pgx.ErrNoRows}, want: OnRowErrorBlock},
		{name: "block", row: stringRow("block"), want: OnRowErrorBlock},
		{name: "dead letter", row: stringRow("dead_letter"), want: OnRowErrorDeadLetter},
		{name: "invalid value", row: stringRow("skip"), wantErr: ErrOnRowErrorInvalid},
		{name: "query error", row: errRow{err: errors.New("boom")}, wantErr: errors.New("boom")},
	}
	for _, tc := range onRowCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := OnRowError(ctx, coverQuerier{row: tc.row})
			if tc.wantErr != nil {
				if err == nil {
					t.Fatalf("OnRowError = %q, nil; want error", got)
				}
				if tc.wantErr.Error() == "boom" {
					if !strings.Contains(err.Error(), "boom") {
						t.Errorf("OnRowError err = %v, want boom", err)
					}
				} else if !errors.Is(err, tc.wantErr) {
					t.Errorf("OnRowError err = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("OnRowError: %v", err)
			}
			if got != tc.want {
				t.Errorf("OnRowError = %q, want %q", got, tc.want)
			}
		})
	}
}

type stringRow string

func (r stringRow) Scan(dest ...any) error {
	*(dest[0].(*string)) = string(r)
	return nil
}

type errRow struct{ err error }

func (r errRow) Scan(...any) error { return r.err }

type coverQuerier struct{ row pgx.Row }

func (q coverQuerier) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("unused")
}

func (q coverQuerier) QueryRow(context.Context, string, ...any) pgx.Row { return q.row }

func TestAdminSecuritySortAndLoopback(t *testing.T) {
	issues := []SecurityIssue{
		{Kind: SecurityKindTokenHashReadable, Role: "b"},
		{Kind: SecurityKindRolePrivilege, Role: "b", Table: "public.hs_node"},
		{Kind: SecurityKindRolePrivilege, Role: "a", Table: "public.hs_meta"},
		{Kind: SecurityKindRolePrivilege, Role: "a", Table: "public.hs_node"},
		{Kind: SecurityKindHubPlaintext, Detail: "z"},
		{Kind: SecurityKindHubPlaintext, Detail: "a"},
	}
	sortSecurityIssues(issues)
	want := []SecurityIssue{
		{Kind: SecurityKindHubPlaintext, Detail: "a"},
		{Kind: SecurityKindHubPlaintext, Detail: "z"},
		{Kind: SecurityKindRolePrivilege, Role: "a", Table: "public.hs_meta"},
		{Kind: SecurityKindRolePrivilege, Role: "a", Table: "public.hs_node"},
		{Kind: SecurityKindRolePrivilege, Role: "b", Table: "public.hs_node"},
		{Kind: SecurityKindTokenHashReadable, Role: "b"},
	}
	if !reflect.DeepEqual(issues, want) {
		t.Errorf("sortSecurityIssues = %+v, want %+v", issues, want)
	}

	loopCases := []struct {
		listen string
		want   bool
	}{
		{"127.0.0.1:8443", true},
		{"localhost:8443", true},
		{"[::1]:8443", true},
		{"127.0.0.1", true},
		{"[::1]", true},
		{"0.0.0.0:8443", false},
		{":8443", false},
		{"example.com:8443", false},
		{"not-an-ip", false},
	}
	for _, tc := range loopCases {
		if got := config.IsLoopbackListen(tc.listen); got != tc.want {
			t.Errorf("isLoopbackListen(%q) = %v, want %v", tc.listen, got, tc.want)
		}
	}
}

func TestAdminValidationBeforeDatabase(t *testing.T) {
	ctx := context.Background()
	if _, err := CheckSecurity(ctx, nil); err == nil || !strings.Contains(err.Error(), "nil pool") {
		t.Errorf("CheckSecurity nil pool err = %v", err)
	}
	if _, err := GetTokenStatus(ctx, nil, "store1", nil); err == nil || !strings.Contains(err.Error(), "nil pool") {
		t.Errorf("GetTokenStatus nil pool err = %v", err)
	}
	empty := new(pgxpool.Pool)
	if _, err := GetTokenStatus(ctx, empty, "", nil); err == nil || !strings.Contains(err.Error(), "node id is required") {
		t.Errorf("GetTokenStatus empty node err = %v", err)
	}
	if _, err := RotateToken(ctx, empty, RotateTokenOptions{NodeID: ""}); err == nil || !strings.Contains(err.Error(), "node id is required") {
		t.Errorf("RotateToken empty node err = %v", err)
	}
	if _, err := RotateToken(ctx, empty, RotateTokenOptions{NodeID: "store1", Grace: -time.Second}); err == nil {
		t.Error("RotateToken negative grace = nil error, want error")
	}
	if _, err := RotateToken(ctx, empty, RotateTokenOptions{NodeID: "store1", Grace: time.Hour}); err == nil {
		t.Error("RotateToken nil rand = nil error, want error")
	}
	if _, err := GetTokenStatus(ctx, empty, "", &clock.Fake{}); err == nil {
		t.Error("GetTokenStatus empty node with clock = nil error, want error")
	}
}
