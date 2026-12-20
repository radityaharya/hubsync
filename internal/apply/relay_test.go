package apply

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestRelayRoute_Detection(t *testing.T) {
	cases := []struct {
		name      string
		fromGroup string
		toGroup   string
		want      bool
	}{
		{name: "store to store", fromGroup: "store", toGroup: "store", want: true},
		{name: "store to hub", fromGroup: "store", toGroup: "hub", want: false},
		{name: "hub to store", fromGroup: "hub", toGroup: "store", want: false},
		{name: "hub to hub", fromGroup: "hub", toGroup: "hub", want: false},
		{name: "empty groups", fromGroup: "", toGroup: "", want: false},
		{name: "case sensitive", fromGroup: "Store", toGroup: "store", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isRelayRoute(tc.fromGroup, tc.toGroup); got != tc.want {
				t.Fatalf("isRelayRoute(%q, %q) = %v, want %v", tc.fromGroup, tc.toGroup, got, tc.want)
			}
		})
	}
}

func TestAnyRelayRoute(t *testing.T) {
	cases := []struct {
		name   string
		routes []relayRoute
		want   bool
	}{
		{name: "none", routes: nil, want: false},
		{name: "store to hub only", routes: []relayRoute{{fromGroup: "store", toGroup: "hub"}}, want: false},
		{name: "hub to store only", routes: []relayRoute{{fromGroup: "hub", toGroup: "store"}}, want: false},
		{
			name: "mixed with store to store",
			routes: []relayRoute{
				{fromGroup: "store", toGroup: "hub"},
				{fromGroup: "hub", toGroup: "store"},
				{fromGroup: "store", toGroup: "store"},
			},
			want: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := anyRelayRoute(tc.routes); got != tc.want {
				t.Fatalf("anyRelayRoute(%+v) = %v, want %v", tc.routes, got, tc.want)
			}
		})
	}
}

func TestSQLTextArrayLiteral(t *testing.T) {
	cases := []struct {
		name string
		cols []string
		want string
	}{
		{name: "empty", cols: nil, want: `ARRAY[]::text[]`},
		{name: "empty slice", cols: []string{}, want: `ARRAY[]::text[]`},
		{name: "simple", cols: []string{"id", "val"}, want: `ARRAY['id', 'val']::text[]`},
		{name: "mixed case and spaces", cols: []string{"OddCol", "we ird"}, want: `ARRAY['OddCol', 'we ird']::text[]`},
		{name: "single quotes", cols: []string{"it's", "a''b", "'"}, want: `ARRAY['it''s', 'a''''b', '''']::text[]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := sqlTextArrayLiteral(tc.cols); got != tc.want {
				t.Fatalf("sqlTextArrayLiteral(%q) = %s, want %s", tc.cols, got, tc.want)
			}
		})
	}
}

func TestBuildLWWRelaySQL(t *testing.T) {
	m := &tableMeta{
		schema:   "app",
		table:    "odd table",
		quoted:   pgx.Identifier{"app", "odd table"}.Sanitize(),
		pkCols:   []string{"odd id", "site"},
		pkQuoted: []string{pgx.Identifier{"odd id"}.Sanitize(), pgx.Identifier{"site"}.Sanitize()},
		writable: []string{"odd id", "site", "it's"},

		pkRecordDef: `"odd id" bigint, "site" text`,
	}
	got := buildLWWRelaySQL(m)
	localExpr := `coalesce((SELECT jsonb_object_agg(e.key, e.value) FROM jsonb_each(to_jsonb(t)) AS e WHERE e.key = ANY(ARRAY['odd id', 'site', 'it''s']::text[]) AND i.row_data ? e.key), '{}'::jsonb)`
	incExpr := `coalesce((SELECT jsonb_object_agg(e.key, e.value) FROM jsonb_each(i.inc_row) AS e WHERE e.key = ANY(ARRAY['odd id', 'site', 'it''s']::text[]) AND i.row_data ? e.key), '{}'::jsonb)`
	wants := []string{
		`INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)`,
		`SELECT DISTINCT ON (k."odd id", k."site") s.origin, s.table_name, s.op, s.pk, s.row_data, s.commit_no, s.seq`,
		`LATERAL jsonb_to_record(s.pk) AS k("odd id" bigint, "site" text)`,
		`s.table_name = $1`,
		`ORDER BY ` + m.stageCollapse().lwwOrder(), // greatest version per key, not the last row (D-028.2)
		`SELECT l.origin, l.table_name, l.op, l.pk, l.row_data, l.commit_no, l.seq,`,
		`LATERAL jsonb_populate_record(NULL::"app"."odd table", l.row_data) r`,
		`r."odd id" AS k0, r."site" AS k1`,
		`to_jsonb(r) AS inc_row`,
		`SELECT i.commit_no, i.seq, i.origin, i.table_name, i.op, i.pk, hs_fx_merge(t, to_jsonb(t)) AS row_data, 0 AS branch`,
		`'U', i.pk, hs_fx_merge(t, to_jsonb(t)), 1`,
		`JOIN "app"."odd table" t ON (t."odd id", t."site") = (i.k0, i.k1)`,
		`t.updated_at = i.updated_at`,
		`t.updated_by COLLATE "C" = i.updated_by COLLATE "C"`,
		localExpr + ` IS NOT DISTINCT FROM ` + incExpr,
		`coalesce(nullif(current_setting('hubsync.node_id', true), ''), 'hub')`,
		`((t.updated_at, t.updated_by COLLATE "C") > (i.updated_at, i.updated_by COLLATE "C")`,
		localExpr + ` IS DISTINCT FROM ` + incExpr,
		`SELECT $2, origin, table_name, op, pk, row_data`,
		`ORDER BY commit_no, seq, branch`,
	}
	for _, want := range wants {
		if !strings.Contains(got, want) {
			t.Errorf("buildLWWRelaySQL missing %q\nSQL:\n%s", want, got)
		}
	}
}
