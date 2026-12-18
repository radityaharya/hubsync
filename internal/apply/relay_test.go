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

func TestBuildLWWRelaySQL(t *testing.T) {
	m := &tableMeta{
		schema:   "app",
		table:    "odd table",
		quoted:   pgx.Identifier{"app", "odd table"}.Sanitize(),
		pkCols:   []string{"odd id", "site"},
		pkQuoted: []string{pgx.Identifier{"odd id"}.Sanitize(), pgx.Identifier{"site"}.Sanitize()},
	}
	got := buildLWWRelaySQL(m)
	wants := []string{
		`INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)`,
		`SELECT DISTINCT ON (pk) origin, table_name, op, pk, row_data, commit_no, seq`,
		`WHERE table_name = $1`,
		`ORDER BY ` + lwwWinnerOrder, // greatest version per key, not the last row (D-028.2)
		`LATERAL jsonb_populate_record(NULL::"app"."odd table", l.row_data) r`,
		`hs_fx_col(r."odd id", l.row_data, 'odd id') ELSE r."odd id" END AS k0`,
		`hs_fx_col(r."site", l.row_data, 'site') ELSE r."site" END AS k1`,
		`to_jsonb(r) AS inc_row`,
		`SELECT i.commit_no, i.seq, i.origin, i.table_name, i.op, i.pk, hs_fx_merge(t, to_jsonb(t)) AS row_data, 0 AS branch`,
		`'U', i.pk, hs_fx_merge(t, to_jsonb(t)), 1`,
		`JOIN "app"."odd table" t ON (t."odd id", t."site") = (i.k0, i.k1)`,
		`t.updated_at = i.updated_at`,
		`t.updated_by COLLATE "C" = i.updated_by COLLATE "C"`,
		`to_jsonb(t) IS NOT DISTINCT FROM i.inc_row`,
		`coalesce(nullif(current_setting('hubsync.node_id', true), ''), 'hub')`,
		`((t.updated_at, t.updated_by COLLATE "C") > (i.updated_at, i.updated_by COLLATE "C")`,
		`to_jsonb(t) IS DISTINCT FROM i.inc_row`,
		`SELECT $2, origin, table_name, op, pk, row_data`,
		`ORDER BY commit_no, seq, branch`,
	}
	for _, want := range wants {
		if !strings.Contains(got, want) {
			t.Errorf("buildLWWRelaySQL missing %q\nSQL:\n%s", want, got)
		}
	}
}
