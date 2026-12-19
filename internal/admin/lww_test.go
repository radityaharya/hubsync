package admin

import (
	"strings"
	"testing"
)

func TestBuildTombstoneDeleteCommitSQL(t *testing.T) {
	t.Run("empty pk cols", func(t *testing.T) {
		_, err := buildTombstoneDeleteCommitSQL(lwwTableRef{schema: "public", table: "customer"})
		if err == nil {
			t.Fatal("expected error for empty pkCols")
		}
	})

	cases := []struct {
		name     string
		tbl      lwwTableRef
		wantSubs []string
	}{
		{
			name: "single pk",
			tbl:  lwwTableRef{schema: "public", table: "tz_event", pkCols: []string{"event_ts"}},
			wantSubs: []string{
				`WITH candidates AS MATERIALIZED (`,
				`o.table_name = $1`,
				`o.row_data->>'deleted_at' IS NOT NULL`,
				`(o.row_data->>'updated_at')::timestamptz = $3::timestamptz`,
				`o.row_data->>'updated_by' COLLATE "C" = $4 COLLATE "C"`,
				`t.commit_no IS NOT NULL`,
				`SELECT max(o.commit_no)::bigint`,
				`LATERAL jsonb_populate_record(NULL::"public"."tz_event", o.pk) AS opk`,
				`jsonb_populate_record(NULL::"public"."tz_event", $2::jsonb) AS cpk`,
				`WHERE (opk."event_ts") = (cpk."event_ts")`,
			},
		},
		{
			name: "composite pk",
			tbl:  lwwTableRef{schema: "public", table: "tenant_event", pkCols: []string{"tenant_id", "event_ts"}},
			wantSubs: []string{
				`WITH candidates AS MATERIALIZED (`,
				`LATERAL jsonb_populate_record(NULL::"public"."tenant_event", o.pk) AS opk`,
				`jsonb_populate_record(NULL::"public"."tenant_event", $2::jsonb) AS cpk`,
				`WHERE (opk."tenant_id", opk."event_ts") = (cpk."tenant_id", cpk."event_ts")`,
			},
		},
		{
			name: "quoted identifiers",
			tbl:  lwwTableRef{schema: "My Schema", table: `weird"table`, pkCols: []string{"Col Name", `quote"col`}},
			wantSubs: []string{
				`LATERAL jsonb_populate_record(NULL::"My Schema"."weird""table", o.pk) AS opk`,
				`jsonb_populate_record(NULL::"My Schema"."weird""table", $2::jsonb) AS cpk`,
				`WHERE (opk."Col Name", opk."quote""col") = (cpk."Col Name", cpk."quote""col")`,
				`o.row_data->>'updated_by' COLLATE "C" = $4 COLLATE "C"`,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := buildTombstoneDeleteCommitSQL(tc.tbl)
			if err != nil {
				t.Fatalf("buildTombstoneDeleteCommitSQL: %v", err)
			}
			for _, sub := range tc.wantSubs {
				if !strings.Contains(got, sub) {
					t.Errorf("SQL missing %q\nfull SQL:\n%s", sub, got)
				}
			}
			if strings.Contains(got, "o.pk = $2::jsonb") {
				t.Errorf("SQL must not use exact jsonb pk equality\nfull SQL:\n%s", got)
			}
		})
	}
}

func TestBuildTombstoneDeleteSQL(t *testing.T) {
	t.Run("empty pk cols", func(t *testing.T) {
		_, err := buildTombstoneDeleteSQL(lwwTableRef{schema: "public", table: "customer"})
		if err == nil {
			t.Fatal("expected error for empty pkCols")
		}
	})

	got, err := buildTombstoneDeleteSQL(lwwTableRef{
		schema: "public",
		table:  "tenant_event",
		pkCols: []string{"tenant_id", "event_ts"},
	})
	if err != nil {
		t.Fatalf("buildTombstoneDeleteSQL: %v", err)
	}
	wantSubs := []string{
		`DELETE FROM "public"."tenant_event" AS t`,
		`USING jsonb_populate_record(NULL::"public"."tenant_event", $1::jsonb) AS r`,
		`WHERE (t."tenant_id", t."event_ts") = (r."tenant_id", r."event_ts")`,
		`AND t.updated_by COLLATE "C" = $4 COLLATE "C"`,
	}
	for _, sub := range wantSubs {
		if !strings.Contains(got, sub) {
			t.Errorf("SQL missing %q\nfull SQL:\n%s", sub, got)
		}
	}
}
