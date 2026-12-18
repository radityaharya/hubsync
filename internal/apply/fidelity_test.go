package apply

import (
	"strings"
	"testing"
)

func TestPKColExpr(t *testing.T) {
	cases := []struct {
		name   string
		alias  string
		col    string
		pkExpr string
		want   string
	}{
		{
			name:   "quoted column",
			alias:  "r",
			col:    `odd "col"`,
			pkExpr: "d.pk",
			want: `CASE WHEN jsonb_typeof((d.pk) -> 'odd "col"') = 'null' THEN ` +
				`hs_fx_col(r."odd ""col""", jsonb_build_object(hs_fx_key(), jsonb_build_object('odd "col"', 'null')), 'odd "col"') ` +
				`ELSE r."odd ""col""" END`,
		},
		{
			name:   "single quote column and parameter pk",
			alias:  "r",
			col:    "o'k",
			pkExpr: "$1::jsonb",
			want: `CASE WHEN jsonb_typeof(($1::jsonb) -> 'o''k') = 'null' THEN ` +
				`hs_fx_col(r."o'k", jsonb_build_object(hs_fx_key(), jsonb_build_object('o''k', 'null')), 'o''k') ` +
				`ELSE r."o'k" END`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := PKColExpr(tc.alias, tc.col, tc.pkExpr)
			if got != tc.want {
				t.Fatalf("PKColExpr() =\n%s\nwant:\n%s", got, tc.want)
			}
			if strings.Count(got, "hs_fx_col(") != 1 {
				t.Fatalf("PKColExpr() should call hs_fx_col once, got %d in %s", strings.Count(got, "hs_fx_col("), got)
			}
			if !strings.HasPrefix(got, "CASE WHEN jsonb_typeof(") {
				t.Fatalf("PKColExpr() should guard hs_fx_col with CASE WHEN, got %s", got)
			}
		})
	}
}

func TestPKColExprUsedByDeleteBuilders(t *testing.T) {
	m := &tableMeta{
		quoted:   `"app"."t"`,
		pkCols:   []string{"id"},
		pkQuoted: []string{`"id"`},
	}
	want := PKColExpr("r", "id", "$1::jsonb")
	if got := buildDeleteSQL(m); !strings.Contains(got, want) {
		t.Errorf("buildDeleteSQL missing PKColExpr %q:\n%s", want, got)
	}
	want = PKColExpr("r", "id", "d.pk")
	if got := buildFastDeleteSQL(m); !strings.Contains(got, want) {
		t.Errorf("buildFastDeleteSQL missing PKColExpr %q:\n%s", want, got)
	}
}
