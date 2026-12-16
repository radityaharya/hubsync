package admin

import (
	"strings"
	"testing"
)

func TestD035_EligibilityProblems(t *testing.T) {
	tests := []struct {
		name string
		row  eligibilityRow
		want []string // substrings per expected problem, "|" separated, in order of Code
		code []string
	}{
		{
			name: "clean table",
			row:  eligibilityRow{Key: "public.t", Kind: "r", Persistence: "p", PKCols: []string{"id"}, PKTypes: []string{"bigint"}, PKBase: []string{"int8"}},
		},
		{
			name: "unlogged",
			row:  eligibilityRow{Key: "public.cache", Kind: "r", Persistence: "u"},
			code: []string{"table_unlogged"},
			want: []string{"public.cache|UNLOGGED|SET LOGGED"},
		},
		{
			name: "inheritance parent",
			row:  eligibilityRow{Key: "public.par", Kind: "r", Persistence: "p", HasChildren: true},
			code: []string{"table_inheritance_parent"},
			want: []string{"public.par|inheritance children|trigger"},
		},
		{
			name: "inheritance child",
			row:  eligibilityRow{Key: "public.kid", Kind: "r", Persistence: "p", Parents: []string{"public.par"}},
			code: []string{"table_inheritance_child"},
			want: []string{"public.kid|public.par|own"},
		},
		{
			name: "middle of a chain gets both",
			row:  eligibilityRow{Key: "public.mid", Kind: "r", Persistence: "p", Parents: []string{"public.a"}, HasChildren: true},
			code: []string{"table_inheritance_child", "table_inheritance_parent"},
			want: []string{"public.mid|public.a", "public.mid|inheritance children"},
		},
		{
			name: "partitioned parent is left to the existing error",
			row:  eligibilityRow{Key: "public.p", Kind: "p", Persistence: "p", HasChildren: false},
		},
		{
			name: "partition child is left to the existing error",
			row:  eligibilityRow{Key: "public.p1", Kind: "r", Persistence: "u", IsPartition: true, Parents: []string{"public.p"}},
		},
		{
			name: "one line for several bad key columns",
			row: eligibilityRow{
				Key: "public.k", Kind: "r", Persistence: "p",
				PKCols:  []string{"id", "at", "score", "amt", "d"},
				PKTypes: []string{"integer", "timestamp with time zone", "double precision", "money", "app.score_d"},
				PKBase:  []string{"int4", "timestamptz", "float8", "money", "float4"},
			},
			code: []string{"pk_type_not_canonical"},
			want: []string{"public.k|at (timestamp with time zone)|score (double precision)|amt (money)|d (app.score_d)|fix"},
		},
		{
			name: "json and timestamp",
			row: eligibilityRow{
				Key: "public.j", Kind: "r", Persistence: "p",
				PKCols: []string{"a", "b"}, PKTypes: []string{"json", "timestamp without time zone"}, PKBase: []string{"json", "timestamp"},
			},
			code: []string{"pk_type_not_canonical"},
			want: []string{"public.j|a (json)|b (timestamp without time zone)"},
		},
		{
			name: "jsonb uuid text numeric are fine",
			row: eligibilityRow{
				Key: "public.ok", Kind: "r", Persistence: "p",
				PKCols: []string{"a", "b", "c", "d"}, PKTypes: []string{"jsonb", "uuid", "text", "numeric"}, PKBase: []string{"jsonb", "uuid", "text", "numeric"},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := eligibilityProblems(tc.row)
			if len(got) != len(tc.code) {
				t.Fatalf("problems = %v, want codes %v", got, tc.code)
			}
			for i, p := range got {
				if p.Severity != SeverityWarning || p.Code != tc.code[i] || p.Table != tc.row.Key {
					t.Errorf("problem %d = %+v, want warning %s on %s", i, p, tc.code[i], tc.row.Key)
				}
				line := p.String()
				if strings.Contains(line, "\n") {
					t.Errorf("problem is not one line: %q", line)
				}
				for _, sub := range strings.Split(tc.want[i], "|") {
					if !strings.Contains(line, sub) {
						t.Errorf("problem %q lacks %q", line, sub)
					}
				}
			}
		})
	}
}
