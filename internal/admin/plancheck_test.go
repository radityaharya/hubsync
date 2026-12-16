package admin

import (
	"testing"
)

func TestM2Plancheck_ProblemFormat(t *testing.T) {
	tests := []struct {
		name string
		p    Problem
		want string
	}{
		{
			name: "error",
			p: Problem{
				Severity: SeverityError,
				Code:     "table_missing",
				Table:    "public.sale",
				Message:  "table does not exist in the database",
			},
			want: "error public.sale table_missing: table does not exist in the database",
		},
		{
			name: "warning",
			p: Problem{
				Severity: SeverityWarning,
				Code:     "unique_secondary",
				Table:    "public.product",
				Message:  `unique constraint "product_sku_key" is not the primary key`,
			},
			want: `warning public.product unique_secondary: unique constraint "product_sku_key" is not the primary key`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.p.String(); got != tc.want {
				t.Errorf("Problem.String() = %q, want %q", got, tc.want)
			}
		})
	}
}
