package admin

import (
	"testing"
)

func TestM2Plancheck_SecondaryConstraintMessage(t *testing.T) {
	tests := []struct {
		name string
		kind string
		key  string
		want string
	}{
		{
			name: "unique constraint",
			kind: "unique constraint",
			key:  "uq_code_key",
			want: `unique constraint "uq_code_key" is not the primary key; the applier uses the sequential path for it`,
		},
		{
			name: "exclusion constraint",
			kind: "exclusion constraint",
			key:  "excl_during_excl",
			want: `exclusion constraint "excl_during_excl" is not the primary key; the applier uses the sequential path for it`,
		},
		{
			name: "unique index",
			kind: "unique index",
			key:  "uq_idx_code_key",
			want: `unique index "uq_idx_code_key" is not the primary key; the applier uses the sequential path for it`,
		},
		{
			name: "partial unique index",
			kind: "partial unique index",
			key:  "uq_partial_active_code",
			want: `partial unique index "uq_partial_active_code" is not the primary key; the applier uses the sequential path for it`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := secondaryConstraintMessage(tc.kind, tc.key); got != tc.want {
				t.Errorf("secondaryConstraintMessage(%q, %q) = %q, want %q", tc.kind, tc.key, got, tc.want)
			}
		})
	}
}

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
