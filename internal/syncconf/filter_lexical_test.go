package syncconf

import "testing"

// Advisor re-check findings on M0-11: quoted identifiers and non-ASCII
// identifier bytes must not slip past the keyword allowlist.
func TestSyncConf_Filter_QuotedIdentAndNonASCII(t *testing.T) {
	bad := []struct{ name, expr string }{
		{"quoted function name", `"LOWER"(o.op) = :target`},
		{"quoted cast type", `o.row_data->>'a' = :target::"Int"`},
		{"quoted column", `o."row_data"->>'a' = :target`},
		{"non-ascii identifier suffix", "lower\u00e9(o.op) = :target"},
		{"non-ascii outside literal", "o.op = \u00e9"},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateFilter(tc.expr); err == nil {
				t.Fatalf("accepted %q", tc.expr)
			}
		})
	}

	good := []struct{ name, expr string }{
		{"non-ascii inside string literal", "o.row_data->>'name' = 'caf\u00e9'"},
		{"plain filter", `o.row_data->>'store_id' = :target`},
		{"cast", `(o.row_data->>'store_id')::int = :target::int`},
	}
	for _, tc := range good {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateFilter(tc.expr); err != nil {
				t.Fatalf("rejected %q: %v", tc.expr, err)
			}
		})
	}
}
