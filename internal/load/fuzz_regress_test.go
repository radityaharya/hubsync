package load

import (
	"strings"
	"testing"
)

// Found by FuzzRewriteFilter: the target literal must stay a token of its own.
// "'a':target" used to become the single literal 'a”x' (doubled quote), which
// changes the meaning of the filter; ":target'b'" had the same problem on the
// other side.
func TestTLOAD_FUZZ_RewriteFilterKeepsLiteralApart(t *testing.T) {
	cases := []struct{ name, expr string }{
		{"literal before", `o.row_data->>'x' = 'a':target`},
		{"literal after", `o.row_data->>'x' = :target'b'`},
		{"two targets", `o.row_data->>'x' = :target:target`},
		{"keyword before", `o.op = 'I' AND:target IS NULL`},
		{"number before", `o.op = 1:target`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, err := RewriteFilter(tc.expr, "n'1")
			if err != nil {
				t.Skipf("filter rejected: %v", err)
			}
			toks, err := tokenizeSQL(out)
			if err != nil {
				t.Fatalf("output does not tokenize: %v", err)
			}
			want, _ := tokenizeSQL(tc.expr)
			if len(toks) != len(want) {
				t.Fatalf("token count %d != %d: %s", len(toks), len(want), out)
			}
			for i := range toks {
				if toks[i].kind == "lit" && toks[i].val == "n'1" && (toks[i].adj || (i+1 < len(toks) && toks[i+1].adj)) {
					t.Fatalf("target literal glued to a neighbour token: %s", out)
				}
			}
		})
	}
}

// pgx.Identifier.Sanitize silently drops NUL bytes, so a name with a NUL would
// quote to a different, valid identifier. PostgreSQL names cannot contain NUL.
func TestTLOAD_FUZZ_QuoteTableRejectsNUL(t *testing.T) {
	for _, raw := range []string{"a\x00b.c", "a.b\x00c", "\x00"} {
		if q, err := QuoteTable(raw); err == nil {
			t.Errorf("QuoteTable(%q) = %s, want an error", raw, q)
		}
		if _, _, err := SplitTableName(raw); err == nil || !strings.Contains(err.Error(), "NUL") {
			if err == nil {
				t.Errorf("SplitTableName(%q) accepted a NUL byte", raw)
			}
		}
	}
}
