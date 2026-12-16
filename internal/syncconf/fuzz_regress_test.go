package syncconf

import "testing"

// Found by the route predicate fuzz target: control characters other than
// space, tab, CR and LF used to pass validation and reach the generated SQL
// (a NUL byte makes the whole outbox content query fail).
func TestSyncConf_FUZZ_Filter_ControlCharacters(t *testing.T) {
	for _, c := range []string{"\x00", "\x01", "\x0b", "\x0c", "\x1b", "\x7f"} {
		expr := "o.op" + c + "= 'I'"
		if err := validateFilter(expr); err == nil {
			t.Errorf("validateFilter accepted control character %q", c)
		}
		if _, err := FilterTokens(expr); err == nil {
			t.Errorf("FilterTokens accepted control character %q", c)
		}
	}
	for _, expr := range []string{"o.op\t=\n'I'\r", "o.op = 'a\x00b'"} {
		if _, err := FilterTokens(expr); err != nil {
			t.Errorf("FilterTokens(%q) = %v; whitespace and literal contents stay legal", expr, err)
		}
	}
}

// Found by FuzzBuildPredicate (input `o.pk\`): a backslash outside a string
// literal is not a PostgreSQL operator character. It passed validation and then
// made the whole outbox content query fail with a syntax error for every batch
// on that route. It must be rejected when the config is validated.
func TestSyncConf_FUZZ_Filter_BackslashOutsideLiteral(t *testing.T) {
	for _, expr := range []string{`o.pk\`, `o.pk \ 1`, `o.row_data->>'a' = :target\`} {
		if err := validateFilter(expr); err == nil {
			t.Errorf("validateFilter accepted %q", expr)
		}
		if _, err := FilterTokens(expr); err == nil {
			t.Errorf("FilterTokens accepted %q", expr)
		}
	}
	// Inside a literal a backslash is data (standard_conforming_strings).
	if _, err := FilterTokens(`o.row_data->>'a' = 'x\y'`); err != nil {
		t.Errorf("backslash inside a literal rejected: %v", err)
	}
}
