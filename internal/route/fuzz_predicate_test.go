package route_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"hubsync/internal/route"
	"hubsync/internal/syncconf"
)

// Fuzz oracle for the routing predicate (spec section 6 routing, D-020): for
// ANY rule input BuildPredicate either fails or returns SQL in which
//
//   - outside string literals there is no ';', no '"', no comment opener, no
//     '$' other than the single parameter $4 and no ':target' left over,
//   - every unquoted identifier comes from a fixed allowlist (the generated
//     skeleton, the filter keywords and the cast type allowlist),
//   - the token stream equals the token stream of the filter the operator
//     wrote with :target read as $4 (so substitution never merges, splits or
//     re-quotes anything, e.g. "and:target" must not become the identifier
//     "and$4"),
//   - it agrees with syncconf's own validation of the filter.

const fuzzInputDeadline = 10 * time.Second

func fuzzDeadline(t *testing.T, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(fuzzInputDeadline):
		t.Fatalf("input did not finish within %s (hang)", fuzzInputDeadline)
	}
}

// sqlTok is one token of the independent, PostgreSQL faithful tokenizer.
type sqlTok struct {
	kind string // "ident", "lit", "num", "param", "op"
	val  string
}

func isIDStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c >= 0x80
}

func isIDPart(c byte) bool { return isIDStart(c) || (c >= '0' && c <= '9') || c == '$' }

// tokenizeSQL splits s the way PostgreSQL does for the subset of SQL a routing
// predicate may contain. ":name" and "$N" are both "param" tokens whose val is
// the parameter text normalised to "$4" for :target. Identifier characters
// include '$' as in PostgreSQL, so "and$4" is one identifier.
func tokenizeSQL(s string) ([]sqlTok, error) {
	var toks []sqlTok
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '\'':
			var val strings.Builder
			i++
			closed := false
			for i < len(s) {
				if s[i] == '\'' {
					if i+1 < len(s) && s[i+1] == '\'' {
						val.WriteByte('\'')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				val.WriteByte(s[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("unterminated literal in %q", s)
			}
			toks = append(toks, sqlTok{"lit", val.String()})
		case c == ':' && i+1 < len(s) && s[i+1] == ':':
			toks = append(toks, sqlTok{"op", "::"})
			i += 2
		case c == ':' && i+1 < len(s) && isIDStart(s[i+1]):
			j := i + 1
			for j < len(s) && isIDPart(s[j]) {
				j++
			}
			name := s[i+1 : j]
			if name == "target" {
				toks = append(toks, sqlTok{"param", "$4"})
			} else {
				toks = append(toks, sqlTok{"param", ":" + name})
			}
			i = j
		case c == '$' && i+1 < len(s) && s[i+1] >= '0' && s[i+1] <= '9':
			j := i + 1
			for j < len(s) && s[j] >= '0' && s[j] <= '9' {
				j++
			}
			toks = append(toks, sqlTok{"param", s[i:j]})
			i = j
		case isIDStart(c):
			j := i + 1
			for j < len(s) && isIDPart(s[j]) {
				j++
			}
			toks = append(toks, sqlTok{"ident", strings.ToLower(s[i:j])})
			i = j
		case c >= '0' && c <= '9':
			j := i + 1
			for j < len(s) && ((s[j] >= '0' && s[j] <= '9') || s[j] == '.') {
				j++
			}
			// PostgreSQL treats trailing identifier characters as part of a
			// malformed number ("trailing junk after numeric literal").
			for j < len(s) && isIDPart(s[j]) {
				j++
			}
			toks = append(toks, sqlTok{"num", s[i:j]})
			i = j
		default:
			toks = append(toks, sqlTok{"op", string(c)})
			i++
		}
	}
	return toks, nil
}

// allowedIdents is every unquoted identifier a predicate may contain.
var allowedIdents = map[string]bool{
	// generated skeleton
	"and": true, "or": true, "o": true, "og": true, "table_name": true, "node_group": true,
	"origin": true, "false": true,
	// filter columns
	"row_data": true, "pk": true, "op": true,
	// filter keywords (syncconf isFilterKeyword) and CAST syntax
	"not": true, "is": true, "null": true, "true": true, "in": true, "between": true,
	"like": true, "ilike": true, "similar": true, "to": true, "escape": true, "case": true,
	"when": true, "then": true, "else": true, "end": true, "coalesce": true, "nullif": true,
	"greatest": true, "least": true, "lower": true, "upper": true, "trim": true, "btrim": true,
	"ltrim": true, "rtrim": true, "length": true, "substring": true, "exists": true,
	"distinct": true, "any": true, "all": true, "some": true, "current_date": true,
	"current_timestamp": true, "cast": true, "as": true,
	// cast type allowlist
	"text": true, "int": true, "integer": true, "bigint": true, "numeric": true, "date": true,
	"timestamptz": true, "boolean": true, "uuid": true,
}

// scanUnsafe walks the raw SQL text and reports a violation of the character
// level rules outside string literals.
func scanUnsafe(sql string) error {
	for i := 0; i < len(sql); {
		c := sql[i]
		if c == '\'' {
			i++
			for i < len(sql) {
				if sql[i] == '\'' {
					if i+1 < len(sql) && sql[i+1] == '\'' {
						i += 2
						continue
					}
					break
				}
				i++
			}
			if i >= len(sql) {
				return fmt.Errorf("unterminated string literal")
			}
			i++
			continue
		}
		switch {
		case c == ';':
			return fmt.Errorf("statement separator outside a literal at %d", i)
		case c == '"':
			return fmt.Errorf("quoted identifier outside a literal at %d", i)
		case c == '\\':
			return fmt.Errorf("backslash outside a literal at %d", i)
		case c == 0:
			return fmt.Errorf("NUL outside a literal at %d", i)
		case c == '-' && i+1 < len(sql) && sql[i+1] == '-':
			return fmt.Errorf("line comment at %d", i)
		case c == '/' && i+1 < len(sql) && sql[i+1] == '*':
			return fmt.Errorf("block comment at %d", i)
		case c == '$':
			if !strings.HasPrefix(sql[i:], "$4") || (i+2 < len(sql) && sql[i+2] >= '0' && sql[i+2] <= '9') {
				return fmt.Errorf("unexpected '$' at %d", i)
			}
		case c == ':':
			if i+1 < len(sql) && sql[i+1] == ':' {
				i += 2
				continue
			}
			return fmt.Errorf("stray ':' (leftover parameter) at %d", i)
		case c >= 0x80:
			return fmt.Errorf("non-ASCII outside a literal at %d", i)
		}
		i++
	}
	return nil
}

func lit(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func checkPredicate(t *testing.T, table, from, to, filter string, sql string) {
	t.Helper()
	if err := scanUnsafe(sql); err != nil {
		t.Fatalf("unsafe predicate: %v\n filter %q\n sql    %s", err, filter, sql)
	}
	got, err := tokenizeSQL(sql)
	if err != nil {
		t.Fatalf("predicate does not tokenize: %v", err)
	}
	for _, tk := range got {
		if tk.kind == "ident" && !allowedIdents[tk.val] {
			t.Fatalf("unquoted identifier %q in predicate\n filter %q\n sql    %s", tk.val, filter, sql)
		}
		if tk.kind == "param" && tk.val != "$4" {
			t.Fatalf("parameter %q in predicate\n filter %q\n sql    %s", tk.val, filter, sql)
		}
	}

	want := "AND o.origin <> $4 AND ((o.table_name = " + lit(table) + " AND og.node_group = " + lit(from)
	if strings.TrimSpace(filter) != "" {
		want += " AND (" + filter + ")"
	}
	want += "))"
	wantToks, err := tokenizeSQL(want)
	if err != nil {
		t.Fatalf("expected skeleton does not tokenize: %v", err)
	}
	if len(got) != len(wantToks) {
		t.Fatalf("token count %d != %d (substitution merged or split tokens)\n filter %q\n sql    %s", len(got), len(wantToks), filter, sql)
	}
	for i := range got {
		if got[i] != wantToks[i] {
			t.Fatalf("token %d: %+v != %+v (substitution changed the filter)\n filter %q\n sql    %s", i, got[i], wantToks[i], filter, sql)
		}
	}
}

func FuzzBuildPredicate(f *testing.F) {
	seeds := []string{
		``, `   `,
		`o.row_data->>'store_id' = :target`,
		`(o.row_data->>'store_id')::text = :target::text AND o.row_data->>'note' = ':target'`,
		`CAST(o.row_data->>'qty' AS integer) > 3 OR o.op IN ('I','U')`,
		`o.row_data->>'a' = 'it''s :target'`,
		`1=1); DROP TABLE x; --`,
		`o.row_data->>'x' = $1`,
		`o.row_data->>'x' = 'a' /* hi */`,
		`"lower"(o.op) = 'I'`,
		`o.row_data->>'x'::regclass = :target`,
		`o.row_data->>'x' = 'unterminated`,
		`o.op = 'I' AND:target IS NULL`,
		`o.op = 'I' OR NOT:target`,
		`o.op = 'I' AND 1:target`,
		`o.row_data->>'x' = :target'abc'`,
		`e'\'' OR true`,
		`o.row_data->>'a' LIKE 'x' ESCAPE '\'`,
		`lower(o.op)=lower(:target)`,
		`o.pk->>'id' = :target::text`,
		`o.row_data->>'x' = :other`,
		"o.op\x00= 'I'",
		"o.op = 'I'\u00a0AND true",
	}
	for _, s := range seeds {
		f.Add("public.price", "hub", "store", s)
	}
	f.Add("public.we'ird", "st'ore", "store", ``)
	f.Add("a;b", "hub", "hub", `o.op = 'I'`)
	f.Add("public.price", "hub", "store", `o.row_data->>'x' = 'a' -- hi`)

	f.Fuzz(func(t *testing.T, table, from, to, filter string) {
		fuzzDeadline(t, func() {
			rules := []route.Rule{{Table: table, FromGroup: from, ToGroup: to, Filter: filter}}
			sql, nargs, err := route.BuildPredicate(rules, []string{table}, to)

			// validate-then-accept consistency with the sync config rules.
			var vErr error
			if strings.TrimSpace(filter) != "" {
				_, vErr = syncconf.FilterTokens(filter)
			}
			if (err == nil) != (vErr == nil) {
				t.Fatalf("BuildPredicate err=%v but syncconf.FilterTokens err=%v for filter %q", err, vErr, filter)
			}
			if err != nil {
				if sql != "" || nargs != 0 {
					t.Fatalf("error with sql %q nargs %d", sql, nargs)
				}
				return
			}
			if nargs != 1 {
				t.Fatalf("nargs = %d, want 1", nargs)
			}
			checkPredicate(t, table, from, to, filter, sql)

			// Same result for a second call and when the rule is not the only
			// one: sorting and filtering must not alter a rendered rule.
			again, _, err := route.BuildPredicate(rules, []string{table}, to)
			if err != nil || again != sql {
				t.Fatalf("not deterministic: %q vs %q (%v)", sql, again, err)
			}
		})
	})
}

// FuzzBuildPredicateNoMatch: rules for another group or another channel never
// leak into the SQL, whatever their content.
func FuzzBuildPredicateNoMatch(f *testing.F) {
	f.Add("public.price", "store", "o.op = 'I'; DROP TABLE x")
	f.Add("public.other", "hub", "")

	f.Fuzz(func(t *testing.T, table, group, filter string) {
		fuzzDeadline(t, func() {
			rules := []route.Rule{
				{Table: table, FromGroup: "hub", ToGroup: group, Filter: filter},
			}
			// Different target group, and a table that is not in the channel.
			for _, tc := range []struct {
				channel []string
				target  string
			}{
				{[]string{table}, group + "x"},
				{[]string{table + "x"}, group},
				{nil, group},
			} {
				sql, nargs, err := route.BuildPredicate(rules, tc.channel, tc.target)
				if err != nil || sql != "AND false" || nargs != 0 {
					t.Fatalf("unmatched rule rendered: %q %d %v", sql, nargs, err)
				}
			}
		})
	})
}

// Regression for a crash the fuzzer found: substituting :target by $4 must not
// glue the parameter onto the previous token. "AND:target" became "AND$4",
// which PostgreSQL reads as the single unquoted identifier "and$4".
func TestTROUTE_FUZZ_TargetSubstitutionKeepsTokensApart(t *testing.T) {
	for _, filter := range []string{
		`o.op = 'I' AND:target IS NULL`,
		`o.op = 'I' OR NOT:target`,
		`o.op = 'I' AND 1:target = 1`,
		`o.op = 1.:target`,
		`o.op = :target:target`,
	} {
		t.Run(filter, func(t *testing.T) {
			rules := []route.Rule{{Table: "public.price", FromGroup: "hub", ToGroup: "store", Filter: filter}}
			sql, _, err := route.BuildPredicate(rules, []string{"public.price"}, "store")
			if err != nil {
				t.Skipf("filter rejected: %v", err)
			}
			checkPredicate(t, "public.price", "hub", "store", filter, sql)
		})
	}
}
