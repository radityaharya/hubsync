package load

import (
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// Fuzz targets for the load package: the filter rewrite that splices the node
// id into SQL, the identifier quoting helpers, and the snapshot id check that
// is interpolated into SET TRANSACTION SNAPSHOT. The stream framing half of
// D-018 for the load endpoints is fuzzed in internal/wire (FuzzCompressFraming,
// FuzzDecodeJSONBodies).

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

// sqlTok is one token. adj is true when the token starts right after an
// identifier, number, literal or parameter token with no whitespace between:
// PostgreSQL gives such a pair different meaning ("e'x'", "'a”b'", "and$4").
type sqlTok struct {
	kind, val string
	adj       bool
}

func isIDStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c >= 0x80
}
func isIDPart(c byte) bool { return isIDStart(c) || (c >= '0' && c <= '9') || c == '$' }

func tokenizeSQL(s string) ([]sqlTok, error) {
	var toks []sqlTok
	prevEnd, prevWord := -1, false
	add := func(kind, val string, start, end int) {
		word := kind != "op"
		toks = append(toks, sqlTok{kind, val, word && prevWord && start == prevEnd})
		prevEnd, prevWord = end, word
	}
	for i := 0; i < len(s); {
		c := s[i]
		start := i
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
			add("lit", val.String(), start, i)
		case c == ':' && i+1 < len(s) && s[i+1] == ':':
			add("op", "::", start, i+2)
			i += 2
		case c == ':' && i+1 < len(s) && isIDStart(s[i+1]):
			j := i + 1
			for j < len(s) && isIDPart(s[j]) {
				j++
			}
			add("param", s[i+1:j], start, j)
			i = j
		case isIDStart(c):
			j := i + 1
			for j < len(s) && isIDPart(s[j]) {
				j++
			}
			add("ident", strings.ToLower(s[i:j]), start, j)
			i = j
		case c >= '0' && c <= '9':
			j := i + 1
			for j < len(s) && ((s[j] >= '0' && s[j] <= '9') || s[j] == '.') {
				j++
			}
			for j < len(s) && isIDPart(s[j]) {
				j++
			}
			add("num", s[i:j], start, j)
			i = j
		default:
			add("op", string(c), start, i+1)
			i++
		}
	}
	return toks, nil
}

func FuzzRewriteFilter(f *testing.F) {
	seeds := []string{
		`o.row_data->>'store_id' = :target`,
		`(o.row_data->>'store_id')::text = :target::text`,
		`o.row_data->>'x' = ':target' AND o.row_data->>'store_id' = :target`,
		`o.row_data->>'x' = :other`,
		`o.row_data->>'x' = :target; DROP TABLE x`,
		`o.op = 'I' AND:target IS NULL`,
		`o.op = 'I' OR NOT:target`,
		`o.row_data->>'x' = 'a':target`,
		`o.row_data->>'x' = e:target`,
		`o.row_data->>'x' = 1:target`,
		`o.row_data->>'x' = :target:target`,
		`o.row_data->>'x' = 'it''s' || :target`,
	}
	targets := []string{"store1", "store'1", `st\ore`, "e", "x'; DROP TABLE t; --", "", "\x00", "é"}
	for i, s := range seeds {
		f.Add(s, targets[i%len(targets)])
	}
	for _, tg := range targets {
		f.Add(`o.row_data->>'store_id' = :target`, tg)
	}

	f.Fuzz(func(t *testing.T, expr, target string) {
		fuzzDeadline(t, func() {
			out, err := RewriteFilter(expr, target)
			if err != nil {
				if out != "" {
					t.Fatalf("error with output %q", out)
				}
				return
			}
			// The output must be exactly the operator's filter with every
			// :target token replaced by one string literal of the target, and
			// nothing else: same token stream, the literal holds the target
			// verbatim (so a quote in the target cannot end the literal).
			got, err := tokenizeSQL(out)
			if err != nil {
				t.Fatalf("output does not tokenize: %v\n expr %q target %q\n out  %s", err, expr, target, out)
			}
			want, err := tokenizeSQL(expr)
			if err != nil {
				t.Fatalf("accepted expr does not tokenize: %v", err)
			}
			// Expected: the same tokens, each :target replaced by one literal
			// that is separate (not adjacent) from both neighbours.
			var exp []sqlTok
			afterTarget := false
			for _, tk := range want {
				if tk.kind == "param" && tk.val == "target" {
					exp = append(exp, sqlTok{"lit", target, false})
					afterTarget = true
					continue
				}
				if afterTarget {
					tk.adj = false
				}
				afterTarget = false
				exp = append(exp, tk)
			}
			if len(got) != len(exp) {
				t.Fatalf("token count %d != %d\n expr   %q\n target %q\n out    %s", len(got), len(exp), expr, target, out)
			}
			for i := range got {
				if got[i] != exp[i] {
					t.Fatalf("token %d: %+v != %+v\n expr   %q\n target %q\n out    %s", i, got[i], exp[i], expr, target, out)
				}
			}
			if _, err := RewriteFilter(expr, target); err != nil {
				t.Fatalf("not deterministic: %v", err)
			}
		})
	})
}

func FuzzQuoteTable(f *testing.F) {
	for _, s := range []string{"public.sale", "sale", "a.b.c", ".x", "x.", "", `we"ird.t`, "a;b.c", "é.ü", "a\x00b.c", `"`, "..."} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		fuzzDeadline(t, func() {
			schema, name, err := SplitTableName(raw)
			q, qerr := QuoteTable(raw)
			if (err == nil) != (qerr == nil) {
				t.Fatalf("SplitTableName err=%v QuoteTable err=%v", err, qerr)
			}
			if err != nil {
				return
			}
			if schema == "" || name == "" {
				t.Fatalf("empty part accepted: %q -> %q %q", raw, schema, name)
			}
			// The quoted form is exactly two double quoted identifiers.
			parts, ok := splitQuoted(q)
			if !ok || len(parts) != 2 || parts[0] != schema || parts[1] != name {
				t.Fatalf("QuoteTable(%q) = %s, does not decode to %q.%q (ok=%v parts=%q)", raw, q, schema, name, ok, parts)
			}
			c := QuoteColumn(name)
			cp, ok := splitQuoted(c)
			if !ok || len(cp) != 1 || cp[0] != name {
				t.Fatalf("QuoteColumn(%q) = %s", name, c)
			}
		})
	})
}

// splitQuoted decodes "a"."b" style identifier lists with "" as the escape.
func splitQuoted(s string) ([]string, bool) {
	var parts []string
	i := 0
	for {
		if i >= len(s) || s[i] != '"' {
			return nil, false
		}
		i++
		var b strings.Builder
		closed := false
		for i < len(s) {
			if s[i] == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					b.WriteByte('"')
					i += 2
					continue
				}
				i++
				closed = true
				break
			}
			b.WriteByte(s[i])
			i++
		}
		if !closed {
			return nil, false
		}
		parts = append(parts, b.String())
		if i == len(s) {
			return parts, true
		}
		if s[i] != '.' {
			return nil, false
		}
		i++
	}
}

func FuzzValidSnapshotID(f *testing.F) {
	for _, s := range []string{"00000003-0000001B-1", "", "abc", "0'; DROP TABLE x; --", "00000003-0000001B-1\n", "ÅÅ", "0 0"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		fuzzDeadline(t, func() {
			if !ValidSnapshotID(s) {
				return
			}
			// Interpolated into SQL: only [0-9A-F-] may ever get through.
			if s == "" || !utf8.ValidString(s) {
				t.Fatalf("accepted %q", s)
			}
			for i := 0; i < len(s); i++ {
				c := s[i]
				if (c < '0' || c > '9') && (c < 'A' || c > 'F') && c != '-' {
					t.Fatalf("accepted %q with byte %q", s, c)
				}
			}
		})
	})
}
