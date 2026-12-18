package syncconf

import (
	"errors"
	"fmt"
	"strings"
)

type filterToken struct {
	kind string // "ident", "param", "dot", "cast", "lparen", "rparen"
	val  string
}

// validateFilter is the M0 lexical check for route filter expressions.
// It rejects statement separators, SQL comments and dollar-quoting, and allows
// references only to o.row_data, o.pk, o.op and :target. Casts are allowed
// (:: and CAST(... AS ...)) only to the primitive type allowlist.
func validateFilter(expr string) error {
	if strings.Contains(expr, ";") {
		return errors.New("must not contain ';'")
	}
	if strings.Contains(expr, "--") {
		return errors.New("must not contain '--'")
	}
	if strings.Contains(expr, "/*") {
		return errors.New("must not contain '/*'")
	}
	if strings.Contains(expr, "$") {
		return errors.New("must not contain '$'")
	}
	tokens, err := lexFilter(expr)
	if err != nil {
		return err
	}
	if len(tokens) == 0 {
		return errors.New("must not be empty")
	}

	pendingCast := false
	var parenCast []bool
	for i := 0; i < len(tokens); {
		tok := tokens[i]
		switch tok.kind {
		case "param":
			if tok.val != "target" {
				return fmt.Errorf("may reference only :target, got :%s", tok.val)
			}
			i++
		case "ident":
			lower := strings.ToLower(tok.val)
			if lower == "o" && i+2 < len(tokens) && tokens[i+1].kind == "dot" && tokens[i+2].kind == "ident" {
				col := strings.ToLower(tokens[i+2].val)
				if col == "row_data" || col == "pk" || col == "op" {
					i += 3
					continue
				}
				return fmt.Errorf("may reference only o.row_data, o.pk, o.op and :target, got o.%s", tokens[i+2].val)
			}
			if lower == "cast" {
				if i+1 >= len(tokens) || tokens[i+1].kind != "lparen" {
					return errors.New("CAST must be followed by '('")
				}
				pendingCast = true
				i++
				continue
			}
			if lower == "as" {
				inCast := false
				for _, isCast := range parenCast {
					if isCast {
						inCast = true
						break
					}
				}
				if !inCast {
					return errors.New("AS is only allowed inside CAST(... AS <type>)")
				}
				if i+1 >= len(tokens) || tokens[i+1].kind != "ident" || !isAllowedCastType(strings.ToLower(tokens[i+1].val)) {
					return errors.New("cast target type is not in the allowlist")
				}
				i += 2
				continue
			}
			if isFilterKeyword(lower) {
				i++
				continue
			}
			return fmt.Errorf("may reference only o.row_data, o.pk, o.op and :target, got %q", tok.val)
		case "cast":
			if i+1 >= len(tokens) || tokens[i+1].kind != "ident" || !isAllowedCastType(strings.ToLower(tokens[i+1].val)) {
				return errors.New("cast target type is not in the allowlist")
			}
			i += 2
		case "lparen":
			isCast := pendingCast
			pendingCast = false
			parenCast = append(parenCast, isCast)
			i++
		case "rparen":
			if len(parenCast) > 0 {
				parenCast = parenCast[:len(parenCast)-1]
			}
			i++
		case "dot":
			return fmt.Errorf("unexpected token %q", tok.val)
		default:
			i++
		}
	}
	return nil
}

func isAllowedCastType(s string) bool {
	switch s {
	case "text", "int", "integer", "bigint", "numeric", "date", "timestamptz", "boolean", "uuid":
		return true
	}
	return false
}

// normalizeFilterForCompare canonicalizes a validated filter for equality:
// unquoted words are lowercased (PostgreSQL folds unquoted identifiers and
// keywords), whitespace outside string literals is dropped except where two
// adjacent word-or-literal tokens need a separator, and literal bytes are
// preserved. Filters that differ only in formatting compare equal.
func normalizeFilterForCompare(expr string) string {
	var b strings.Builder
	prevAtom := false // previous token was a word or string literal
	for i := 0; i < len(expr); {
		c := expr[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '\'':
			start := i
			i++
			for i < len(expr) {
				if expr[i] == '\'' {
					if i+1 < len(expr) && expr[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			if prevAtom {
				b.WriteByte(' ')
			}
			b.WriteString(expr[start:i])
			prevAtom = true
		case isFilterWordByte(c):
			start := i
			for i < len(expr) && isFilterWordByte(expr[i]) {
				i++
			}
			if prevAtom {
				b.WriteByte(' ')
			}
			b.WriteString(strings.ToLower(expr[start:i]))
			prevAtom = true
		default:
			b.WriteByte(c)
			prevAtom = false
			i++
		}
	}
	return b.String()
}

func isFilterWordByte(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
		(c >= '0' && c <= '9') || c >= 0x80
}

func lexFilter(s string) ([]filterToken, error) {
	var toks []filterToken
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '\'':
			i++
			closed := false
			for i < len(s) {
				if s[i] == '\'' {
					if i+1 < len(s) && s[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return nil, errors.New("unterminated string literal")
			}
		case c == '"':
			// Quoted identifiers are case-sensitive in Postgres, so they cannot be
			// matched against the lower-case keyword allowlist. Nothing legitimate
			// needs them: o.row_data, o.pk and o.op are lower case.
			return nil, errors.New("quoted identifiers are not allowed")
		case c == ':':
			if i+1 < len(s) && s[i+1] == ':' {
				toks = append(toks, filterToken{kind: "cast", val: "::"})
				i += 2
				continue
			}
			i++
			start := i
			for i < len(s) && isIdentPart(s[i]) {
				i++
			}
			if start == i {
				return nil, errors.New("invalid ':' in filter")
			}
			toks = append(toks, filterToken{kind: "param", val: s[start:i]})
		case c == '.':
			toks = append(toks, filterToken{kind: "dot", val: "."})
			i++
		case c == '(':
			toks = append(toks, filterToken{kind: "lparen", val: "("})
			i++
		case c == ')':
			toks = append(toks, filterToken{kind: "rparen", val: ")"})
			i++
		case isIdentStart(c):
			start := i
			i++
			for i < len(s) && isIdentPart(s[i]) {
				i++
			}
			toks = append(toks, filterToken{kind: "ident", val: s[start:i]})
		case c >= '0' && c <= '9':
			i++
			for i < len(s) && ((s[i] >= '0' && s[i] <= '9') || s[i] == '.') {
				i++
			}
		case c == '\\':
			// Not a PostgreSQL operator character outside a literal: a syntax
			// error at query time, so reject it when the config is validated.
			return nil, errors.New("backslash is only allowed inside string literals")
		case c < 0x20 || c == 0x7f:
			// Whitespace was handled above. Any other control character is
			// either ignored by this lexer or fatal to the query (NUL).
			return nil, errors.New("control characters are not allowed")
		case c >= 0x80:
			// Postgres allows bytes >= 0x80 inside identifiers, so "lower<e-acute>"
			// is one identifier to Postgres but the keyword "lower" to this lexer.
			// Non-ASCII is only legal inside a '...' literal, handled above.
			return nil, errors.New("non-ASCII characters are only allowed inside string literals")
		default:
			// Operators are not validated beyond the checks above.
			i++
		}
	}
	return toks, nil
}

func isIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isIdentPart(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}

func isFilterKeyword(s string) bool {
	switch s {
	case "and", "or", "not", "is", "null", "true", "false", "in", "between",
		"like", "ilike", "similar", "to", "escape", "case", "when", "then",
		"else", "end", "coalesce", "nullif", "greatest", "least",
		"lower", "upper", "trim", "btrim", "ltrim", "rtrim", "length",
		"substring", "exists", "distinct", "any", "all", "some",
		"current_date", "current_timestamp":
		return true
	}
	return false
}
