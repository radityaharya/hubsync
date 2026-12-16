package syncconf

import (
	"errors"
	"fmt"
)

// FilterToken is one lexical token of a validated route filter expression,
// with byte offsets into the expression.
type FilterToken struct {
	Kind  string // "ident", "param", "dot", "cast", "lparen", "rparen"
	Val   string
	Start int
	End   int
}

// FilterTokens validates expr with the same rules the sync config uses and
// returns its lexer tokens with byte offsets. Route filter substitution uses
// these tokens so :target inside a string literal or after :: is never
// rewritten (D-020).
func FilterTokens(expr string) ([]FilterToken, error) {
	if err := validateFilter(expr); err != nil {
		return nil, fmt.Errorf("invalid filter: %w", err)
	}
	base, err := lexFilter(expr)
	if err != nil {
		return nil, fmt.Errorf("invalid filter: %w", err)
	}
	toks, err := scanFilterTokens(expr)
	if err != nil {
		return nil, fmt.Errorf("invalid filter: %w", err)
	}
	if len(toks) != len(base) {
		return nil, errors.New("invalid filter: token stream mismatch")
	}
	for i := range toks {
		if toks[i].Kind != base[i].kind || toks[i].Val != base[i].val {
			return nil, errors.New("invalid filter: token stream mismatch")
		}
	}
	return toks, nil
}

// scanFilterTokens mirrors lexFilter and records byte offsets for the tokens
// lexFilter returns. It must stay in lockstep with lexFilter; FilterTokens
// checks that the token streams match.
func scanFilterTokens(s string) ([]FilterToken, error) {
	var toks []FilterToken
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
			return nil, errors.New("quoted identifiers are not allowed")
		case c == ':':
			if i+1 < len(s) && s[i+1] == ':' {
				toks = append(toks, FilterToken{Kind: "cast", Val: "::", Start: i, End: i + 2})
				i += 2
				continue
			}
			start := i
			i++
			valStart := i
			for i < len(s) && isIdentPart(s[i]) {
				i++
			}
			if valStart == i {
				return nil, errors.New("invalid ':' in filter")
			}
			toks = append(toks, FilterToken{Kind: "param", Val: s[valStart:i], Start: start, End: i})
		case c == '.':
			toks = append(toks, FilterToken{Kind: "dot", Val: ".", Start: i, End: i + 1})
			i++
		case c == '(':
			toks = append(toks, FilterToken{Kind: "lparen", Val: "(", Start: i, End: i + 1})
			i++
		case c == ')':
			toks = append(toks, FilterToken{Kind: "rparen", Val: ")", Start: i, End: i + 1})
			i++
		case isIdentStart(c):
			start := i
			i++
			for i < len(s) && isIdentPart(s[i]) {
				i++
			}
			toks = append(toks, FilterToken{Kind: "ident", Val: s[start:i], Start: start, End: i})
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
			return nil, errors.New("non-ASCII characters are only allowed inside string literals")
		default:
			i++
		}
	}
	return toks, nil
}
