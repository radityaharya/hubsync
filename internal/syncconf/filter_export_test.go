package syncconf

import (
	"strings"
	"testing"
)

func TestSyncConf_FilterTokens_ValidatesAndOffsets(t *testing.T) {
	expr := `(o.row_data->>'store_id')::text = :target AND o.row_data->>'note' = ':target'`
	toks, err := FilterTokens(expr)
	if err != nil {
		t.Fatalf("FilterTokens(%q): %v", expr, err)
	}
	var params []FilterToken
	for _, tok := range toks {
		if tok.Start < 0 || tok.End > len(expr) || tok.Start >= tok.End {
			t.Fatalf("token %+v offsets outside %q", tok, expr)
		}
		if got := expr[tok.Start:tok.End]; tok.Kind != "ident" && got == "" {
			t.Fatalf("empty slice for token %+v", tok)
		}
		if tok.Kind == "param" {
			params = append(params, tok)
			if got := expr[tok.Start:tok.End]; got != ":"+tok.Val {
				t.Fatalf("param slice = %q, want %q", got, ":"+tok.Val)
			}
		}
	}
	if len(params) != 1 || params[0].Val != "target" {
		t.Fatalf("params = %+v, want one :target (quoted literal must not lex as param)", params)
	}
	if got := expr[params[0].Start:params[0].End]; got != ":target" {
		t.Fatalf("param source = %q, want :target", got)
	}
}

func TestSyncConf_FilterTokens_RejectsInvalid(t *testing.T) {
	bad := []string{
		`1=1); DROP TABLE x; --`,
		`o.row_data->>'x' = $1`,
		`o.row_data->>'x' = 'a' /* comment */`,
		`o.row_data->>'x' = 'a' -- comment`,
		`o.row_data->>'x' = :other`,
		`"o".op = :target`,
		``,
	}
	for _, expr := range bad {
		t.Run(expr, func(t *testing.T) {
			if _, err := FilterTokens(expr); err == nil {
				t.Fatalf("FilterTokens(%q) accepted invalid expression", expr)
			}
		})
	}
}

func TestSyncConf_FilterTokens_StringLiteralUnchanged(t *testing.T) {
	expr := `o.row_data->>'note' = ':target'`
	toks, err := FilterTokens(expr)
	if err != nil {
		t.Fatalf("FilterTokens: %v", err)
	}
	for _, tok := range toks {
		if tok.Kind == "param" {
			t.Fatalf("found param token %+v inside string literal %q", tok, expr)
		}
		if strings.Contains(expr[tok.Start:tok.End], ":target") && tok.Kind != "ident" {
			t.Fatalf("unexpected token %+v", tok)
		}
	}
}
