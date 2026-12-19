package hub

import (
	"context"
	"net/http"
	"net/url"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
)

func assertCleanErrorText(t *testing.T, fn, in, out string, maxRunes int) {
	t.Helper()
	if !utf8.ValidString(out) {
		t.Fatalf("%s(%q) produced invalid UTF-8: %q", fn, in, out)
	}
	if n := utf8.RuneCountInString(out); n > maxRunes {
		t.Fatalf("%s(%q) length = %d runes, want <= %d", fn, in, n, maxRunes)
	}
	for _, r := range out {
		if unicode.IsControl(r) {
			t.Fatalf("%s(%q) retained control rune %q in %q", fn, in, r, out)
		}
	}
}

func FuzzSanitizePushError(f *testing.F) {
	f.Add("ERROR: duplicate key value violates unique constraint \"t_pkey\" (SQLSTATE 23505) DETAIL: Key (id)=(42) already exists.")
	f.Add("bad row 'secret''s' {\"k\":\"v\"} 123e4567-e89b-12d3-a456-426614174000\n\x00\x07")
	f.Add("row contains (alice, secret)")
	f.Add("")
	f.Add("ééééé")

	f.Fuzz(func(t *testing.T, raw string) {
		out := sanitizePushError(raw)
		assertCleanErrorText(t, "sanitizePushError", raw, out, maxPushErrorRunes)
	})
}

func FuzzSanitizeAckError(f *testing.F) {
	f.Add("apply failed on public.sale\nwith\ttabs\x00and\x1bansi")
	f.Add("éééééééééé")
	f.Add("")

	f.Fuzz(func(t *testing.T, raw string) {
		out := sanitizeAckError(raw)
		assertCleanErrorText(t, "sanitizeAckError", raw, out, maxAckErrorRunes)
	})
}

func FuzzLoadTableParam(f *testing.F) {
	f.Add("public.items", "public.items")
	f.Add("public.pct%251", "public.pct%1")
	f.Add("public.bad%ZZ", "public.bad%ZZ")
	f.Add("app.a%2Fb", "app.a/b")
	f.Add("", "public.items")
	f.Add("public.café", "public.café")

	f.Fuzz(func(t *testing.T, rawSeg, tbl string) {
		rctx := chi.NewRouteContext()
		rctx.URLParams.Add("table", tbl)
		req := &http.Request{
			Method: http.MethodGet,
			URL: &url.URL{
				Path:    "/v1/load/" + tbl,
				RawPath: "/v1/load/" + rawSeg,
			},
		}
		req = req.WithContext(context.WithValue(context.Background(), chi.RouteCtxKey, rctx))
		_, _ = loadTableParam(req)

		if !utf8.ValidString(tbl) {
			return
		}
		rtCtx := chi.NewRouteContext()
		rtCtx.URLParams.Add("table", tbl)
		rtReq := &http.Request{
			Method: http.MethodGet,
			URL: &url.URL{
				Path:    "/v1/load/" + tbl,
				RawPath: "/v1/load/" + url.PathEscape(tbl),
			},
		}
		rtReq = rtReq.WithContext(context.WithValue(context.Background(), chi.RouteCtxKey, rtCtx))
		got, err := loadTableParam(rtReq)
		if err != nil {
			t.Fatalf("loadTableParam round-trip(%q) err = %v", tbl, err)
		}
		if got != tbl {
			t.Fatalf("loadTableParam round-trip(%q) = %q", tbl, got)
		}
	})
}
