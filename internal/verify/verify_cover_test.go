package verify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"strings"
	"testing"

	sqlfs "hubsync/sql"
)

// badAbsHash matches abs() applied directly to the raw hash: abs(hashtextextended(...)).
var badAbsHash = regexp.MustCompile(`abs\(\s*hashtextextended\([^()]*\)\s*\)`)

func TestM4Verify_BucketSQLAbsMinInt64(t *testing.T) {
	// Regression: abs(hashtextextended(...)) raises "bigint out of range" for
	// the single hash value -2^63. abs(h % n) is the same mapping as
	// abs(h) % n (|h % n| == |h| % n) and cannot overflow because |h % n| < n.
	for _, name := range []string{"verify_buckets.sql", "verify_bucket_keys.sql"} {
		raw, err := sqlfs.FS.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if badAbsHash.MatchString(string(raw)) {
			t.Errorf("%s still applies abs() to the raw 64-bit hash, which overflows for MinInt64", name)
		}
	}
}

func TestM4Verify_BucketIndexExtremeValues(t *testing.T) {
	// MinInt64 is the one negative int64 whose magnitude is not representable
	// as an int64. BucketIndex must still map it into [0, ranges).
	cases := []struct {
		name   string
		hash   int64
		ranges int
		want   int
	}{
		{name: "MinInt64 range 7", hash: math.MinInt64, ranges: 7, want: 1},
		{name: "MinInt64 range 64", hash: math.MinInt64, ranges: 64, want: 0},
		{name: "MinInt64 range 1", hash: math.MinInt64, ranges: 1, want: 0},
		{name: "MinInt64 plus one range 7", hash: math.MinInt64 + 1, ranges: 7, want: 0},
		{name: "MaxInt64 range 1000", hash: math.MaxInt64, ranges: 1000, want: int(uint64(math.MaxInt64) % 1000)},
		{name: "negative one range 7", hash: -1, ranges: 7, want: 1},
		{name: "zero ranges", hash: 42, ranges: 0, want: 0},
		{name: "negative ranges", hash: 42, ranges: -5, want: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := BucketIndex(tc.hash, tc.ranges)
			if tc.ranges > 0 && (got < 0 || got >= tc.ranges) {
				t.Fatalf("BucketIndex(%d, %d) = %d, want in [0, %d)", tc.hash, tc.ranges, got, tc.ranges)
			}
			if got != tc.want {
				t.Fatalf("BucketIndex(%d, %d) = %d, want %d", tc.hash, tc.ranges, got, tc.want)
			}
		})
	}
}

type failWriter struct {
	err error
}

func (w failWriter) Write([]byte) (int, error) { return 0, w.err }

func TestM4Verify_ReportWriteErrors(t *testing.T) {
	rep := Report{
		Node: "store1",
		Tables: []TableReport{
			{Table: "public.a", RowsA: 1, RowsB: 1, Equal: true},
		},
	}
	wantErr := errors.New("disk full")
	if err := rep.WriteText(failWriter{err: wantErr}); !errors.Is(err, wantErr) {
		t.Errorf("WriteText err = %v, want wrapped %v", err, wantErr)
	}
	if err := rep.WriteJSON(failWriter{err: wantErr}); !errors.Is(err, wantErr) {
		t.Errorf("WriteJSON write err = %v, want wrapped %v", err, wantErr)
	}
	bad := Report{Tables: []TableReport{{
		Table:  "public.a",
		Ranges: []RangeMismatch{{KeyLow: json.RawMessage(`{not json`)}},
	}}}
	var buf bytes.Buffer
	if err := bad.WriteJSON(&buf); err == nil {
		t.Fatal("WriteJSON with invalid raw JSON key = nil error, want encode error")
	}
}

func TestM4Verify_ParseTableAndBuildSQL(t *testing.T) {
	parseCases := []struct {
		name        string
		raw         string
		wantSchema  string
		wantName    string
		wantKey     string
		wantErrPart string
	}{
		{name: "qualified", raw: "public.sale", wantSchema: "public", wantName: "sale", wantKey: "public.sale"},
		{name: "default schema", raw: "sale", wantSchema: "public", wantName: "sale", wantKey: "public.sale"},
		{name: "whitespace trimmed", raw: "  app.sale  ", wantSchema: "app", wantName: "sale", wantKey: "app.sale"},
		{name: "empty", raw: "   ", wantErrPart: "empty"},
		{name: "too many parts", raw: "a.b.c", wantErrPart: "schema.table"},
		{name: "empty schema", raw: ".sale", wantErrPart: "schema.table"},
		{name: "empty table", raw: "public.", wantErrPart: "schema.table"},
	}
	for _, tc := range parseCases {
		t.Run("parse/"+tc.name, func(t *testing.T) {
			schema, name, key, err := parseTable(tc.raw)
			if tc.wantErrPart != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErrPart) {
					t.Fatalf("parseTable(%q) = %q/%q/%q, %v; want error containing %q",
						tc.raw, schema, name, key, err, tc.wantErrPart)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseTable(%q): %v", tc.raw, err)
			}
			if schema != tc.wantSchema || name != tc.wantName || key != tc.wantKey {
				t.Errorf("parseTable(%q) = %q/%q/%q, want %q/%q/%q",
					tc.raw, schema, name, key, tc.wantSchema, tc.wantName, tc.wantKey)
			}
		})
	}

	pk := buildPKExpr([]string{"id", "note'col"})
	wantPK := `jsonb_build_object('id', t."id", 'note''col', t."note'col")`
	if pk != wantPK {
		t.Errorf("buildPKExpr = %q, want %q", pk, wantPK)
	}

	sqlText := buildTableSQL("SELECT 1 FROM /*table*/ WHERE /*pk_expr*/ /*where*/",
		"Weird.Schema", `tab"le`, pk, "  t.id = 1  ")
	for _, want := range []string{
		`"Weird.Schema"."tab""le"`,
		wantPK,
		`WHERE (t.id = 1)`,
	} {
		if !strings.Contains(sqlText, want) {
			t.Errorf("buildTableSQL missing %q:\n%s", want, sqlText)
		}
	}
	noWhere := buildTableSQL("SELECT 1 /*where*/", "public", "t", pk, "   ")
	if strings.Contains(noWhere, "WHERE") {
		t.Errorf("buildTableSQL with blank where = %q, want no WHERE", noWhere)
	}
	if err := ValidateOptions(Options{Where: "   "}); err != nil {
		t.Errorf("ValidateOptions blank where err = %v, want nil", err)
	}
	if err := ValidateOptions(Options{Ranges: 0}); err != nil {
		t.Errorf("ValidateOptions zero ranges err = %v, want nil", err)
	}
}

func TestM4Verify_CompareRejectsBadInputBeforeDatabase(t *testing.T) {
	if _, err := Compare(context.Background(), nil, nil, Options{}); err == nil {
		t.Fatal("Compare nil pools = nil error, want error")
	}
	if _, err := Compare(context.Background(), nil, nil, Options{Ranges: -1}); err == nil {
		t.Fatal("Compare nil pools bad ranges = nil error, want error")
	}
	if _, err := Compare(context.Background(), nil, nil, Options{Tables: []string{"a.b.c"}}); err == nil {
		t.Fatal("Compare nil pools bad table = nil error, want error")
	}
}

func TestM4Verify_BuildTableSQLDoesNotRescanIdentifiers(t *testing.T) {
	pk := buildPKExpr([]string{"id/*where*/", "k/*pk_expr*/"})
	out := buildTableSQL("SELECT /*pk_expr*/ FROM /*table*/ WHERE /*where*/",
		"public", "t/*pk_expr*/", pk, "t.id = 1")
	for _, want := range []string{
		pk,
		`"public"."t/*pk_expr*/"`,
		`WHERE (t.id = 1)`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("buildTableSQL output missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, `"public"."t"`) {
		t.Errorf("buildTableSQL rescanned a placeholder in an identifier:\n%s", out)
	}
}

func TestM4Verify_ParseTableRejectsNUL(t *testing.T) {
	if _, _, _, err := parseTable("public.a\x00b"); err == nil {
		t.Fatal("parseTable accepted a NUL byte")
	}
}
