package verify

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"testing"
)

func TestM4Verify_BucketIndexStableInRange(t *testing.T) {
	hashes := []int64{0, 1, -1, 42, -42, math.MaxInt64, math.MinInt64 + 1, 1234567890123}
	for _, ranges := range []int{1, 2, 7, 64, 1000} {
		for _, h := range hashes {
			got := BucketIndex(h, ranges)
			if got < 0 || got >= ranges {
				t.Errorf("BucketIndex(%d, %d) = %d, want in [0, %d)", h, ranges, got, ranges)
			}
			if again := BucketIndex(h, ranges); again != got {
				t.Errorf("BucketIndex(%d, %d) = %d then %d, want stable", h, ranges, got, again)
			}
		}
	}
}

func TestM4Verify_ValidateOptions(t *testing.T) {
	tests := []struct {
		name        string
		opts        Options
		wantErrPart string
	}{
		{name: "defaults ok", opts: Options{}},
		{name: "ranges 64", opts: Options{Ranges: 64}},
		{name: "tables qualified", opts: Options{Tables: []string{"public.sale", "public.stocktake_line"}}},
		{name: "table default schema", opts: Options{Tables: []string{"sale"}}},
		{name: "where expression", opts: Options{Where: "t.store_id = 1 AND t.qty > 0"}},
		{name: "negative ranges", opts: Options{Ranges: -1}, wantErrPart: "ranges"},
		{name: "too many table parts", opts: Options{Tables: []string{"a.b.c"}}, wantErrPart: "table"},
		{name: "empty table part", opts: Options{Tables: []string{"public."}}, wantErrPart: "table"},
		{name: "semicolon in where", opts: Options{Where: "1 = 1; DROP TABLE x"}, wantErrPart: "where"},
		{name: "comment dash in where", opts: Options{Where: "1 = 1 -- x"}, wantErrPart: "where"},
		{name: "comment slash in where", opts: Options{Where: "1 = 1 /* x */"}, wantErrPart: "where"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateOptions(tc.opts)
			if tc.wantErrPart == "" {
				if err != nil {
					t.Fatalf("ValidateOptions(%+v) = %v, want nil", tc.opts, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("ValidateOptions(%+v) = nil, want error containing %q", tc.opts, tc.wantErrPart)
			}
			if !strings.Contains(err.Error(), tc.wantErrPart) {
				t.Fatalf("ValidateOptions(%+v) error = %q, want substring %q", tc.opts, err, tc.wantErrPart)
			}
		})
	}
}

func TestM4Verify_ReportEqual(t *testing.T) {
	tests := []struct {
		name string
		rep  Report
		want bool
	}{
		{name: "empty", rep: Report{}, want: true},
		{name: "all equal", rep: Report{Tables: []TableReport{
			{Table: "public.a", RowsA: 1, RowsB: 1, Equal: true},
			{Table: "public.b", RowsA: 2, RowsB: 2, Equal: true},
		}}, want: true},
		{name: "one differs", rep: Report{Tables: []TableReport{
			{Table: "public.a", RowsA: 1, RowsB: 1, Equal: true},
			{Table: "public.b", RowsA: 2, RowsB: 3, Equal: false},
		}}, want: false},
		{name: "error entry not equal", rep: Report{Tables: []TableReport{
			{Table: "public.a", Equal: false, Error: "table does not exist on node"},
		}}, want: false},
		{name: "equal flag false despite no ranges", rep: Report{Tables: []TableReport{
			{Table: "public.a", Equal: false},
		}}, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.rep.Equal(); got != tc.want {
				t.Errorf("Report.Equal() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestM4Verify_ReportTextGolden(t *testing.T) {
	rep := Report{
		Node: "store-017",
		Tables: []TableReport{
			{Table: "public.sale", RowsA: 100, RowsB: 100, Equal: true},
			{Table: "public.price", RowsA: 50, RowsB: 49, Equal: false, Ranges: []RangeMismatch{
				{Range: 3, CountA: 10, CountB: 9, MD5A: "aaa", MD5B: "bbb"},
				{Range: 9, CountA: 10, CountB: 10, MD5A: "ccc", MD5B: "ddd"},
			}},
			{Table: "public.missing", Equal: false, Error: "table does not exist on node"},
		},
	}
	var out bytes.Buffer
	if err := rep.WriteText(&out); err != nil {
		t.Fatalf("WriteText: %v", err)
	}
	want := "" +
		"node: store-017\n" +
		"TABLE                               ROWS_A      ROWS_B  BUCKET_DIFF  STATUS\n" +
		"public.sale                            100         100            0  OK\n" +
		"public.price                            50          49            2  DIFF\n" +
		"public.missing                           0           0            0  ERROR: table does not exist on node\n"
	if got := out.String(); got != want {
		t.Errorf("WriteText output:\n%q\nwant:\n%q", got, want)
	}

	t.Run("no node omits header", func(t *testing.T) {
		r := Report{Tables: []TableReport{{Table: "public.a", RowsA: 1, RowsB: 1, Equal: true}}}
		var b bytes.Buffer
		if err := r.WriteText(&b); err != nil {
			t.Fatalf("WriteText: %v", err)
		}
		if strings.HasPrefix(b.String(), "node:") {
			t.Errorf("WriteText with empty Node = %q, want no node header", b.String())
		}
	})
}

func TestM4Verify_ReportJSONGolden(t *testing.T) {
	rep := Report{
		Node: "store-017",
		Tables: []TableReport{
			{Table: "public.sale", RowsA: 100, RowsB: 100, Equal: true},
			{
				Table: "public.price", RowsA: 50, RowsB: 49, Equal: false,
				Ranges: []RangeMismatch{{
					Range:   3,
					KeyLow:  json.RawMessage(`{"id": 1}`),
					KeyHigh: json.RawMessage(`{"id": 12345678901234567890}`),
					CountA:  10,
					CountB:  9,
					MD5A:    "aaa",
					MD5B:    "bbb",
				}},
				Keys: []KeyDiff{
					{PK: json.RawMessage(`{"id": 12345678901234567890}`), Reason: ReasonOnlyHub},
					{PK: json.RawMessage(`{"id": 2}`), Reason: ReasonChanged},
				},
			},
		},
	}
	var out bytes.Buffer
	if err := rep.WriteJSON(&out); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	want := `{
  "node": "store-017",
  "tables": [
    {
      "table": "public.sale",
      "rows_a": 100,
      "rows_b": 100,
      "equal": true
    },
    {
      "table": "public.price",
      "rows_a": 50,
      "rows_b": 49,
      "equal": false,
      "ranges": [
        {
          "range": 3,
          "key_low": {
            "id": 1
          },
          "key_high": {
            "id": 12345678901234567890
          },
          "count_a": 10,
          "count_b": 9,
          "md5_a": "aaa",
          "md5_b": "bbb"
        }
      ],
      "differing_keys": [
        {
          "pk": {
            "id": 12345678901234567890
          },
          "reason": "only_hub"
        },
        {
          "pk": {
            "id": 2
          },
          "reason": "changed"
        }
      ]
    }
  ]
}
`
	if got := out.String(); got != want {
		t.Errorf("WriteJSON output:\n%s\nwant:\n%s", got, want)
	}
	// The big primary key must stay JSON text, never be decoded to float64.
	if !strings.Contains(out.String(), `12345678901234567890`) {
		t.Errorf("WriteJSON lost exact big integer key text:\n%s", out.String())
	}
}
