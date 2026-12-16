package wire

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
)

const testBatchID = "0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f"

func testHeader(rowCount int) *Header {
	return &Header{
		BatchID:       uuid.MustParse(testBatchID),
		Node:          "store-017",
		Channel:       "trading",
		SchemaVersion: 12,
		FromNo:        0,
		ToNo:          10_000_000,
		TxnCount:      1,
		RowCount:      rowCount,
	}
}

func testRow() *Row {
	return &Row{
		C:      88121,
		Seq:    4802,
		Origin: "store-017",
		T:      "public.sale",
		Op:     "I",
		PK:     json.RawMessage(`{"site_id":17,"sale_id":9001}`),
		Row:    json.RawMessage(`{"site_id":17,"sale_id":9001,"total":"125000.00","paid_at":"2026-12-16T02:11:09Z"}`),
	}
}

func encodeBatch(t *testing.T, h *Header, rows []*Row) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	if err := enc.WriteHeader(h); err != nil {
		t.Fatalf("WriteHeader: %v", err)
	}
	for _, r := range rows {
		if err := enc.WriteRow(r); err != nil {
			t.Fatalf("WriteRow: %v", err)
		}
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	return buf.Bytes()
}

func decodeAll(r io.Reader) (*Header, []*Row, error) {
	dec := NewDecoder(r)
	h, err := dec.Header()
	if err != nil {
		return nil, nil, err
	}
	var rows []*Row
	for {
		row, err := dec.Next()
		if err == io.EOF {
			return h, rows, nil
		}
		if err != nil {
			return h, rows, err
		}
		rows = append(rows, row)
	}
}

func TestWire_RoundTrip(t *testing.T) {
	tests := []struct {
		name string
		rows []*Row
	}{
		{name: "zero rows", rows: nil},
		{name: "one row", rows: []*Row{testRow()}},
		{name: "many rows", rows: []*Row{
			testRow(),
			{
				C: 88121, Seq: 4803, Origin: "store-017", T: "public.sale_line", Op: "I",
				PK:  json.RawMessage(`{"site_id":17,"sale_id":9001,"line_no":1}`),
				Row: json.RawMessage(`{"site_id":17,"sale_id":9001,"line_no":1,"item_id":5521,"qty":"2"}`),
			},
			{
				C: 88122, Seq: 1, Origin: "store-017", T: "public.product", Op: "D",
				PK:  json.RawMessage(`{"sku":"A-1"}`),
				Row: json.RawMessage(`{"sku":"A-1","name":"café ☕"}`),
			},
		}},
		{name: "unicode", rows: []*Row{{
			C: 88121, Seq: 1, Origin: "store-017", T: "public.t", Op: "U",
			PK:  json.RawMessage(`{"id":"ключ","emoji":"🙂"}`),
			Row: json.RawMessage(`{"name":"日本語 テスト","escaped":"a\"b\\c\n"}`),
		}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := testHeader(len(tc.rows))
			body := encodeBatch(t, h, tc.rows)
			gotH, gotRows, err := decodeAll(bytes.NewReader(body))
			if err != nil {
				t.Fatalf("decodeAll: %v", err)
			}
			if *gotH != *h {
				t.Fatalf("header mismatch:\n got %+v\nwant %+v", gotH, h)
			}
			if len(gotRows) != len(tc.rows) {
				t.Fatalf("row count = %d, want %d", len(gotRows), len(tc.rows))
			}
			for i := range tc.rows {
				want := tc.rows[i]
				got := gotRows[i]
				if got.C != want.C || got.Seq != want.Seq || got.Origin != want.Origin ||
					got.T != want.T || got.Op != want.Op {
					t.Errorf("row %d fields: got %+v want %+v", i, got, want)
				}
				if string(got.PK) != string(want.PK) {
					t.Errorf("row %d PK: got %s want %s", i, got.PK, want.PK)
				}
				if string(got.Row) != string(want.Row) {
					t.Errorf("row %d Row: got %s want %s", i, got.Row, want.Row)
				}
			}
		})
	}
}

func TestWire_RoundTrip_NumericBytes(t *testing.T) {
	row := &Row{
		C:      88121,
		Seq:    1,
		Origin: "store-017",
		T:      "public.sale",
		Op:     "I",
		PK:     json.RawMessage(`{"id":9007199254740993}`),
		Row:    json.RawMessage(`{"total":125000.00,"big":9007199254740993,"frac":12345678901234567890.123456789}`),
	}
	body := encodeBatch(t, testHeader(1), []*Row{row})
	gotH, gotRows, err := decodeAll(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("decodeAll: %v", err)
	}
	if gotH.RowCount != 1 || len(gotRows) != 1 {
		t.Fatalf("unexpected rows: %d", len(gotRows))
	}
	if string(gotRows[0].Row) != string(row.Row) {
		t.Fatalf("row bytes changed:\n got %s\nwant %s", gotRows[0].Row, row.Row)
	}
	if string(gotRows[0].PK) != string(row.PK) {
		t.Fatalf("pk bytes changed:\n got %s\nwant %s", gotRows[0].PK, row.PK)
	}
	if !bytes.Contains(body, []byte(`125000.00`)) {
		t.Fatalf("encoded body lost numeric bytes: %s", body)
	}
	if !bytes.Contains(body, []byte(`9007199254740993`)) {
		t.Fatalf("encoded body lost big integer bytes: %s", body)
	}
}

func TestWire_NoFloat64(t *testing.T) {
	// A decimal with more digits than float64 can hold must survive a
	// decode/encode cycle byte for byte.
	line := []byte(`{"c":1,"seq":1,"origin":"n","t":"public.t","op":"I","pk":{"id":1},"row":{"n":12345678901234567890.123456789,"i":9007199254740993}}`)
	dec := NewDecoder(strings.NewReader(
		`{"batch_id":"` + testBatchID + `","node":"n","channel":"c","schema_version":1,"from_no":0,"to_no":1,"txn_count":1,"row_count":1}` + "\n" +
			string(line) + "\n"))
	if _, err := dec.Header(); err != nil {
		t.Fatalf("Header: %v", err)
	}
	row, err := dec.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	var out bytes.Buffer
	enc := NewEncoder(&out)
	if err := enc.WriteHeader(testHeaderFor(1)); err != nil {
		t.Fatalf("WriteHeader: %v", err)
	}
	if err := enc.WriteRow(row); err != nil {
		t.Fatalf("WriteRow: %v", err)
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if !bytes.Contains(out.Bytes(), []byte(`12345678901234567890.123456789`)) {
		t.Fatalf("number did not survive: %s", out.Bytes())
	}
	if !bytes.Contains(out.Bytes(), []byte(`9007199254740993`)) {
		t.Fatalf("big integer did not survive: %s", out.Bytes())
	}

	// Nothing in the package may unmarshal into generic values or float64.
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	forbidden := []string{
		"float" + "64",
		"interface" + "{}",
		"map[string]" + "any",
		"json." + "Unmarshal(",
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("ReadFile %s: %v", name, err)
		}
		for _, bad := range forbidden {
			if bytes.Contains(src, []byte(bad)) {
				t.Errorf("%s contains forbidden %q", name, bad)
			}
		}
	}
}

func testHeaderFor(rowCount int) *Header {
	h := testHeader(rowCount)
	return h
}

func TestWire_MissingFinalNewline(t *testing.T) {
	body := encodeBatch(t, testHeader(1), []*Row{testRow()})
	body = bytes.TrimSuffix(body, []byte("\n"))
	h, rows, err := decodeAll(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("decodeAll without final newline: %v", err)
	}
	if h.RowCount != 1 || len(rows) != 1 {
		t.Fatalf("unexpected result: rows=%d", len(rows))
	}
}

func TestWire_HeaderIdempotent(t *testing.T) {
	body := encodeBatch(t, testHeader(0), nil)
	dec := NewDecoder(bytes.NewReader(body))
	h1, err := dec.Header()
	if err != nil {
		t.Fatalf("Header: %v", err)
	}
	h2, err := dec.Header()
	if err != nil {
		t.Fatalf("Header second call: %v", err)
	}
	if h1 != h2 && *h1 != *h2 {
		t.Fatalf("header changed between calls")
	}
	if _, err := dec.Next(); err != io.EOF {
		t.Fatalf("Next = %v, want io.EOF", err)
	}
	if _, err := dec.Next(); err != io.EOF {
		t.Fatalf("Next repeated = %v, want io.EOF", err)
	}
}

func TestWire_EncoderErrors(t *testing.T) {
	t.Run("WriteRow before WriteHeader", func(t *testing.T) {
		var buf bytes.Buffer
		enc := NewEncoder(&buf)
		if err := enc.WriteRow(testRow()); err == nil {
			t.Fatal("expected error writing row before header")
		}
	})
	t.Run("WriteHeader twice", func(t *testing.T) {
		var buf bytes.Buffer
		enc := NewEncoder(&buf)
		if err := enc.WriteHeader(testHeader(0)); err != nil {
			t.Fatalf("first WriteHeader: %v", err)
		}
		if err := enc.WriteHeader(testHeader(0)); err == nil {
			t.Fatal("expected error on second WriteHeader")
		}
	})
	tests := []struct {
		name string
		pk   json.RawMessage
		row  json.RawMessage
	}{
		{name: "empty pk", pk: nil, row: json.RawMessage(`{}`)},
		{name: "invalid pk", pk: json.RawMessage(`{`), row: json.RawMessage(`{}`)},
		{name: "empty row", pk: json.RawMessage(`{}`), row: nil},
		{name: "invalid row", pk: json.RawMessage(`{}`), row: json.RawMessage(`not json`)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			enc := NewEncoder(&buf)
			if err := enc.WriteHeader(testHeader(1)); err != nil {
				t.Fatalf("WriteHeader: %v", err)
			}
			r := testRow()
			r.PK = tc.pk
			r.Row = tc.row
			if err := enc.WriteRow(r); err == nil {
				t.Fatal("expected error for invalid row payload")
			}
		})
	}
}

func TestWire_FlushDoesNotClose(t *testing.T) {
	w := &closeTrackingWriter{}
	enc := NewEncoder(w)
	if err := enc.WriteHeader(testHeader(0)); err != nil {
		t.Fatalf("WriteHeader: %v", err)
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if w.closed {
		t.Fatal("Flush closed the underlying writer")
	}
	if w.buf.Len() == 0 {
		t.Fatal("Flush wrote nothing")
	}
}

type closeTrackingWriter struct {
	buf    bytes.Buffer
	closed bool
}

func (w *closeTrackingWriter) Write(p []byte) (int, error) { return w.buf.Write(p) }
func (w *closeTrackingWriter) Close() error {
	w.closed = true
	return nil
}

func TestWire_BadBatch(t *testing.T) {
	validHeader := `{"batch_id":"` + testBatchID + `","node":"store-017","channel":"trading","schema_version":12,"from_no":0,"to_no":10,"txn_count":1,"row_count":1}`
	validRow := `{"c":5,"seq":1,"origin":"store-017","t":"public.sale","op":"I","pk":{"id":1},"row":{"id":1}}`
	tests := []struct {
		name string
		body string
	}{
		{name: "empty body", body: ""},
		{name: "blank header", body: "\n"},
		{name: "header malformed json", body: "{\n"},
		{name: "header not object", body: "[1,2,3]\n"},
		{name: "header null", body: "null\n"},
		{name: "header unknown field", body: strings.Replace(validHeader, "{", `{"extra":1,`, 1) + "\n"},
		{name: "header trailing tokens", body: validHeader + " {}\n"},
		{name: "zero batch id", body: strings.Replace(validHeader, testBatchID, "00000000-0000-0000-0000-000000000000", 1) + "\n"},
		{name: "bad batch id", body: strings.Replace(validHeader, testBatchID, "not-a-uuid", 1) + "\n"},
		{name: "empty node", body: strings.Replace(validHeader, `"store-017"`, `""`, 1) + "\n"},
		{name: "empty channel", body: strings.Replace(validHeader, `"trading"`, `""`, 1) + "\n"},
		{name: "negative from_no", body: strings.Replace(validHeader, `"from_no":0`, `"from_no":-1`, 1) + "\n"},
		{name: "to_no equals from_no", body: strings.Replace(validHeader, `"to_no":10`, `"to_no":0`, 1) + "\n"},
		{name: "to_no below from_no", body: strings.Replace(validHeader, `"to_no":10`, `"to_no":-1`, 1) + "\n"},
		{name: "txn_count zero", body: strings.Replace(validHeader, `"txn_count":1`, `"txn_count":0`, 1) + "\n"},
		{name: "txn_count negative", body: strings.Replace(validHeader, `"txn_count":1`, `"txn_count":-1`, 1) + "\n"},
		{name: "row_count negative", body: strings.Replace(validHeader, `"row_count":1`, `"row_count":-1`, 1) + "\n"},
		{name: "row malformed json", body: validHeader + "\n{\n"},
		{name: "row not object", body: strings.Replace(validHeader, `"row_count":1`, `"row_count":1`, 1) + "\n[1]\n"},
		{name: "row blank line", body: validHeader + "\n\n" + validRow + "\n"},
		{name: "row unknown field", body: validHeader + "\n" + strings.Replace(validRow, "{", `{"x":1,`, 1) + "\n"},
		{name: "row c equals from_no", body: strings.Replace(validHeader, `"from_no":0`, `"from_no":5`, 1) + "\n" + validRow + "\n"},
		{name: "row c below from_no", body: validHeader + "\n" + strings.Replace(validRow, `"c":5`, `"c":-1`, 1) + "\n"},
		{name: "row c above to_no", body: validHeader + "\n" + strings.Replace(validRow, `"c":5`, `"c":11`, 1) + "\n"},
		{name: "row op invalid", body: validHeader + "\n" + strings.Replace(validRow, `"op":"I"`, `"op":"X"`, 1) + "\n"},
		{name: "row op empty", body: validHeader + "\n" + strings.Replace(validRow, `"op":"I"`, `"op":""`, 1) + "\n"},
		{name: "row t empty", body: validHeader + "\n" + strings.Replace(validRow, `"t":"public.sale"`, `"t":""`, 1) + "\n"},
		{name: "row origin empty", body: validHeader + "\n" + strings.Replace(validRow, `"origin":"store-017"`, `"origin":""`, 1) + "\n"},
		{name: "row pk array", body: validHeader + "\n" + strings.Replace(validRow, `"pk":{"id":1}`, `"pk":[1]`, 1) + "\n"},
		{name: "row pk null", body: validHeader + "\n" + strings.Replace(validRow, `"pk":{"id":1}`, `"pk":null`, 1) + "\n"},
		{name: "row payload array", body: validHeader + "\n" + strings.Replace(validRow, `"row":{"id":1}`, `"row":[1]`, 1) + "\n"},
		{name: "row payload number", body: validHeader + "\n" + strings.Replace(validRow, `"row":{"id":1}`, `"row":1`, 1) + "\n"},
		{
			name: "rows decreasing c",
			body: strings.Replace(validHeader, `"row_count":1`, `"row_count":2`, 1) + "\n" +
				`{"c":6,"seq":1,"origin":"store-017","t":"public.sale","op":"I","pk":{"id":1},"row":{"id":1}}` + "\n" +
				validRow + "\n",
		},
		{
			name: "same c equal seq",
			body: strings.Replace(validHeader, `"row_count":1`, `"row_count":2`, 1) + "\n" +
				validRow + "\n" + validRow + "\n",
		},
		{
			name: "same c decreasing seq",
			body: strings.Replace(validHeader, `"row_count":1`, `"row_count":2`, 1) + "\n" +
				`{"c":5,"seq":2,"origin":"store-017","t":"public.sale","op":"I","pk":{"id":1},"row":{"id":1}}` + "\n" +
				validRow + "\n",
		},
		{
			name: "fewer rows than row_count",
			body: strings.Replace(validHeader, `"row_count":1`, `"row_count":2`, 1) + "\n" + validRow + "\n",
		},
		{
			name: "blank after last row",
			body: validHeader + "\n" + validRow + "\n\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := decodeAll(strings.NewReader(tc.body))
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if !errors.Is(err, ErrBadBatch) {
				t.Fatalf("error %v does not wrap ErrBadBatch", err)
			}
			status, code := Status(err)
			if status != 400 || code != "bad_batch" {
				t.Fatalf("Status = (%d, %q), want (400, bad_batch)", status, code)
			}
		})
	}
}

func TestWire_BadBatch_RowCount(t *testing.T) {
	header := func(n int) string {
		return fmt.Sprintf(`{"batch_id":"%s","node":"n","channel":"c","schema_version":1,"from_no":0,"to_no":10,"txn_count":1,"row_count":%d}`, testBatchID, n)
	}
	row := func(c, seq int) string {
		return fmt.Sprintf(`{"c":%d,"seq":%d,"origin":"n","t":"public.t","op":"I","pk":{"id":1},"row":{"id":1}}`, c, seq)
	}

	t.Run("extra rows", func(t *testing.T) {
		body := header(1) + "\n" + row(5, 1) + "\n" + row(6, 1) + "\n"
		dec := NewDecoder(strings.NewReader(body))
		if _, err := dec.Header(); err != nil {
			t.Fatalf("Header: %v", err)
		}
		if _, err := dec.Next(); err != nil {
			t.Fatalf("first Next: %v", err)
		}
		_, err := dec.Next()
		if !errors.Is(err, ErrBadBatch) {
			t.Fatalf("extra row error = %v, want ErrBadBatch", err)
		}
		if status, code := Status(err); status != 400 || code != "bad_batch" {
			t.Fatalf("Status = (%d, %q), want (400, bad_batch)", status, code)
		}
	})

	t.Run("missing rows", func(t *testing.T) {
		body := header(2) + "\n" + row(5, 1) + "\n"
		dec := NewDecoder(strings.NewReader(body))
		if _, err := dec.Header(); err != nil {
			t.Fatalf("Header: %v", err)
		}
		if _, err := dec.Next(); err != nil {
			t.Fatalf("first Next: %v", err)
		}
		_, err := dec.Next()
		if !errors.Is(err, ErrBadBatch) {
			t.Fatalf("missing row error = %v, want ErrBadBatch", err)
		}
		if status, code := Status(err); status != 400 || code != "bad_batch" {
			t.Fatalf("Status = (%d, %q), want (400, bad_batch)", status, code)
		}
	})

	t.Run("zero rows with trailing line", func(t *testing.T) {
		body := header(0) + "\n" + row(5, 1) + "\n"
		dec := NewDecoder(strings.NewReader(body))
		if _, err := dec.Header(); err != nil {
			t.Fatalf("Header: %v", err)
		}
		_, err := dec.Next()
		if !errors.Is(err, ErrBadBatch) {
			t.Fatalf("error = %v, want ErrBadBatch", err)
		}
	})
}

func TestWire_TooLarge(t *testing.T) {
	t.Run("line over MaxLineBytes", func(t *testing.T) {
		body := strings.Repeat("x", MaxLineBytes+1)
		dec := NewDecoder(strings.NewReader(body))
		_, err := dec.Header()
		if !errors.Is(err, ErrTooLarge) {
			t.Fatalf("error = %v, want ErrTooLarge", err)
		}
		if status, _ := Status(err); status != 413 {
			t.Fatalf("Status = %d, want 413", status)
		}
	})

	t.Run("body over MaxUncompressedBody", func(t *testing.T) {
		// Shrink the decoder's limit instead of allocating 1 GiB.
		dec := NewDecoder(strings.NewReader(strings.Repeat("a", 100)))
		dec.lim.N = 10
		_, err := dec.Header()
		if !errors.Is(err, ErrTooLarge) {
			t.Fatalf("error = %v, want ErrTooLarge", err)
		}
	})
}
