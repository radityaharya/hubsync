package outbox

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"hubsync/internal/wire"
)

// Fuzz targets for the database independent parts of the outbox: the row to
// wire mapping that Stream performs on jsonb text (values stay JSON text,
// round trip byte exact), the predicate splice and the last_error text.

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

// pgJSONB mimics how PostgreSQL prints jsonb: ", " and ": " separators, keys
// kept in the order given. It re-spaces valid compact JSON and keeps every
// scalar token byte for byte (jsonb keeps numerics as written).
func pgJSONB(b []byte) []byte {
	var out bytes.Buffer
	inStr := false
	for i := 0; i < len(b); i++ {
		c := b[i]
		if inStr {
			out.WriteByte(c)
			if c == '\\' && i+1 < len(b) {
				i++
				out.WriteByte(b[i])
			} else if c == '"' {
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
			out.WriteByte(c)
		case ',':
			out.WriteString(", ")
		case ':':
			out.WriteString(": ")
		default:
			out.WriteByte(c)
		}
	}
	return out.Bytes()
}

type fuzzWriter struct{ rows []wire.Row }

func (w *fuzzWriter) WriteRow(r *wire.Row) error { w.rows = append(w.rows, *r); return nil }

// numberTokens lists every JSON number in b as text, in order. It reads with
// UseNumber, so nothing passes through float64.
func numberTokens(t *testing.T, b []byte) []string {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var nums []string
	for {
		tok, err := dec.Token()
		if err == io.EOF { //nolint:errorlint // io.EOF is the clean end of the token stream
			return nums
		}
		if err != nil {
			t.Fatalf("token stream of valid JSON failed: %v", err)
		}
		if n, ok := tok.(json.Number); ok {
			nums = append(nums, n.String())
		}
	}
}

func FuzzStreamRowEncoding(f *testing.F) {
	f.Add([]byte(`{"site_id":17,"sale_id":9001}`), []byte(`{"site_id":17,"sale_id":9001,"total":"125000.00","paid_at":"2026-12-16T02:11:09Z"}`), int64(88121), int64(4802), "I")
	f.Add([]byte(`{"id":1}`), []byte(`{"id":1,"price":1234567890123456789012.5000,"tiny":1E-7,"neg":-0,"f":0.1000000000000000055511151231257827}`), int64(1), int64(1), "U")
	f.Add([]byte(`{"id":"é"}`), []byte(`{"id":"é","j":{"a":[1,2,{"b":null}],"s":"\u00e9\n\"\\\ud83d\ude00"}}`), int64(9), int64(2), "D")
	f.Add([]byte(`{}`), []byte(`{}`), int64(0), int64(0), "I")

	f.Fuzz(func(t *testing.T, pk, row []byte, c, seq int64, op string) {
		fuzzDeadline(t, func() {
			if !json.Valid(pk) || !json.Valid(row) || !utf8.Valid(pk) || !utf8.Valid(row) {
				return
			}
			if bytes.Contains(bytes.ToLower(pk), []byte(`\u0000`)) || bytes.Contains(bytes.ToLower(row), []byte(`\u0000`)) {
				return // jsonb cannot hold U+0000
			}
			var cpk, crow bytes.Buffer
			if json.Compact(&cpk, pk) != nil || json.Compact(&crow, row) != nil {
				return
			}
			if cpk.Bytes()[0] != '{' || crow.Bytes()[0] != '{' {
				return
			}
			if c <= 0 || seq <= 0 {
				c, seq = 1, 1
			}
			if op != "I" && op != "U" && op != "D" {
				op = "I"
			}
			// What Postgres hands to Stream: jsonb text with its own spacing.
			pgPK, pgRow := pgJSONB(cpk.Bytes()), pgJSONB(crow.Bytes())

			var buf bytes.Buffer
			enc := wire.NewEncoder(&buf)
			h := &wire.Header{BatchID: uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f"), Node: "n", Channel: "c", FromNo: c - 1, ToNo: c, TxnCount: 1, RowCount: 1}
			if err := enc.WriteHeader(h); err != nil {
				t.Fatal(err)
			}
			// Exactly the mapping in cutter.Stream.
			w := wire.RowWriter(enc)
			if err := w.WriteRow(&wire.Row{C: c, Seq: seq, Origin: "o", T: "public.t", Op: op,
				PK: json.RawMessage(pgPK), Row: json.RawMessage(pgRow)}); err != nil {
				t.Fatalf("WriteRow rejected jsonb text: %v\n pk=%s\n row=%s", err, pgPK, pgRow)
			}
			if err := enc.Flush(); err != nil {
				t.Fatal(err)
			}
			line := buf.Bytes()
			if bytes.Count(line, []byte("\n")) != 2 {
				t.Fatalf("row line contains a raw newline, NDJSON framing broken: %q", line)
			}

			dec := wire.NewDecoder(bytes.NewReader(line))
			if _, err := dec.Header(); err != nil {
				t.Fatalf("header: %v", err)
			}
			got, err := dec.Next()
			if err != nil {
				t.Fatalf("decode own row: %v\n%s", err, line)
			}
			if !bytes.Equal(got.PK, cpk.Bytes()) || !bytes.Equal(got.Row, crow.Bytes()) {
				t.Fatalf("value text changed (round trip is not byte exact):\n pk  %s -> %s\n row %s -> %s", cpk.Bytes(), got.PK, crow.Bytes(), got.Row)
			}
			if got.C != c || got.Seq != seq || got.Op != op || got.T != "public.t" || got.Origin != "o" {
				t.Fatalf("scalars changed: %+v", got)
			}
			// No float64 anywhere: the exact number text survives.
			if a, b := numberTokens(t, pgRow), numberTokens(t, got.Row); strings.Join(a, " ") != strings.Join(b, " ") {
				t.Fatalf("number text changed: %v -> %v", a, b)
			}
			if _, err := dec.Next(); err != io.EOF { //nolint:errorlint // io.EOF is returned unwrapped by contract
				t.Fatalf("after last row: %v, want io.EOF", err)
			}
		})
	})
}

func FuzzWithPredicate(f *testing.F) {
	f.Add("AND false")
	f.Add("AND o.origin <> $4 AND ((o.table_name = 'public.we''ird' AND og.node_group = 'hub'))")
	f.Add("")
	f.Add(predicateMarker)
	f.Add("$1 $2 $3 \\1 %s")

	f.Fuzz(func(t *testing.T, pred string) {
		fuzzDeadline(t, func() {
			q := withPredicate(sqlBatchContent, pred)
			if strings.Count(sqlBatchContent, predicateMarker) != 1 {
				t.Fatalf("content query must contain the marker exactly once")
			}
			i := strings.Index(sqlBatchContent, predicateMarker)
			want := sqlBatchContent[:i] + pred + sqlBatchContent[i+len(predicateMarker):]
			if q != want {
				t.Fatalf("predicate not spliced verbatim in place of the marker")
			}
			// ORDER BY must stay last: the predicate never moves it.
			if !strings.HasSuffix(strings.TrimSpace(q), "ORDER BY t.commit_no, o.seq") {
				t.Fatalf("ORDER BY no longer ends the query")
			}
		})
	})
}

func FuzzLastErrorText(f *testing.F) {
	f.Add("short")
	f.Add(strings.Repeat("é", 1200))
	f.Add("a\xffb")
	f.Add("a\x00b")
	f.Add(strings.Repeat("😀", 1001))
	f.Add("")

	f.Fuzz(func(t *testing.T, s string) {
		fuzzDeadline(t, func() {
			got := lastErrorText(errors.New(s))
			// last_error is a PostgreSQL text parameter: valid UTF-8, no NUL.
			if !utf8.ValidString(got) || strings.IndexByte(got, 0) >= 0 {
				t.Fatalf("lastErrorText(%q) = %q is not storable as PostgreSQL text", s, got)
			}
			if utf8.RuneCountInString(got) > maxLastErrorRunes {
				t.Fatalf("lastErrorText(%q) has %d runes", s, utf8.RuneCountInString(got))
			}
			if utf8.ValidString(s) && strings.IndexByte(s, 0) < 0 && !strings.HasPrefix(s, got) {
				t.Fatalf("lastErrorText(%q) = %q is not a prefix", s, got)
			}
		})
	})
}
