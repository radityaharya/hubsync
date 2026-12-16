package wire

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestWire_Compression_Zstd(t *testing.T)     { testCompressionRoundTrip(t, EncZstd) }
func TestWire_Compression_Gzip(t *testing.T)     { testCompressionRoundTrip(t, EncGzip) }
func TestWire_Compression_Identity(t *testing.T) { testCompressionRoundTrip(t, EncIdentity) }

func testCompressionRoundTrip(t *testing.T, enc Encoding) {
	t.Helper()
	rows := []*Row{
		testRow(),
		{
			C: 88122, Seq: 1, Origin: "store-017", T: "public.product", Op: "U",
			PK:  []byte(`{"sku":"A-1"}`),
			Row: []byte(`{"sku":"A-1","name":"café","n":125000.00}`),
		},
	}
	body := encodeBatch(t, testHeader(len(rows)), rows)

	var compressed bytes.Buffer
	w, err := NewCompressWriter(&compressed, enc)
	if err != nil {
		t.Fatalf("NewCompressWriter: %v", err)
	}
	if _, err := w.Write(body); err != nil {
		t.Fatalf("write compressed: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close compressed: %v", err)
	}

	r, err := NewDecompressReader(bytes.NewReader(compressed.Bytes()), enc)
	if err != nil {
		t.Fatalf("NewDecompressReader: %v", err)
	}
	defer r.Close()
	gotH, gotRows, err := decodeAll(r)
	if err != nil {
		t.Fatalf("decodeAll: %v", err)
	}
	if *gotH != *testHeader(len(rows)) {
		t.Fatalf("header mismatch: %+v", gotH)
	}
	if len(gotRows) != len(rows) {
		t.Fatalf("rows = %d, want %d", len(gotRows), len(rows))
	}
	for i := range rows {
		if string(gotRows[i].Row) != string(rows[i].Row) {
			t.Fatalf("row %d = %s, want %s", i, gotRows[i].Row, rows[i].Row)
		}
	}
}

func TestWire_Compression_CloseDoesNotCloseUnderlying(t *testing.T) {
	for _, enc := range []Encoding{EncZstd, EncGzip, EncIdentity} {
		t.Run(string(enc), func(t *testing.T) {
			underlying := &closeTrackingWriter{}
			w, err := NewCompressWriter(underlying, enc)
			if err != nil {
				t.Fatalf("NewCompressWriter: %v", err)
			}
			if _, err := w.Write([]byte("hello\n")); err != nil {
				t.Fatalf("write: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			if underlying.closed {
				t.Fatal("compressing Close closed the underlying writer")
			}
			if underlying.buf.Len() == 0 {
				t.Fatal("compressing Close wrote nothing")
			}
		})
	}
}

func TestWire_EncodingErrors(t *testing.T) {
	for _, enc := range []Encoding{Encoding("br"), Encoding("ZSTD!"), Encoding("x")} {
		if _, err := NewCompressWriter(io.Discard, enc); !errors.Is(err, ErrUnsupportedEncoding) {
			t.Errorf("NewCompressWriter(%q) error = %v, want ErrUnsupportedEncoding", enc, err)
		}
		if _, err := NewDecompressReader(strings.NewReader(""), enc); !errors.Is(err, ErrUnsupportedEncoding) {
			t.Errorf("NewDecompressReader(%q) error = %v, want ErrUnsupportedEncoding", enc, err)
		}
		if status, code := Status(newCompressErrorForTest(enc)); status != 415 || code != "bad_batch" {
			t.Errorf("Status(%q) = (%d, %q), want (415, bad_batch)", enc, status, code)
		}
	}
}

func newCompressErrorForTest(enc Encoding) error {
	_, err := NewCompressWriter(io.Discard, enc)
	return err
}

func TestWire_ParseEncoding(t *testing.T) {
	tests := []struct {
		in      string
		want    Encoding
		wantErr bool
	}{
		{in: "", want: EncIdentity},
		{in: "identity", want: EncIdentity},
		{in: "zstd", want: EncZstd},
		{in: "gzip", want: EncGzip},
		{in: " GZIP ", want: EncGzip},
		{in: "zstd, gzip", wantErr: true},
		{in: "br", wantErr: true},
		{in: "deflate", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.in, func(t *testing.T) {
			got, err := ParseEncoding(tc.in)
			if tc.wantErr {
				if !errors.Is(err, ErrUnsupportedEncoding) {
					t.Fatalf("err = %v, want ErrUnsupportedEncoding", err)
				}
				if _, code := Status(err); code != "bad_batch" {
					t.Fatalf("code = %q, want bad_batch", code)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("ParseEncoding(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestWire_Negotiate(t *testing.T) {
	tests := []struct {
		name      string
		accept    string
		preferred Encoding
		want      Encoding
	}{
		{name: "empty header", accept: "", preferred: EncZstd, want: EncIdentity},
		{name: "zstd only", accept: "zstd", preferred: EncZstd, want: EncZstd},
		{name: "gzip only", accept: "gzip", preferred: EncZstd, want: EncGzip},
		{name: "identity only", accept: "identity", preferred: EncZstd, want: EncIdentity},
		{name: "zstd and gzip", accept: "zstd, gzip", preferred: EncZstd, want: EncZstd},
		{name: "gzip then zstd", accept: "gzip, zstd", preferred: EncZstd, want: EncZstd},
		{name: "preferred gzip accepted", accept: "zstd, gzip", preferred: EncGzip, want: EncGzip},
		{name: "preferred identity", accept: "zstd, gzip", preferred: EncIdentity, want: EncIdentity},
		{name: "q zero on preferred falls back", accept: "zstd;q=0, gzip", preferred: EncZstd, want: EncGzip},
		{name: "wildcard", accept: "*", preferred: EncGzip, want: EncGzip},
		{name: "wildcard with q zero", accept: "*;q=0", preferred: EncZstd, want: EncIdentity},
		{name: "unsupported only", accept: "br", preferred: EncZstd, want: EncIdentity},
		{name: "unsupported plus gzip", accept: "br, gzip", preferred: EncZstd, want: EncGzip},
		{name: "case insensitive", accept: "ZSTD, GZIP", preferred: EncZstd, want: EncZstd},
		{name: "quality values", accept: "gzip;q=0.5, zstd;q=0.1", preferred: EncZstd, want: EncZstd},
		{name: "invalid preferred", accept: "zstd, gzip", preferred: Encoding("br"), want: EncZstd},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := Negotiate(tc.accept, tc.preferred)
			if got != tc.want {
				t.Fatalf("Negotiate(%q, %q) = %q, want %q", tc.accept, tc.preferred, got, tc.want)
			}
		})
	}
}
