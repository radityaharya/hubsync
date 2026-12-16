package wire

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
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

func TestWire_BadBatch_CorruptCompression(t *testing.T) {
	valid := encodeBatch(t, testHeader(1), []*Row{testRow()})
	compress := func(enc Encoding) []byte {
		t.Helper()
		var buf bytes.Buffer
		w, err := NewCompressWriter(&buf, enc)
		if err != nil {
			t.Fatalf("NewCompressWriter(%s): %v", enc, err)
		}
		if _, err := w.Write(valid); err != nil {
			t.Fatalf("write %s: %v", enc, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close %s: %v", enc, err)
		}
		return buf.Bytes()
	}
	gz := compress(EncGzip)
	if len(gz) < 20 {
		t.Fatalf("gzip body unexpectedly short: %d", len(gz))
	}
	tests := []struct {
		name string
		enc  Encoding
		body []byte
	}{
		{name: "gzip garbage", enc: EncGzip, body: []byte("this is definitely not a gzip stream")},
		{name: "gzip truncated", enc: EncGzip, body: gz[:len(gz)/2]},
		{name: "zstd bad magic", enc: EncZstd, body: []byte("this is definitely not a zstd frame")},
		{name: "zstd truncated", enc: EncZstd, body: compress(EncZstd)[:12]},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r, err := NewDecompressReader(bytes.NewReader(tc.body), tc.enc)
			if err == nil {
				dec := NewDecoder(r)
				_, err = dec.Header()
				_ = r.Close()
			}
			if err == nil {
				t.Fatal("expected error decoding corrupt compressed body")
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

func TestWire_BadBatch_OversizeWindow(t *testing.T) {
	// Build a zstd frame whose window descriptor advertises 128 MiB, above the
	// 64 MiB decoder window limit.
	var buf bytes.Buffer
	zw, err := zstd.NewWriter(&buf, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(128<<20))
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	if _, err := zw.Write([]byte("hello world, this is a frame with a large window")); err != nil {
		t.Fatalf("write: %v", err)
	}
	// Flush forces a streaming frame header that carries the 128 MiB window
	// descriptor (a one-shot EncodeAll would use a single-segment header).
	if err := zw.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	r, err := NewDecompressReader(bytes.NewReader(buf.Bytes()), EncZstd)
	if err == nil {
		dec := NewDecoder(r)
		_, err = dec.Header()
		_ = r.Close()
	}
	if err == nil {
		t.Fatal("expected oversize window frame to be rejected")
	}
	if !errors.Is(err, ErrTooLarge) {
		t.Fatalf("error %v does not wrap ErrTooLarge", err)
	}
	if status, code := Status(err); status != 413 || code != "too_large" {
		t.Fatalf("Status = (%d, %q), want (413, too_large)", status, code)
	}
}

func TestWire_CompressionErrorMapping(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantKind   error
		wantStatus int
		wantCode   string
	}{
		{name: "decoder size exceeded", err: zstd.ErrDecoderSizeExceeded, wantKind: ErrTooLarge, wantStatus: 413, wantCode: "too_large"},
		{name: "window exceeded", err: zstd.ErrWindowSizeExceeded, wantKind: ErrTooLarge, wantStatus: 413, wantCode: "too_large"},
		{name: "magic mismatch", err: zstd.ErrMagicMismatch, wantKind: ErrBadBatch, wantStatus: 400, wantCode: "bad_batch"},
		{name: "unexpected eof", err: io.ErrUnexpectedEOF, wantKind: ErrBadBatch, wantStatus: 400, wantCode: "bad_batch"},
		{name: "wrapped size exceeded", err: fmt.Errorf("frame: %w", zstd.ErrDecoderSizeExceeded), wantKind: ErrTooLarge, wantStatus: 413, wantCode: "too_large"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := compressionError(tc.err)
			if !errors.Is(err, tc.wantKind) {
				t.Fatalf("error %v does not wrap %v", err, tc.wantKind)
			}
			if status, code := Status(err); status != tc.wantStatus || code != tc.wantCode {
				t.Fatalf("Status = (%d, %q), want (%d, %q)", status, code, tc.wantStatus, tc.wantCode)
			}
		})
	}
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
