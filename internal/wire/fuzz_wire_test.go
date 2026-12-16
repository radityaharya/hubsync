package wire

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"
	"unicode/utf8"
)

// Fuzz targets for every wire decoder that sees untrusted bytes: batch body,
// config, load begin/finish, hello, error envelope and the compression
// framing. Shared oracles: no panic, no hang (fuzzDeadline), errors are wire
// protocol errors, io.ErrUnexpectedEOF never turns into io.EOF (D-018), and
// whatever a decoder accepts survives encode -> decode byte for byte.

const fuzzInputDeadline = 10 * time.Second

// fuzzDeadline fails the input when fn does not return in time (hang oracle).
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

// errReader returns err on every read: the transport failing mid body.
type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

func fuzzProtocolKind(err error) bool {
	return errors.Is(err, ErrBadBatch) || errors.Is(err, ErrTooLarge) || errors.Is(err, ErrUnavailable)
}

// mustNotBeEOF is the D-018 oracle: a failed decode must never look like a
// clean end of stream.
func mustNotBeEOF(t *testing.T, what string, err error) {
	t.Helper()
	if err != nil && errors.Is(err, io.EOF) {
		t.Fatalf("%s: error wraps io.EOF (D-018): %v", what, err)
	}
}

func fuzzBatchBytes(rows int) []byte {
	h := testHeader(rows)
	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	_ = enc.WriteHeader(h)
	for i := 0; i < rows; i++ {
		r := testRow()
		r.C += int64(i)
		r.Seq += int64(i)
		_ = enc.WriteRow(r)
	}
	_ = enc.Flush()
	return buf.Bytes()
}

func FuzzDecoder(f *testing.F) {
	f.Add([]byte{})
	f.Add(fuzzBatchBytes(0))
	f.Add(fuzzBatchBytes(1))
	f.Add(fuzzBatchBytes(3))
	f.Add([]byte(`{"batch_id":"0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f","node":"store-017","channel":"trading","schema_version":12,"from_no":88120,"to_no":88121,"txn_count":1,"row_count":2}
{"c":88121,"seq":4802,"origin":"store-017","t":"public.sale","op":"I","pk":{"site_id":17,"sale_id":9001},"row":{"site_id":17,"sale_id":9001,"total":"125000.00","paid_at":"2026-12-16T02:11:09Z"}}
{"c":88121,"seq":4803,"origin":"store-017","t":"public.sale_line","op":"I","pk":{"site_id":17,"sale_id":9001,"line_no":1},"row":{"site_id":17,"sale_id":9001,"line_no":1,"item_id":5521,"qty":"2"}}
`))
	f.Add([]byte(`{"batch_id":"0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f","node":"n","channel":"c","schema_version":1,"from_no":0,"to_no":9,"txn_count":1,"row_count":1}
{"c":1,"seq":1,"origin":"o","t":"public.t","op":"U","pk":{"id":1.50e+3},"row":{"id":1.50e+3,"big":12345678901234567890123,"s":"\u00e9\ud83d\ude00\n"}}`))
	f.Add([]byte("\n\n"))
	f.Add([]byte(`{"batch_id":"x"}`))

	f.Fuzz(func(t *testing.T, data []byte) {
		fuzzDeadline(t, func() { fuzzDecodeBatch(t, data) })
	})
}

func fuzzDecodeBatch(t *testing.T, data []byte) {
	dec := NewDecoder(bytes.NewReader(data))
	h, err := dec.Header()
	if err != nil {
		if !fuzzProtocolKind(err) {
			t.Fatalf("header error is not a protocol error: %v", err)
		}
		mustNotBeEOF(t, "header", err)
		if _, err2 := dec.Header(); err2 != err { //nolint:errorlint // stickiness means the identical error value
			t.Fatalf("header error not sticky: %v then %v", err, err2)
		}
		return
	}
	if err := validateHeader(h); err != nil {
		t.Fatalf("decoder accepted an invalid header: %v", err)
	}

	var rows []*Row
	for {
		row, err := dec.Next()
		if err == io.EOF { //nolint:errorlint // io.EOF is returned unwrapped by contract
			break
		}
		if err != nil {
			if !fuzzProtocolKind(err) {
				t.Fatalf("row error is not a protocol error: %v", err)
			}
			mustNotBeEOF(t, "row", err)
			if _, err2 := dec.Next(); err2 != err { //nolint:errorlint // stickiness means the identical error value
				t.Fatalf("row error not sticky: %v then %v", err, err2)
			}
			return
		}
		if err := validateRow(row, h); err != nil {
			t.Fatalf("decoder accepted an invalid row: %v", err)
		}
		rows = append(rows, row)
	}
	if len(rows) != h.RowCount {
		t.Fatalf("decoder reported clean EOF after %d rows, header row_count %d", len(rows), h.RowCount)
	}

	// Round trip: whatever decoded must re-encode and decode to the same rows,
	// and the second encoding must equal the first byte for byte.
	enc1 := fuzzEncodeBatch(t, h, rows)
	dec2 := NewDecoder(bytes.NewReader(enc1))
	h2, err := dec2.Header()
	if err != nil {
		t.Fatalf("re-decode header: %v", err)
	}
	if *h2 != *h {
		t.Fatalf("header round trip: %+v != %+v", *h2, *h)
	}
	var rows2 []*Row
	for {
		row, err := dec2.Next()
		if err == io.EOF { //nolint:errorlint // io.EOF is returned unwrapped by contract
			break
		}
		if err != nil {
			t.Fatalf("re-decode row %d: %v", len(rows2)+1, err)
		}
		rows2 = append(rows2, row)
	}
	if len(rows2) != len(rows) {
		t.Fatalf("round trip row count %d != %d", len(rows2), len(rows))
	}
	for i := range rows {
		a, b := rows[i], rows2[i]
		if a.C != b.C || a.Seq != b.Seq || a.Origin != b.Origin || a.T != b.T || a.Op != b.Op {
			t.Fatalf("row %d scalar round trip: %+v != %+v", i, a, b)
		}
		if !bytes.Equal(fuzzCompact(t, a.PK), b.PK) || !bytes.Equal(fuzzCompact(t, a.Row), b.Row) {
			t.Fatalf("row %d JSON text changed on round trip:\n pk  %s -> %s\n row %s -> %s", i, a.PK, b.PK, a.Row, b.Row)
		}
	}
	if enc2 := fuzzEncodeBatch(t, h2, rows2); !bytes.Equal(enc1, enc2) {
		t.Fatalf("encoding is not a fixed point:\n%s\n%s", enc1, enc2)
	}
}

func fuzzEncodeBatch(t *testing.T, h *Header, rows []*Row) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	if err := enc.WriteHeader(h); err != nil {
		t.Fatalf("encode header: %v", err)
	}
	for i, r := range rows {
		if err := enc.WriteRow(r); err != nil {
			t.Fatalf("encode row %d: %v", i, err)
		}
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	return buf.Bytes()
}

func fuzzCompact(t *testing.T, b []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	if err := json.Compact(&out, b); err != nil {
		t.Fatalf("decoder returned invalid JSON %q: %v", b, err)
	}
	return out.Bytes()
}

// FuzzDecoderTruncated cuts a body at an arbitrary byte and then fails the
// transport with io.ErrUnexpectedEOF. The decoder must never report a clean
// end (D-018): neither io.EOF nor an error wrapping it.
func FuzzDecoderTruncated(f *testing.F) {
	full := fuzzBatchBytes(3)
	f.Add(full, uint16(0))
	f.Add(full, uint16(len(full)))
	f.Add(full, uint16(len(full)/2))
	f.Add(full, uint16(len(full)-1))
	f.Add(fuzzBatchBytes(0), uint16(10))

	f.Fuzz(func(t *testing.T, data []byte, cut uint16) {
		fuzzDeadline(t, func() {
			n := int(cut)
			if n > len(data) {
				n = len(data)
			}
			r := io.MultiReader(bytes.NewReader(data[:n]), errReader{io.ErrUnexpectedEOF})
			dec := NewDecoder(r)
			_, err := dec.Header()
			for err == nil {
				_, err = dec.Next()
			}
			if err == io.EOF { //nolint:errorlint // io.EOF is returned unwrapped by contract
				t.Fatalf("decoder returned io.EOF for a body cut with ErrUnexpectedEOF after %d of %d bytes", n, len(data))
			}
			mustNotBeEOF(t, "truncated body", err)
		})
	})
}

type fuzzJSONDecoder struct {
	name   string
	decode func(io.Reader) (any, error)
	encode func(any) ([]byte, error)
}

func fuzzJSONDecoders() []fuzzJSONDecoder {
	return []fuzzJSONDecoder{
		{
			name: "config",
			decode: func(r io.Reader) (any, error) {
				return DecodeConfig(r)
			},
			encode: func(v any) ([]byte, error) {
				var b bytes.Buffer
				err := EncodeConfig(&b, v.(*ConfigResponse))
				return b.Bytes(), err
			},
		},
		{
			name: "load_begin",
			decode: func(r io.Reader) (any, error) {
				return DecodeLoadBeginResponse(r)
			},
			encode: func(v any) ([]byte, error) { return json.Marshal(v.(*LoadBeginResponse)) },
		},
		{
			name: "load_finish",
			decode: func(r io.Reader) (any, error) {
				return DecodeLoadFinishRequest(r)
			},
			encode: func(v any) ([]byte, error) { return json.Marshal(v.(*LoadFinishRequest)) },
		},
	}
}

var fuzzConfigSeed = []byte(`{"config_version":7,"channels":[{"channel":"catalog","priority":10,"max_rows":20000,"max_bytes":33554432,"reserved_workers":2,"enabled":true},{"channel":"stocktake","priority":90,"max_rows":50000,"max_bytes":33554432,"reserved_workers":0,"enabled":false}],"tables":[{"table":"public.product","channel":"catalog","capture_mode":"row","pk_cols":["id"]},{"table":"public.stocktake_line","channel":"stocktake","capture_mode":"statement","pk_cols":["site_id","line_no"]}],"routes":[{"table":"public.product","from_group":"hub","to_group":"store","filter":"o.row_data->>'store_id' = :target","lww":false,"enabled":true}]}`)

var fuzzLoadBeginSeed = []byte(`{"load_id":"7f3a9c2e5b1d4f60a8c2e9d1b4a7f305","snapshot":"00000003-0000001B-1","channels":{"catalog":88121,"shared":4},"tables":[{"table":"public.product","filter":""},{"table":"public.price","filter":"o.row_data->>'store_id' = :target"}]}`)

var fuzzLoadFinishSeed = []byte(`{"load_id":"7f3a9c2e5b1d4f60a8c2e9d1b4a7f305"}`)

func FuzzDecodeJSONBodies(f *testing.F) {
	f.Add(uint8(0), fuzzConfigSeed)
	f.Add(uint8(1), fuzzLoadBeginSeed)
	f.Add(uint8(2), fuzzLoadFinishSeed)
	f.Add(uint8(0), []byte(`{"config_version":1,"channels":[],"tables":[],"routes":[]}`))
	f.Add(uint8(0), []byte(`{"config_version":1.5,"channels":[],"tables":[],"routes":[]}`))
	f.Add(uint8(0), []byte(`{"config_version":1,"channels":[],"tables":[],"routes":[]`))
	f.Add(uint8(0), []byte(``))
	f.Add(uint8(1), []byte(`{"load_id":"a","snapshot":"b","channels":{"c":9223372036854775808},"tables":[]}`))
	f.Add(uint8(2), []byte(`{"load_id":"a"} {}`))
	f.Add(uint8(2), []byte(`{"load_id":"a","load_id":"b"}`))

	f.Fuzz(func(t *testing.T, which uint8, data []byte) {
		fuzzDeadline(t, func() {
			dd := fuzzJSONDecoders()[int(which)%3]
			v, err := dd.decode(bytes.NewReader(data))
			if err != nil {
				if !errors.Is(err, ErrBadBatch) {
					t.Fatalf("%s: decode error is not bad_batch: %v", dd.name, err)
				}
				mustNotBeEOF(t, dd.name, err)
				return
			}
			// Accepted: encode -> decode -> encode must be a fixed point, and
			// every strict prefix of the encoding must be rejected (a cut body
			// is never a valid one) without io.EOF (D-018).
			e1, err := dd.encode(v)
			if err != nil {
				t.Fatalf("%s: encode accepted value: %v", dd.name, err)
			}
			v2, err := dd.decode(bytes.NewReader(e1))
			if err != nil {
				t.Fatalf("%s: decode own encoding %s: %v", dd.name, e1, err)
			}
			e2, err := dd.encode(v2)
			if err != nil {
				t.Fatalf("%s: re-encode: %v", dd.name, err)
			}
			if !bytes.Equal(e1, e2) {
				t.Fatalf("%s: encoding is not a fixed point:\n%s\n%s", dd.name, e1, e2)
			}
			if len(e1) > 4096 {
				return
			}
			for n := 0; n < len(e1); n++ {
				if _, err := dd.decode(bytes.NewReader(e1[:n])); err == nil {
					t.Fatalf("%s: prefix %d/%d of %s decoded without error", dd.name, n, len(e1), e1)
				} else {
					mustNotBeEOF(t, dd.name+" prefix", err)
				}
				r := io.MultiReader(bytes.NewReader(e1[:n]), errReader{io.ErrUnexpectedEOF})
				if _, err := dd.decode(r); err == nil {
					t.Fatalf("%s: prefix %d/%d + transport error decoded without error", dd.name, n, len(e1))
				} else {
					mustNotBeEOF(t, dd.name+" prefix+transport", err)
				}
			}
			r := io.MultiReader(bytes.NewReader(e1), errReader{io.ErrUnexpectedEOF})
			if _, err := dd.decode(r); err != nil {
				mustNotBeEOF(t, dd.name+" full+transport", err)
			}
		})
	})
}

func FuzzHelloRequest(f *testing.F) {
	f.Add([]byte(`{"node_id":"store-017","agent_version":"v1.2.3","schema_version":12,"config_version":7,"clock":"2026-12-16T02:11:09Z","lag":{"trading":{"pending_txns":3,"oldest_age_s":12}}}`))
	f.Add([]byte(`{"node_id":"s","agent_version":"v","schema_version":1,"config_version":1,"clock":"2026-12-16T02:11:09.123456789+07:00","lag":{},"telemetry":{"uptime_s":5,"capture_mean_ms":0.1234567890123456789,"rtt_ms":12.50,"compression":"zstd","future_gauge":1.5}}`))
	f.Add([]byte(`{"node_id":"s","telemetry":null}`))
	f.Add([]byte(`{"node_id":"s","telemetry":{"uptime_s":-1,"capture_mean_ms":1e999}}`))
	f.Add([]byte(`{"node_id":"s","telemetry":"nope"}`))
	f.Add([]byte(`{"node_id":"s","unknown":1}`))
	f.Add([]byte(`[]`))

	f.Fuzz(func(t *testing.T, data []byte) {
		fuzzDeadline(t, func() {
			var r1 HelloRequest
			if err := json.Unmarshal(data, &r1); err != nil {
				return
			}
			if r1.Telemetry != nil {
				// A telemetry object that was kept must fit the 4 KiB bound.
				var raw struct {
					Telemetry json.RawMessage `json:"telemetry"`
				}
				if err := json.Unmarshal(data, &raw); err == nil && len(bytes.TrimSpace(raw.Telemetry)) > maxHelloTelemetryBytes {
					t.Fatalf("telemetry of %d bytes was kept (limit %d)", len(raw.Telemetry), maxHelloTelemetryBytes)
				}
			}
			b1, err := json.Marshal(&r1)
			if err != nil {
				t.Fatalf("marshal accepted hello: %v", err)
			}
			var r2 HelloRequest
			if err := json.Unmarshal(b1, &r2); err != nil {
				t.Fatalf("decode own hello %s: %v", b1, err)
			}
			b2, err := json.Marshal(&r2)
			if err != nil {
				t.Fatalf("re-marshal: %v", err)
			}
			if !bytes.Equal(b1, b2) {
				t.Fatalf("hello round trip changed:\n%s\n%s", b1, b2)
			}
			if r1.Telemetry != nil {
				for _, n := range []*json.Number{r1.Telemetry.CaptureMeanMs, r1.Telemetry.RTTMs} {
					if n != nil && !json.Valid([]byte(*n)) {
						t.Fatalf("telemetry number %q is not valid JSON number text", string(*n))
					}
				}
			}
		})
	})
}

func FuzzDecodeError(f *testing.F) {
	f.Add(400, []byte(`{"error":{"code":"bad_batch","message":"nope"}}`), "")
	f.Add(429, []byte(`{"error":{"code":"channel_busy","message":"wait","retry_after_s":30}}`), "")
	f.Add(503, []byte(`not json`), "17")
	f.Add(503, []byte(``), "99999999999999")
	f.Add(409, []byte(`{"error":{"code":"reload_required"}}`), "-5")
	f.Add(200, []byte(`{}`), "")
	f.Add(413, []byte(`{"error":{"retry_after_s":9223372036854775807}}`), "")
	f.Add(599, []byte(`{"error":{"code":"x","retry_after_s":-1}}`), " 3 ")

	f.Fuzz(func(t *testing.T, status int, body []byte, retryAfter string) {
		fuzzDeadline(t, func() {
			resp := &http.Response{
				StatusCode: status,
				Header:     http.Header{},
				Body:       io.NopCloser(bytes.NewReader(body)),
			}
			resp.Header.Set("Retry-After", retryAfter)
			err := DecodeError(resp)
			if status >= 200 && status < 300 {
				if err != nil {
					t.Fatalf("2xx status %d produced error %v", status, err)
				}
				return
			}
			var we *Error
			if !errors.As(err, &we) || we.Kind == nil {
				t.Fatalf("status %d: DecodeError returned %#v, want *Error with a Kind", status, err)
			}
			if _, code := Status(err); code == "" {
				t.Fatalf("empty code for %v", err)
			}
			if we.RetryAfter < 0 {
				t.Fatalf("negative RetryAfter %v (status %d, header %q, body %q)", we.RetryAfter, status, retryAfter, body)
			}
		})
	})
}

func FuzzErrorEnvelopeRoundTrip(f *testing.F) {
	f.Add(uint8(0), "bad batch", int64(0))
	f.Add(uint8(9), "busy", int64(30))
	f.Add(uint8(10), "\u00e9\"\\<>&\n", int64(1))

	kinds := []error{ErrBadBatch, ErrUnauthorized, ErrNodeBlocked, ErrSchemaMismatch, ErrReloadRequired,
		ErrTooLarge, ErrApplyFailed, ErrChannelBusy, ErrUnavailable, ErrNotFound, ErrUnsupportedEncoding}
	f.Fuzz(func(t *testing.T, k uint8, msg string, retrySecs int64) {
		fuzzDeadline(t, func() {
			kind := kinds[int(k)%len(kinds)]
			if retrySecs < 0 || retrySecs > 86400*365 {
				retrySecs = 0
			}
			in := Errorf(kind, time.Duration(retrySecs)*time.Second, "%s", msg)
			rec := newRecorder()
			WriteError(rec, in)
			resp := rec.result()
			out := DecodeError(resp)
			var we *Error
			if !errors.As(out, &we) {
				t.Fatalf("decoded %v is not *Error", out)
			}
			wantStatus, _ := Status(in)
			if resp.StatusCode != wantStatus {
				t.Fatalf("status %d, want %d", resp.StatusCode, wantStatus)
			}
			if !errors.Is(out, kind) && (kind != ErrUnsupportedEncoding || !errors.Is(out, ErrBadBatch)) {
				t.Fatalf("kind %v decoded as %v", kind, out)
			}
			if we.RetryAfter != in.RetryAfter {
				t.Fatalf("retry after %v != %v", we.RetryAfter, in.RetryAfter)
			}
		})
	})
}

type fuzzRecorder struct {
	hdr  http.Header
	code int
	body bytes.Buffer
}

func newRecorder() *fuzzRecorder { return &fuzzRecorder{hdr: http.Header{}, code: http.StatusOK} }

func (r *fuzzRecorder) Header() http.Header         { return r.hdr }
func (r *fuzzRecorder) WriteHeader(c int)           { r.code = c }
func (r *fuzzRecorder) Write(b []byte) (int, error) { return r.body.Write(b) }
func (r *fuzzRecorder) result() *http.Response {
	return &http.Response{StatusCode: r.code, Header: r.hdr, Body: io.NopCloser(bytes.NewReader(r.body.Bytes()))}
}

func FuzzNegotiate(f *testing.F) {
	f.Add("zstd, gzip;q=0.5", "zstd")
	f.Add("gzip;q=0, *;q=0", "gzip")
	f.Add("", "")
	f.Add("*;q=NaN,zstd;q=1e999", "identity")
	f.Add("ZSTD ; q = 0.001 ,, ;q=1", "bogus")

	f.Fuzz(func(t *testing.T, accept, preferred string) {
		fuzzDeadline(t, func() {
			got := Negotiate(accept, Encoding(preferred))
			if !validEncoding(got) {
				t.Fatalf("Negotiate returned invalid encoding %q", got)
			}
			enc, err := ParseEncoding(accept)
			if err == nil && !validEncoding(enc) {
				t.Fatalf("ParseEncoding(%q) accepted invalid %q", accept, enc)
			}
			if err != nil && !errors.Is(err, ErrUnsupportedEncoding) {
				t.Fatalf("ParseEncoding error is not ErrUnsupportedEncoding: %v", err)
			}
		})
	})
}

var fuzzEncodings = []Encoding{EncZstd, EncGzip, EncIdentity}

func fuzzCompressBytes(t *testing.T, enc Encoding, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := NewCompressWriter(&buf, enc)
	if err != nil {
		t.Fatalf("compress writer: %v", err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatalf("compress write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("compress close: %v", err)
	}
	return buf.Bytes()
}

// fuzzReadAllLimited drains up to limit bytes; more than that is reported as
// capped so a decompression bomb in the corpus cannot stall the fuzzer.
func fuzzReadAllLimited(r io.Reader, limit int64) (out []byte, capped bool, err error) {
	var buf bytes.Buffer
	n, err := io.CopyN(&buf, r, limit+1)
	if n > limit {
		return nil, true, nil
	}
	if err == io.EOF { //nolint:errorlint // io.EOF is the clean end from a reader
		err = nil
	}
	return buf.Bytes(), false, err
}

// FuzzCompressFraming covers the framing half of D-018 for batch and load
// streams: a compressed stream cut at any byte, with a clean EOF or with
// io.ErrUnexpectedEOF, must read as an error, never as a clean shorter body.
func FuzzCompressFraming(f *testing.F) {
	f.Add(uint8(0), []byte("hello hello hello hello"), uint16(5))
	f.Add(uint8(1), fuzzBatchBytes(3), uint16(40))
	f.Add(uint8(0), fuzzBatchBytes(3), uint16(1))
	f.Add(uint8(2), []byte(""), uint16(0))
	f.Add(uint8(1), []byte(""), uint16(0))
	f.Add(uint8(0), []byte(""), uint16(0))

	f.Fuzz(func(t *testing.T, which uint8, data []byte, cut uint16) {
		fuzzDeadline(t, func() {
			enc := fuzzEncodings[int(which)%len(fuzzEncodings)]
			c := fuzzCompressBytes(t, enc, data)

			dr, err := NewDecompressReader(bytes.NewReader(c), enc)
			if err != nil {
				t.Fatalf("%s: open own stream: %v", enc, err)
			}
			got, _, err := fuzzReadAllLimited(dr, int64(len(data))+1)
			_ = dr.Close()
			if err != nil || !bytes.Equal(got, data) {
				t.Fatalf("%s: round trip: err=%v len(got)=%d len(want)=%d", enc, err, len(got), len(data))
			}

			if enc == EncIdentity || len(c) == 0 {
				return
			}
			n := int(cut) % len(c) // strict prefix, 0 <= n < len(c)
			for _, tail := range []struct {
				name string
				r    io.Reader
			}{
				{"clean EOF", bytes.NewReader(c[:n])},
				{"ErrUnexpectedEOF", io.MultiReader(bytes.NewReader(c[:n]), errReader{io.ErrUnexpectedEOF})},
			} {
				dr, err := NewDecompressReader(tail.r, enc)
				if err != nil {
					mustNotBeEOF(t, enc.str()+" open "+tail.name, err)
					continue
				}
				_, _, err = fuzzReadAllLimited(dr, int64(len(data))+1)
				_ = dr.Close()
				if err == nil {
					t.Fatalf("%s: stream cut at %d/%d (%s) read as a clean shorter body", enc, n, len(c), tail.name)
				}
				mustNotBeEOF(t, enc.str()+" "+tail.name, err)
			}
		})
	})
}

func (e Encoding) str() string { return string(e) }

// FuzzDecompressGarbage feeds arbitrary bytes to the decompressors through the
// batch decoder, as a hostile peer would, and checks the error classification.
func FuzzDecompressGarbage(f *testing.F) {
	f.Add(uint8(0), []byte{0x28, 0xb5, 0x2f, 0xfd, 0x00})
	f.Add(uint8(1), []byte{0x1f, 0x8b, 0x08, 0x00})
	f.Add(uint8(0), []byte{})
	f.Add(uint8(1), []byte("not gzip"))
	var seedBuf bytes.Buffer
	if w, err := NewCompressWriter(&seedBuf, EncZstd); err == nil {
		_, _ = w.Write(fuzzBatchBytes(2))
		_ = w.Close()
		f.Add(uint8(0), seedBuf.Bytes())
	}
	seedBuf.Reset()
	if w, err := NewCompressWriter(&seedBuf, EncGzip); err == nil {
		_, _ = w.Write(fuzzBatchBytes(2))
		_ = w.Close()
		f.Add(uint8(1), seedBuf.Bytes())
	}

	f.Fuzz(func(t *testing.T, which uint8, data []byte) {
		fuzzDeadline(t, func() {
			enc := fuzzEncodings[int(which)%2] // zstd, gzip
			dr, err := NewDecompressReader(bytes.NewReader(data), enc)
			if err != nil {
				if !fuzzProtocolKind(err) {
					t.Fatalf("%s: open error is not a protocol error: %v", enc, err)
				}
				mustNotBeEOF(t, "open", err)
				return
			}
			defer dr.Close()
			dec := NewDecoder(io.LimitReader(dr, 8<<20))
			_, err = dec.Header()
			for err == nil {
				_, err = dec.Next()
			}
			if err == io.EOF { //nolint:errorlint // io.EOF is returned unwrapped by contract
				return
			}
			if !fuzzProtocolKind(err) {
				t.Fatalf("%s: decode error is not a protocol error: %v", enc, err)
			}
			mustNotBeEOF(t, "garbage", err)
		})
	})
}

// FuzzRowRoundTrip: values stay JSON text. A row payload the encoder accepts is
// decoded back with the same bytes (after whitespace compaction), numbers keep
// their exact text and are never routed through float64.
func FuzzRowRoundTrip(f *testing.F) {
	f.Add([]byte(`{"id": 1}`), []byte(`{"id": 1, "total": 125000.00, "tiny": 1e-7, "big": 12345678901234567890123456789, "f": 0.1000000000000000055511151231257827}`), "I")
	f.Add([]byte(`{"id":1}`), []byte(`{"id":1,"s":"a\u0000b\n\t\"\\ \u2028 \ud83d\ude00","n":null,"a":[1,2.50,-0,1E+3],"o":{"x":{}}}`), "U")
	f.Add([]byte(`{"a":-0.0}`), []byte(`{}`), "D")

	f.Fuzz(func(t *testing.T, pk, row []byte, op string) {
		fuzzDeadline(t, func() {
			if !isJSONObject(pk) || !isJSONObject(row) || !json.Valid(pk) || !json.Valid(row) {
				return
			}
			var cpk, crow bytes.Buffer
			if json.Compact(&cpk, pk) != nil || json.Compact(&crow, row) != nil {
				return
			}
			if !utf8.Valid(pk) || !utf8.Valid(row) {
				// Encoder.WriteRow accepts invalid UTF-8 inside strings but the
				// decoder rejects the line; jsonb never produces it. Not a
				// round trip case.
				return
			}
			if bytes.Contains(bytes.ToLower(pk), []byte(`\u0000`)) || bytes.Contains(bytes.ToLower(row), []byte(`\u0000`)) {
				// jsonb cannot hold U+0000, so the decoder rejects the escape on
				// purpose (TestWire_BadBatch NUL cases). Not a round trip case.
				return
			}
			if op != "I" && op != "U" && op != "D" {
				op = "I"
			}
			h := &Header{BatchID: testHeader(0).BatchID, Node: "n", Channel: "c", FromNo: 0, ToNo: 10, TxnCount: 1, RowCount: 1}
			in := &Row{C: 1, Seq: 1, Origin: "o", T: "public.t", Op: op, PK: pk, Row: row}
			var buf bytes.Buffer
			enc := NewEncoder(&buf)
			if err := enc.WriteHeader(h); err != nil {
				t.Fatal(err)
			}
			if err := enc.WriteRow(in); err != nil {
				t.Fatalf("encoder rejected valid JSON objects: %v", err)
			}
			if err := enc.Flush(); err != nil {
				t.Fatal(err)
			}
			dec := NewDecoder(&buf)
			if _, err := dec.Header(); err != nil {
				t.Fatalf("decode header: %v", err)
			}
			out, err := dec.Next()
			if err != nil {
				t.Fatalf("decoder rejected what the encoder wrote: %v\n pk=%s\n row=%s", err, pk, row)
			}
			if !bytes.Equal(out.PK, cpk.Bytes()) || !bytes.Equal(out.Row, crow.Bytes()) {
				t.Fatalf("value text changed:\n pk  %s -> %s\n row %s -> %s", cpk.Bytes(), out.PK, crow.Bytes(), out.Row)
			}
			if _, err := dec.Next(); err != io.EOF { //nolint:errorlint // io.EOF is returned unwrapped by contract
				t.Fatalf("after last row: %v, want io.EOF", err)
			}
		})
	})
}
