package wire

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"unicode/utf8"

	"github.com/google/uuid"
)

// RowWriter is implemented by Encoder and consumed by the batch cutter.
type RowWriter interface {
	WriteRow(r *Row) error
}

// Encoder writes the header line and row lines of a batch. The underlying
// writer is expected to be the compressing writer, when compression is used.
type Encoder struct {
	bw            *bufio.Writer
	buf           []byte
	cbuf          bytes.Buffer
	headerWritten bool
}

// NewEncoder wraps w in a 64 KiB buffered NDJSON encoder.
func NewEncoder(w io.Writer) *Encoder {
	return &Encoder{bw: bufio.NewWriterSize(w, 64<<10)}
}

// WriteHeader writes the batch header line. It must be called exactly once,
// before any WriteRow.
func (e *Encoder) WriteHeader(h *Header) error {
	if e.headerWritten {
		return errors.New("wire: header already written")
	}
	if h == nil {
		return errors.New("wire: nil header")
	}
	b, err := json.Marshal(h)
	if err != nil {
		return fmt.Errorf("wire: marshal header: %w", err)
	}
	if _, err := e.bw.Write(b); err != nil {
		return fmt.Errorf("wire: write header: %w", err)
	}
	if err := e.bw.WriteByte('\n'); err != nil {
		return fmt.Errorf("wire: write header newline: %w", err)
	}
	e.headerWritten = true
	return nil
}

// WriteRow writes one row line followed by '\n'. The raw PK and Row bytes are
// written verbatim; values are never decoded into floating point.
func (e *Encoder) WriteRow(r *Row) error {
	if !e.headerWritten {
		return errors.New("wire: header not written")
	}
	if r == nil {
		return errors.New("wire: nil row")
	}
	if !isJSONObject(r.PK) {
		return errors.New("wire: row pk must be a JSON object")
	}
	if !isJSONObject(r.Row) {
		return errors.New("wire: row payload must be a JSON object")
	}

	buf := e.buf[:0]
	buf = append(buf, `{"c":`...)
	buf = strconv.AppendInt(buf, r.C, 10)
	buf = append(buf, `,"seq":`...)
	buf = strconv.AppendInt(buf, r.Seq, 10)

	var err error
	buf = append(buf, `,"origin":`...)
	if buf, err = appendJSONString(buf, r.Origin); err != nil {
		return fmt.Errorf("wire: marshal origin: %w", err)
	}
	buf = append(buf, `,"t":`...)
	if buf, err = appendJSONString(buf, r.T); err != nil {
		return fmt.Errorf("wire: marshal table: %w", err)
	}
	buf = append(buf, `,"op":`...)
	if buf, err = appendJSONString(buf, r.Op); err != nil {
		return fmt.Errorf("wire: marshal op: %w", err)
	}
	buf = append(buf, `,"pk":`...)
	if buf, err = e.appendCompact(buf, r.PK); err != nil {
		return fmt.Errorf("wire: compact row pk: %w", err)
	}
	buf = append(buf, `,"row":`...)
	if buf, err = e.appendCompact(buf, r.Row); err != nil {
		return fmt.Errorf("wire: compact row payload: %w", err)
	}
	buf = append(buf, "}\n"...)
	e.buf = buf

	if _, err := e.bw.Write(buf); err != nil {
		return fmt.Errorf("wire: write row: %w", err)
	}
	return nil
}

// Flush flushes the internal buffer. It does not close the underlying writer.
func (e *Encoder) Flush() error {
	if err := e.bw.Flush(); err != nil {
		return fmt.Errorf("wire: flush: %w", err)
	}
	return nil
}

// appendCompact compacts a JSON value into dst, removing insignificant
// whitespace and raw newlines while preserving number and string text.
func (e *Encoder) appendCompact(dst, src []byte) ([]byte, error) {
	e.cbuf.Reset()
	if err := json.Compact(&e.cbuf, src); err != nil {
		return dst, err
	}
	return append(dst, e.cbuf.Bytes()...), nil
}

func appendJSONString(dst []byte, s string) ([]byte, error) {
	b, err := json.Marshal(s)
	if err != nil {
		return dst, err
	}
	return append(dst, b...), nil
}

// Decoder reads and verifies an NDJSON batch body one line at a time. Its
// memory use is O(line), never O(batch).
type Decoder struct {
	br    *bufio.Reader
	lim   *io.LimitedReader
	limit int64

	headerDone bool
	header     *Header
	err        error

	rowsRead int
	havePrev bool
	prevC    int64
	prevSeq  int64
}

// NewDecoder wraps r (already decompressed) with the default 1 GiB + 1 limit.
func NewDecoder(r io.Reader) *Decoder {
	return NewDecoderLimit(r, MaxUncompressedBody)
}

// NewDecoderLimit wraps r (already decompressed) with a limit of at most limit
// bytes plus one, so exceeding the limit is detectable. A limit <= 0 uses
// MaxUncompressedBody.
func NewDecoderLimit(r io.Reader, limit int64) *Decoder {
	if limit <= 0 {
		limit = MaxUncompressedBody
	}
	lim := &io.LimitedReader{R: r, N: limit + 1}
	return &Decoder{
		br:    bufio.NewReaderSize(lim, 64<<10),
		lim:   lim,
		limit: limit,
	}
}

// fail stores the first fatal error so every later call returns it.
func (d *Decoder) fail(err error) error {
	if d.err == nil {
		d.err = err
	}
	return d.err
}

// Header reads and validates the first line. It is idempotent.
func (d *Decoder) Header() (*Header, error) {
	if d.err != nil {
		return nil, d.err
	}
	if d.headerDone {
		return d.header, nil
	}
	d.headerDone = true

	line, err := d.readLine()
	if err == io.EOF {
		return nil, d.fail(badBatch("empty body"))
	}
	if err != nil {
		return nil, d.fail(err)
	}
	h, err := d.decodeHeader(line)
	if err != nil {
		return nil, d.fail(err)
	}
	d.header = h
	return h, nil
}

// Next returns the next row. After the last row, and only when verification
// passed, it returns io.EOF. Any verification failure is sticky: every later
// Next and Header call returns the same error.
func (d *Decoder) Next() (*Row, error) {
	if d.err != nil {
		return nil, d.err
	}
	h, err := d.Header()
	if err != nil {
		return nil, err
	}
	if d.rowsRead >= h.RowCount {
		line, err := d.readLine()
		if err == io.EOF {
			return nil, io.EOF
		}
		if err != nil {
			return nil, d.fail(err)
		}
		_ = line
		return nil, d.fail(badBatch(fmt.Sprintf("more rows than row_count %d", h.RowCount)))
	}

	line, err := d.readLine()
	if err == io.EOF {
		return nil, d.fail(badBatch(fmt.Sprintf("expected %d rows, got %d", h.RowCount, d.rowsRead)))
	}
	if err != nil {
		return nil, d.fail(err)
	}
	if len(bytes.TrimSpace(line)) == 0 {
		return nil, d.fail(badBatch("blank line"))
	}
	if !isJSONObject(line) {
		return nil, d.fail(badBatch(fmt.Sprintf("row %d is not a JSON object", d.rowsRead+1)))
	}

	row := &Row{}
	if err := d.decodeStrict(line, rowRequiredFields, func(key string, raw []byte) error {
		return setRowField(row, key, raw)
	}); err != nil {
		return nil, d.fail(fmt.Errorf("%w: row %d: %v", ErrBadBatch, d.rowsRead+1, err))
	}
	if err := validateRow(row, h); err != nil {
		return nil, d.fail(fmt.Errorf("%w: row %d: %v", ErrBadBatch, d.rowsRead+1, err))
	}
	if d.havePrev {
		if row.C < d.prevC || (row.C == d.prevC && row.Seq <= d.prevSeq) {
			return nil, d.fail(badBatch(fmt.Sprintf("row %d is out of order", d.rowsRead+1)))
		}
	}
	d.prevC, d.prevSeq = row.C, row.Seq
	d.havePrev = true
	d.rowsRead++
	return row, nil
}

func badBatch(msg string) error {
	return fmt.Errorf("%w: %s", ErrBadBatch, msg)
}

func (d *Decoder) decodeHeader(line []byte) (*Header, error) {
	if !isJSONObject(line) {
		return nil, badBatch("header is not a JSON object")
	}
	var h Header
	if err := d.decodeStrict(line, headerRequiredFields, func(key string, raw []byte) error {
		return setHeaderField(&h, key, raw)
	}); err != nil {
		return nil, fmt.Errorf("%w: header: %v", ErrBadBatch, err)
	}
	if err := validateHeader(&h); err != nil {
		return nil, fmt.Errorf("%w: header: %v", ErrBadBatch, err)
	}
	return &h, nil
}

func validateHeader(h *Header) error {
	switch {
	case h.BatchID == uuid.Nil:
		return errors.New("batch_id is zero")
	case h.Node == "":
		return errors.New("node is empty")
	case h.Channel == "":
		return errors.New("channel is empty")
	case h.FromNo < 0:
		return errors.New("from_no is negative")
	case h.ToNo <= h.FromNo:
		return errors.New("to_no must be greater than from_no")
	case h.TxnCount < 1:
		return errors.New("txn_count must be at least 1")
	case h.RowCount < 0:
		return errors.New("row_count is negative")
	case h.Epoch < 0:
		return errors.New("epoch is negative")
	}
	return nil
}

func validateRow(r *Row, h *Header) error {
	if r.C <= h.FromNo || r.C > h.ToNo {
		return fmt.Errorf("c %d outside (%d, %d]", r.C, h.FromNo, h.ToNo)
	}
	switch r.Op {
	case "I", "U", "D":
	default:
		return fmt.Errorf("invalid op %q", r.Op)
	}
	if r.T == "" {
		return errors.New("t is empty")
	}
	if r.Origin == "" {
		return errors.New("origin is empty")
	}
	if !isJSONObject(r.PK) {
		return errors.New("pk is not a JSON object")
	}
	if !isJSONObject(r.Row) {
		return errors.New("row is not a JSON object")
	}
	return nil
}

// decodeStrict parses one JSON object line and calls handle for each top-level
// field. The parser is exact: keys match case-sensitively, unknown keys are
// rejected, duplicate keys are rejected, and every field in required must be
// present. PK/Row stay raw JSON objects passed through as text.
func (d *Decoder) decodeStrict(line []byte, required uint32, handle func(key string, raw []byte) error) error {
	p := jsonParser{b: line}
	return p.parseObject(handle, required)
}

func setHeaderField(h *Header, key string, raw []byte) error {
	switch key {
	case "batch_id":
		s, err := parseJSONStringValue(raw)
		if err != nil {
			return err
		}
		if len(s) != 36 {
			return errors.New("invalid batch_id")
		}
		id, err := uuid.Parse(s)
		if err != nil {
			return errors.New("invalid batch_id")
		}
		h.BatchID = id
	case "node":
		s, err := parseJSONStringValue(raw)
		if err != nil {
			return err
		}
		h.Node = s
	case "channel":
		s, err := parseJSONStringValue(raw)
		if err != nil {
			return err
		}
		h.Channel = s
	case "schema_version":
		v, err := parseJSONInt64Value(raw)
		if err != nil {
			return err
		}
		h.SchemaVersion = v
	case "from_no":
		v, err := parseJSONInt64Value(raw)
		if err != nil {
			return err
		}
		h.FromNo = v
	case "to_no":
		v, err := parseJSONInt64Value(raw)
		if err != nil {
			return err
		}
		h.ToNo = v
	case "txn_count":
		v, err := parseJSONInt64Value(raw)
		if err != nil {
			return err
		}
		if int64(int(v)) != v {
			return errors.New("txn_count out of range")
		}
		h.TxnCount = int(v)
	case "epoch":
		v, err := parseJSONInt64Value(raw)
		if err != nil {
			return err
		}
		h.Epoch = v
	case "row_count":
		v, err := parseJSONInt64Value(raw)
		if err != nil {
			return err
		}
		if int64(int(v)) != v {
			return errors.New("row_count out of range")
		}
		h.RowCount = int(v)
	default:
		return errors.New("unknown field")
	}
	return nil
}

func setRowField(r *Row, key string, raw []byte) error {
	switch key {
	case "c":
		v, err := parseJSONInt64Value(raw)
		if err != nil {
			return err
		}
		r.C = v
	case "seq":
		v, err := parseJSONInt64Value(raw)
		if err != nil {
			return err
		}
		r.Seq = v
	case "origin":
		s, err := parseJSONStringValue(raw)
		if err != nil {
			return err
		}
		r.Origin = s
	case "t":
		s, err := parseJSONStringValue(raw)
		if err != nil {
			return err
		}
		r.T = s
	case "op":
		s, err := parseJSONStringValue(raw)
		if err != nil {
			return err
		}
		r.Op = s
	case "pk":
		if !isJSONObject(raw) {
			return errors.New("pk is not a JSON object")
		}
		r.PK = append([]byte(nil), raw...)
	case "row":
		if !isJSONObject(raw) {
			return errors.New("row is not a JSON object")
		}
		r.Row = append([]byte(nil), raw...)
	default:
		return errors.New("unknown field")
	}
	return nil
}

// readLine returns one line without its trailing '\n'. io.EOF means there are
// no more bytes. A blank line is returned as a non-nil error == nil, empty
// slice so callers can reject it.
func (d *Decoder) readLine() ([]byte, error) {
	var line []byte
	owned := false
	for {
		frag, err := d.br.ReadSlice('\n')
		if len(line)+len(frag) > MaxLineBytes {
			return nil, fmt.Errorf("%w: line exceeds %d bytes", ErrTooLarge, MaxLineBytes)
		}
		if owned {
			line = append(line, frag...)
		} else {
			line = frag
		}
		if d.lim.N <= 0 {
			return nil, fmt.Errorf("%w: body exceeds %d bytes", ErrTooLarge, d.limit)
		}
		if err == bufio.ErrBufferFull {
			if !owned {
				copied := make([]byte, len(line))
				copy(copied, line)
				line = copied
				owned = true
			}
			continue
		}
		if err == io.EOF {
			if len(line) == 0 {
				return nil, io.EOF
			}
			if !utf8.Valid(line) {
				return nil, badBatch("invalid UTF-8")
			}
			return line, nil
		}
		if err != nil {
			return nil, compressionError(err)
		}
		line = line[:len(line)-1]
		if !utf8.Valid(line) {
			return nil, badBatch("invalid UTF-8")
		}
		return line, nil
	}
}

func isJSONObject(b []byte) bool {
	for _, c := range b {
		switch c {
		case ' ', '\t', '\r', '\n':
			continue
		case '{':
			return true
		default:
			return false
		}
	}
	return false
}
