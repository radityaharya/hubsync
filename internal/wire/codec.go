package wire

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"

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
	if !json.Valid(r.PK) {
		return errors.New("wire: row pk is empty or not valid JSON")
	}
	if !json.Valid(r.Row) {
		return errors.New("wire: row payload is empty or not valid JSON")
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
	buf = append(buf, r.PK...)
	buf = append(buf, `,"row":`...)
	buf = append(buf, r.Row...)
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
	br  *bufio.Reader
	lim *io.LimitedReader

	headerDone bool
	header     *Header
	headerErr  error

	rowsRead int
	havePrev bool
	prevC    int64
	prevSeq  int64

	jr bytes.Reader
}

// NewDecoder wraps r (already decompressed) with a 1 GiB + 1 limit.
func NewDecoder(r io.Reader) *Decoder {
	lim := &io.LimitedReader{R: r, N: MaxUncompressedBody + 1}
	return &Decoder{
		br:  bufio.NewReaderSize(lim, 64<<10),
		lim: lim,
	}
}

// Header reads and validates the first line. It is idempotent.
func (d *Decoder) Header() (*Header, error) {
	if d.headerDone {
		return d.header, d.headerErr
	}
	d.headerDone = true

	line, err := d.readLine()
	if err == io.EOF {
		d.headerErr = badBatch("empty body")
		return nil, d.headerErr
	}
	if err != nil {
		d.headerErr = err
		return nil, err
	}
	h, err := d.decodeHeader(line)
	if err != nil {
		d.headerErr = err
		return nil, err
	}
	d.header = h
	d.headerErr = nil
	return h, nil
}

// Next returns the next row. After the last row, and only when verification
// passed, it returns io.EOF.
func (d *Decoder) Next() (*Row, error) {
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
			return nil, err
		}
		_ = line
		return nil, badBatch(fmt.Sprintf("more rows than row_count %d", h.RowCount))
	}

	line, err := d.readLine()
	if err == io.EOF {
		return nil, badBatch(fmt.Sprintf("expected %d rows, got %d", h.RowCount, d.rowsRead))
	}
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(line)) == 0 {
		return nil, badBatch("blank line")
	}
	if !isJSONObject(line) {
		return nil, badBatch(fmt.Sprintf("row %d is not a JSON object", d.rowsRead+1))
	}

	row := &Row{}
	if err := d.decodeStrict(line, row); err != nil {
		return nil, fmt.Errorf("%w: row %d: %v", ErrBadBatch, d.rowsRead+1, err)
	}
	if err := validateRow(row, h); err != nil {
		return nil, fmt.Errorf("%w: row %d: %v", ErrBadBatch, d.rowsRead+1, err)
	}
	if d.havePrev {
		if row.C < d.prevC || (row.C == d.prevC && row.Seq <= d.prevSeq) {
			return nil, badBatch(fmt.Sprintf("row %d is out of order", d.rowsRead+1))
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
	if len(bytes.TrimSpace(line)) == 0 {
		return nil, badBatch("header is blank")
	}
	var h Header
	if err := d.decodeStrict(line, &h); err != nil {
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

func (d *Decoder) decodeStrict(line []byte, v any) error {
	d.jr.Reset(line)
	jd := json.NewDecoder(&d.jr)
	jd.DisallowUnknownFields()
	if err := jd.Decode(v); err != nil {
		return err
	}
	var extra json.RawMessage
	if err := jd.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("trailing data after JSON value")
		}
		return err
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
			return nil, fmt.Errorf("%w: body exceeds %d bytes", ErrTooLarge, MaxUncompressedBody)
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
			return line, nil
		}
		if err != nil {
			return nil, fmt.Errorf("wire: read line: %w", err)
		}
		return line[:len(line)-1], nil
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
