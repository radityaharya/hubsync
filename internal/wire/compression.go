package wire

import (
	"compress/flate"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// DecompressError classifies an error returned while reading a decompressed
// stream using the same rules as Decoder (corrupt content is bad_batch;
// truncated or transport failures are unavailable; decoder limits are
// too_large).
func DecompressError(err error) error { return compressionError(err) }

// compressionError classifies an error from a decompressor or the transport
// underneath it. Exceeding the decoder memory or window limit is too_large;
// corrupt compressed content is a bad batch; transport errors (truncated
// bodies, resets, context cancellation) are unavailable so the sender retries.
func compressionError(err error) error {
	// A compressed stream that ends before its frame is complete (including one
	// that never started) is a truncated transport, never a clean end (D-018).
	if errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		err = io.ErrUnexpectedEOF
	}
	if errors.Is(err, zstd.ErrDecoderSizeExceeded) || errors.Is(err, zstd.ErrWindowSizeExceeded) {
		return fmt.Errorf("%w: %w", ErrTooLarge, err)
	}
	if isCorruptCompressionError(err) {
		return fmt.Errorf("%w: %w", ErrBadBatch, err)
	}
	return fmt.Errorf("%w: %w", ErrUnavailable, err)
}

// isCorruptCompressionError reports whether err is a deterministic corrupt
// compressed-stream error rather than a transport failure.
func isCorruptCompressionError(err error) bool {
	var corrupt flate.CorruptInputError
	if errors.As(err, &corrupt) {
		return true
	}
	for _, target := range []error{
		gzip.ErrHeader,
		gzip.ErrChecksum,
		zstd.ErrMagicMismatch,
		zstd.ErrReservedBlockType,
		zstd.ErrCRCMismatch,
		zstd.ErrUnknownDictionary,
		zstd.ErrBlockTooSmall,
		zstd.ErrCompressedSizeTooBig,
		zstd.ErrUnexpectedBlockSize,
		zstd.ErrWindowSizeTooSmall,
		zstd.ErrFrameSizeExceeded,
		zstd.ErrFrameSizeMismatch,
		zstd.ErrSnappyCorrupt,
		zstd.ErrSnappyTooLarge,
		zstd.ErrSnappyUnsupported,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	// The zstd decoder also returns unexported errors for corrupt frames.
	msg := err.Error()
	for _, marker := range []string{
		"invalid input:",
		"corrupt stream",
		"corrupt block",
		"corrupted input",
		"block too small",
		"unexpected block size",
		"literal block was treeless",
		"reserved bit set on frame header",
		"snappy:",
	} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

// Encoding is an HTTP Content-Encoding value understood by Hubsync.
type Encoding string

const (
	EncZstd     Encoding = "zstd"
	EncGzip     Encoding = "gzip"
	EncIdentity Encoding = "identity"
)

// ParseEncoding parses a Content-Encoding header value. An empty value means
// identity. Unknown encodings return ErrUnsupportedEncoding.
func ParseEncoding(contentEncoding string) (Encoding, error) {
	switch strings.ToLower(strings.TrimSpace(contentEncoding)) {
	case "", "identity":
		return EncIdentity, nil
	case "zstd":
		return EncZstd, nil
	case "gzip":
		return EncGzip, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrUnsupportedEncoding, contentEncoding)
	}
}

// NewCompressWriter wraps w with the requested encoder. Close flushes the
// frame and does not close w.
func NewCompressWriter(w io.Writer, enc Encoding) (io.WriteCloser, error) {
	switch enc {
	case EncZstd:
		if zw, ok := zstdEncoders.Get().(*zstd.Encoder); ok {
			zw.Reset(w)
			return &pooledZstd{enc: zw}, nil
		}
		zw, err := zstd.NewWriter(w, zstd.WithEncoderConcurrency(1))
		if err != nil {
			return nil, fmt.Errorf("wire: zstd writer: %w", err)
		}
		return &pooledZstd{enc: zw}, nil
	case EncGzip:
		return gzip.NewWriter(w), nil
	case EncIdentity:
		return nopWriteCloser{Writer: w}, nil
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedEncoding, enc)
	}
}

// NewDecompressReader wraps r with the requested decoder. Close does not close
// the underlying reader.
func NewDecompressReader(r io.Reader, enc Encoding) (io.ReadCloser, error) {
	return NewDecompressReaderLimit(r, enc, MaxUncompressedBody)
}

// NewDecompressReaderLimit is NewDecompressReader with a zstd decoder memory
// limit of maxMemory bytes. A limit <= MaxUncompressedBody reuses the pooled
// decoder; a larger limit builds an unpooled decoder with that memory cap.
func NewDecompressReaderLimit(r io.Reader, enc Encoding, maxMemory int64) (io.ReadCloser, error) {
	if maxMemory <= 0 {
		maxMemory = MaxUncompressedBody
	}
	switch enc {
	case EncZstd:
		cr := &countingReader{r: r}
		if maxMemory <= MaxUncompressedBody {
			if zd, ok := zstdDecoders.Get().(*zstd.Decoder); ok {
				if err := zd.Reset(cr); err == nil {
					return &zstdReadCloser{d: zd, src: cr}, nil
				}
				zd.Close() // could not be reset; drop it and build a fresh one
			}
		}
		zd, err := zstd.NewReader(cr,
			zstd.WithDecoderMaxMemory(uint64(maxMemory)),
			zstd.WithDecoderMaxWindow(64<<20),
			zstd.WithDecoderConcurrency(1),
		)
		if err != nil {
			return nil, compressionError(err)
		}
		if maxMemory > MaxUncompressedBody {
			return &ownedZstdReadCloser{d: zd, src: cr}, nil
		}
		return &zstdReadCloser{d: zd, src: cr}, nil
	case EncGzip:
		gr, err := gzip.NewReader(r)
		if err != nil {
			return nil, compressionError(err)
		}
		return gr, nil
	case EncIdentity:
		return nopReadCloser{Reader: r}, nil
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedEncoding, enc)
	}
}

// zstdEncoders and zstdDecoders reuse zstd state across streams. A fresh
// encoder or decoder allocates megabytes of history and block buffers on first
// use; profiling the hub under load showed that allocation, and the GC it
// drives, as the dominant CPU cost of every pull and push. Reset keeps the
// buffers, the options are fixed at construction so every pooled object has
// the same limits as a fresh one, and encoder output is byte-identical.
var (
	zstdEncoders sync.Pool // of *zstd.Encoder
	zstdDecoders sync.Pool // of *zstd.Decoder
)

// pooledZstd is a zstd stream that returns its encoder to the pool on Close.
// A stream abandoned without Close lets the encoder be garbage collected.
type pooledZstd struct{ enc *zstd.Encoder }

func (p *pooledZstd) Write(b []byte) (int, error) {
	if p.enc == nil {
		return 0, errors.New("wire: write on closed zstd stream")
	}
	return p.enc.Write(b)
}

// Flush emits the data written so far as a complete zstd block.
func (p *pooledZstd) Flush() error {
	if p.enc == nil {
		return errors.New("wire: flush on closed zstd stream")
	}
	return p.enc.Flush()
}

// Close finishes the frame. The encoder is pooled only after a clean close, so
// an encoder in an error state is never reused.
func (p *pooledZstd) Close() error {
	if p.enc == nil {
		return nil
	}
	enc := p.enc
	p.enc = nil
	err := enc.Close()
	if err == nil {
		enc.Reset(nil) // drop the reference to the caller's writer
		zstdEncoders.Put(enc)
	}
	return err
}

type zstdReadCloser struct {
	d   *zstd.Decoder
	src *countingReader
}

// Read treats a source that ended without a single byte of frame as truncated:
// the zstd decoder reads an empty input as an empty, cleanly ended stream.
func (z *zstdReadCloser) Read(p []byte) (int, error) {
	if z.d == nil {
		return 0, errors.New("wire: read on closed zstd stream")
	}
	n, err := z.d.Read(p)
	if err == io.EOF && z.src.n == 0 { //nolint:errorlint // io.EOF is the decoder's clean end
		return n, compressionError(io.ErrUnexpectedEOF)
	}
	return n, err
}

// Close returns the decoder to the pool. Reset(nil) drops the reference to the
// caller's body and clears any error state, so the next user starts clean.
func (z *zstdReadCloser) Close() error {
	if z.d == nil {
		return nil
	}
	d := z.d
	z.d = nil
	if err := d.Reset(nil); err != nil {
		d.Close()
		return nil
	}
	zstdDecoders.Put(d)
	return nil
}

// ownedZstdReadCloser is an unpooled zstd decoder; Close releases its
// buffers instead of returning the decoder to the pool.
type ownedZstdReadCloser struct {
	d   *zstd.Decoder
	src *countingReader
}

func (z *ownedZstdReadCloser) Read(p []byte) (int, error) {
	if z.d == nil {
		return 0, errors.New("wire: read on closed zstd stream")
	}
	n, err := z.d.Read(p)
	if err == io.EOF && z.src.n == 0 { //nolint:errorlint // io.EOF is the decoder's clean end
		return n, compressionError(io.ErrUnexpectedEOF)
	}
	return n, err
}

func (z *ownedZstdReadCloser) Close() error {
	if z.d == nil {
		return nil
	}
	d := z.d
	z.d = nil
	d.Close()
	return nil
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

type nopWriteCloser struct{ io.Writer }

func (nopWriteCloser) Close() error { return nil }

type nopReadCloser struct{ io.Reader }

func (nopReadCloser) Close() error { return nil }

func validEncoding(enc Encoding) bool {
	switch enc {
	case EncZstd, EncGzip, EncIdentity:
		return true
	}
	return false
}

type acceptSet struct {
	allowed     map[string]bool
	wildcard    bool
	hasWildcard bool
}

func parseAcceptEncoding(s string) acceptSet {
	a := acceptSet{allowed: make(map[string]bool)}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		fields := strings.Split(part, ";")
		token := strings.ToLower(strings.TrimSpace(fields[0]))
		if token == "" {
			continue
		}
		ok := true
		for _, p := range fields[1:] {
			p = strings.TrimSpace(p)
			if len(p) >= 2 && (p[0] == 'q' || p[0] == 'Q') && p[1] == '=' {
				if v, err := strconv.ParseFloat(strings.TrimSpace(p[2:]), 64); err == nil {
					ok = v > 0
				}
			}
		}
		if token == "*" {
			a.wildcard = ok
			a.hasWildcard = true
		} else {
			a.allowed[token] = ok
		}
	}
	return a
}

func (a acceptSet) allows(enc Encoding) bool {
	if ok, found := a.allowed[string(enc)]; found {
		return ok
	}
	if a.hasWildcard {
		return a.wildcard
	}
	// identity is acceptable unless explicitly refused.
	return enc == EncIdentity
}

// Negotiate picks a response encoding from Accept-Encoding. preferred is
// tried first, then zstd > gzip > identity. If nothing acceptable is offered,
// identity is returned.
func Negotiate(acceptEncoding string, preferred Encoding) Encoding {
	accepted := parseAcceptEncoding(acceptEncoding)
	candidates := []Encoding{preferred, EncZstd, EncGzip, EncIdentity}
	var seen [3]bool
	for _, c := range candidates {
		if !validEncoding(c) {
			continue
		}
		var idx int
		switch c {
		case EncZstd:
			idx = 0
		case EncGzip:
			idx = 1
		default:
			idx = 2
		}
		if seen[idx] {
			continue
		}
		seen[idx] = true
		if accepted.allows(c) {
			return c
		}
	}
	return EncIdentity
}
