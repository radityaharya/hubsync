package wire

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"testing"
)

// Regression tests for bugs found by the fuzz targets in fuzz_wire_test.go.

// A hostile or buggy hub can send an enormous retry_after_s. Converting it to
// a time.Duration overflowed to a negative value that DecodeError returned as
// RetryAfter. RetryAfter must never be negative.
func TestWire_FUZZ_DecodeErrorRetryAfterOverflow(t *testing.T) {
	cases := []struct {
		name   string
		body   string
		header string
	}{
		{"max int64 seconds", `{"error":{"retry_after_s":9223372036854775807}}`, ""},
		{"large seconds", `{"error":{"retry_after_s":9223372036}}`, ""},
		{"header overflow", ``, "9223372036854775807"},
		{"negative seconds", `{"error":{"retry_after_s":-1}}`, "0"},
		{"negative seconds no header", `{"error":{"retry_after_s":-30}}`, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     http.Header{"Retry-After": []string{tc.header}},
				Body:       io.NopCloser(bytes.NewReader([]byte(tc.body))),
			}
			err := DecodeError(resp)
			var we *Error
			if !errors.As(err, &we) {
				t.Fatalf("DecodeError = %v, want *Error", err)
			}
			if we.RetryAfter < 0 {
				t.Fatalf("RetryAfter = %v, must not be negative", we.RetryAfter)
			}
		})
	}
}

// Opening a compressed stream over an empty body used to return an error that
// wraps io.EOF (gzip.NewReader reads the header and gets a bare EOF). Callers
// test errors.Is(err, io.EOF) to detect a clean end, so a body that is missing
// its compressed frame must read as truncated (io.ErrUnexpectedEOF), D-018.
func TestWire_FUZZ_EmptyGzipBodyIsNotCleanEOF(t *testing.T) {
	_, err := NewDecompressReader(bytes.NewReader(nil), EncGzip)
	if err == nil {
		t.Fatal("empty gzip body opened without error")
	}
	if errors.Is(err, io.EOF) {
		t.Fatalf("error wraps io.EOF: %v", err)
	}
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("error = %v, want it to wrap io.ErrUnexpectedEOF", err)
	}
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("error = %v, want ErrUnavailable (retryable truncation)", err)
	}
}
