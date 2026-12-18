package apply

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"hubsync/internal/wire"
)

func TestClassifyError(t *testing.T) {
	const marker = "secret_row_marker_8f3a2c"

	if err := classifyError(nil); err != nil {
		t.Fatalf("classifyError(nil) = %v, want nil", err)
	}

	pgCases := []struct {
		name      string
		code      string
		retryable bool
	}{
		{name: "serialization failure", code: "40001", retryable: true},
		{name: "deadlock detected", code: "40P01", retryable: true},
		{name: "lock not available", code: "55P03", retryable: true},
		{name: "query canceled", code: "57014", retryable: true},
		{name: "admin shutdown", code: "57P01", retryable: true},
		{name: "crash shutdown", code: "57P02", retryable: true},
		{name: "cannot connect now", code: "57P03", retryable: true},
		{name: "idle in transaction timeout", code: "25P03", retryable: true},
		{name: "insufficient resources", code: "53000", retryable: true},
		{name: "disk full", code: "53100", retryable: true},
		{name: "out of memory", code: "53200", retryable: true},
		{name: "too many connections", code: "53300", retryable: true},
		{name: "connection exception", code: "08000", retryable: true},
		{name: "connection does not exist", code: "08003", retryable: true},
		{name: "connection failure", code: "08006", retryable: true},
		{name: "unique violation", code: "23505", retryable: false},
		{name: "foreign key violation", code: "23503", retryable: false},
		{name: "not null violation", code: "23502", retryable: false},
		{name: "check violation", code: "23514", retryable: false},
		{name: "invalid text representation", code: "22P02", retryable: false},
		{name: "numeric out of range", code: "22003", retryable: false},
		{name: "undefined column", code: "42703", retryable: false},
		{name: "undefined table", code: "42P01", retryable: false},
		{name: "insufficient privilege", code: "42501", retryable: false},
	}
	for _, tc := range pgCases {
		t.Run("pg/"+tc.name+"/"+tc.code, func(t *testing.T) {
			pgErr := &pgconn.PgError{
				Code:    tc.code,
				Message: "boom " + marker,
				Detail:  marker,
				Where:   marker,
				Hint:    marker,
			}
			err := classifyError(fmt.Errorf("apply: table app.items: %w", pgErr))
			assertClassified(t, err, tc.retryable)
			if !strings.Contains(err.Error(), tc.code) {
				t.Fatalf("classified error %q does not contain SQLSTATE %s", err, tc.code)
			}
			if strings.Contains(err.Error(), marker) {
				t.Fatalf("classified error leaked PgError field contents: %q", err)
			}
		})
	}

	nonPgCases := []struct {
		name      string
		err       error
		retryable bool
	}{
		{name: "context canceled", err: context.Canceled, retryable: true},
		{name: "context deadline", err: context.DeadlineExceeded, retryable: true},
		{name: "unexpected eof", err: io.ErrUnexpectedEOF, retryable: true},
		{name: "net op error", err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection reset by peer")}, retryable: true},
		{name: "pgconn connect error", err: &pgconn.ConnectError{Config: &pgconn.Config{}}, retryable: true},
		{name: "wrapped context canceled", err: fmt.Errorf("apply: %w", context.Canceled), retryable: true},
		{name: "generic unknown", err: errors.New("boom"), retryable: false},
	}
	for _, tc := range nonPgCases {
		t.Run("nonpg/"+tc.name, func(t *testing.T) {
			err := classifyError(tc.err)
			assertClassified(t, err, tc.retryable)
		})
	}

	futureErr := classifyError(fmt.Errorf("apply: table app.t: %w", &futureTimestampError{table: "app.t", count: 2}))
	if !errors.Is(futureErr, wire.ErrApplyFailed) || !errors.Is(futureErr, ErrFutureTimestamp) {
		t.Fatalf("future timestamp classification = %v, want apply_failed and ErrFutureTimestamp", futureErr)
	}
	if status, code := wire.Status(futureErr); status != 422 || code != "apply_failed" {
		t.Fatalf("future timestamp wire.Status = (%d, %q), want (422, apply_failed)", status, code)
	}

	wireCases := []struct {
		name string
		err  error
		want error
	}{
		{name: "bad batch", err: wire.ErrBadBatch, want: wire.ErrBadBatch},
		{name: "schema mismatch", err: wire.ErrSchemaMismatch, want: wire.ErrSchemaMismatch},
		{name: "wrapped bad batch", err: fmt.Errorf("%w: header row mismatch", wire.ErrBadBatch), want: wire.ErrBadBatch},
	}
	for _, tc := range wireCases {
		t.Run("wire/"+tc.name, func(t *testing.T) {
			err := classifyError(tc.err)
			if err != tc.err {
				t.Fatalf("classifyError(%v) = %v, want unchanged", tc.err, err)
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("classifyError(%v) = %v, lost sentinel %v", tc.err, err, tc.want)
			}
		})
	}
}

func assertClassified(t *testing.T, err error, wantUnavailable bool) {
	t.Helper()
	if err == nil {
		t.Fatal("classifyError returned nil")
	}
	if wantUnavailable {
		if !errors.Is(err, wire.ErrUnavailable) {
			t.Fatalf("error %v is not unavailable", err)
		}
		if errors.Is(err, wire.ErrApplyFailed) {
			t.Fatalf("error %v must not also be apply_failed", err)
		}
		return
	}
	if !errors.Is(err, wire.ErrApplyFailed) {
		t.Fatalf("error %v is not apply_failed", err)
	}
	if errors.Is(err, wire.ErrUnavailable) {
		t.Fatalf("error %v must not also be unavailable", err)
	}
}
