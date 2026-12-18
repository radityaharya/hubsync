package apply

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"hubsync/internal/wire"
)

// classifyError maps an apply failure to a wire protocol sentinel. Transient
// database and transport failures are unavailable (503, retried with backoff
// and counting no attempt); permanent failures are apply_failed (422, counting
// an attempt). PgError messages are never included: they can contain row values.
func classifyError(err error) error {
	if err == nil {
		return nil
	}
	// An error that already carries a protocol sentinel keeps its mapping.
	if status, _ := wire.Status(err); status != http.StatusInternalServerError {
		return err
	}
	if errors.Is(err, ErrFutureTimestamp) {
		return fmt.Errorf("apply: %w: %w", wire.ErrApplyFailed, err)
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		if retryableSQLState(pgErr.Code) {
			return fmt.Errorf("apply: %w: postgres %s", wire.ErrUnavailable, pgErr.Code)
		}
		return fmt.Errorf("apply: %w: postgres %s", wire.ErrApplyFailed, pgErr.Code)
	}
	var connectErr *pgconn.ConnectError
	var opErr *net.OpError
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.As(err, &connectErr) ||
		errors.As(err, &opErr) {
		return fmt.Errorf("apply: %w", wire.ErrUnavailable)
	}
	return fmt.Errorf("apply: %w", wire.ErrApplyFailed)
}

// retryableSQLState reports whether a PostgreSQL SQLSTATE is transient.
func retryableSQLState(code string) bool {
	switch code {
	case "40001", // serialization_failure
		"40P01", // deadlock_detected
		"55P03", // lock_not_available
		"57014", // query_canceled
		"57P01", // admin_shutdown
		"57P02", // crash_shutdown
		"57P03", // cannot_connect_now
		"25P03": // idle_in_transaction_session_timeout
		return true
	}
	// Class 08: connection exceptions.
	// Class 53: insufficient resources (53000, 53100, 53200, 53300, ...).
	return strings.HasPrefix(code, "08") || strings.HasPrefix(code, "53")
}
