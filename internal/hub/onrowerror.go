package hub

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	sqlfs "hubsync/sql"
)

var hubOnRowErrorUpsertSQL = sqlfs.Must("hub_on_row_error_upsert.sql")

// ErrInvalidOnRowError is returned by SetOnRowError for a mode other than
// block or dead_letter. Nothing is written in that case.
var ErrInvalidOnRowError = errors.New("hub: invalid on_row_error")

// RowQuerier is the part of *pgxpool.Pool SetOnRowError needs.
type RowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// SetOnRowError upserts hs_meta key on_row_error (D-029: the hub config is the
// source of truth; apply and the admin commands read the key). mode must be
// block or dead_letter, otherwise ErrInvalidOnRowError is returned and nothing
// is written. It returns the previously stored value (empty when the key did
// not exist) and whether the stored value changed.
func SetOnRowError(ctx context.Context, q RowQuerier, mode string) (old string, changed bool, err error) {
	if q == nil {
		return "", false, errors.New("hub: set on_row_error: nil querier")
	}
	switch mode {
	case "block", "dead_letter":
	default:
		return "", false, fmt.Errorf("%w: %q", ErrInvalidOnRowError, mode)
	}
	var stored string
	if err := q.QueryRow(ctx, hubOnRowErrorUpsertSQL, mode).Scan(&old, &stored); err != nil {
		return "", false, fmt.Errorf("hub: set on_row_error: %w", err)
	}
	return old, old != stored, nil
}
