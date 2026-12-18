package admin

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/db"
	"hubsync/internal/logaudit"
	"hubsync/internal/logging"
	sqlfs "hubsync/sql"
)

var (
	// ErrBatchNotFound is returned when a batch id does not exist.
	ErrBatchNotFound = errors.New("admin: batch not found")
	// ErrBatchNotFailed is returned by retry and skip when the batch is not failed.
	ErrBatchNotFailed = errors.New("admin: batch not failed")
	// ErrDeadLetterNotFound is returned when a dead letter id does not exist.
	ErrDeadLetterNotFound = errors.New("admin: dead letter not found")
	// ErrOnRowErrorInvalid is returned when hs_meta on_row_error is not block or dead_letter.
	ErrOnRowErrorInvalid = errors.New("admin: invalid on_row_error")
)

const (
	defaultBatchListLimit = 50
	maxLastErrorRunes     = 120
	maxDeadLetterRunes    = 1000

	OnRowErrorBlock      = "block"
	OnRowErrorDeadLetter = "dead_letter"
)

var (
	adminBatchListSQL           = sqlfs.Must("admin_batch_list.sql")
	adminBatchForUpdateSQL      = sqlfs.Must("admin_batch_for_update.sql")
	adminBatchRetrySQL          = sqlfs.Must("admin_batch_retry.sql")
	adminBatchSkipSQL           = sqlfs.Must("admin_batch_skip.sql")
	adminBatchCursorUpsertSQL   = sqlfs.Must("admin_batch_cursor_upsert.sql")
	adminBatchDeadLetterInsSQL  = sqlfs.Must("admin_batch_deadletter_insert.sql")
	adminBatchDeadLetterListSQL = sqlfs.Must("admin_batch_deadletter_list.sql")
	adminBatchDeadLetterGetSQL  = sqlfs.Must("admin_batch_deadletter_get.sql")
	adminBatchOnRowErrorSQL     = sqlfs.Must("admin_batch_on_row_error.sql")
)

// BatchFilter selects batches for List. Empty strings mean no filter; Limit
// defaults to 50 when not positive.
type BatchFilter struct {
	Status  string
	Peer    string
	Channel string
	Limit   int
}

// BatchRow is one hs_batch row.
type BatchRow struct {
	ID        uuid.UUID
	Peer      string
	Channel   string
	FromNo    int64
	ToNo      int64
	TxnCount  int
	RowCount  int
	Status    string
	Attempts  int
	LastError *string
	CreatedAt time.Time
	AckedAt   *time.Time
}

// BatchOps performs operator actions on batches. Logger and Clock default to
// slog.Default() and clock.Real{} via NewBatchOps.
type BatchOps struct {
	Pool   *pgxpool.Pool
	Logger *slog.Logger
	Clock  clock.Clock
}

// BatchOpsOption configures NewBatchOps.
type BatchOpsOption func(*BatchOps)

// WithBatchLogger sets the logger used for operator action logs.
func WithBatchLogger(l *slog.Logger) BatchOpsOption {
	return func(o *BatchOps) { o.Logger = l }
}

// WithBatchClock sets the clock used for acked_at and cursor timestamps.
func WithBatchClock(c clock.Clock) BatchOpsOption {
	return func(o *BatchOps) { o.Clock = c }
}

// NewBatchOps returns BatchOps with defaults for unset options.
func NewBatchOps(pool *pgxpool.Pool, opts ...BatchOpsOption) *BatchOps {
	o := &BatchOps{Pool: pool}
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	return o
}

func (o *BatchOps) check() error {
	if o == nil || o.Pool == nil {
		return errors.New("admin: batch ops: nil pool")
	}
	return nil
}

// List returns batches matching f, ordered by created_at DESC.
func (o *BatchOps) List(ctx context.Context, f BatchFilter) ([]BatchRow, error) {
	if err := o.check(); err != nil {
		return nil, err
	}
	limit := f.Limit
	if limit <= 0 {
		limit = defaultBatchListLimit
	}
	rows, err := o.Pool.Query(ctx, adminBatchListSQL, f.Status, f.Peer, f.Channel, limit)
	if err != nil {
		return nil, fmt.Errorf("admin: list batches: %w", err)
	}
	defer rows.Close()

	out := make([]BatchRow, 0)
	for rows.Next() {
		var b BatchRow
		var lastErr sql.NullString
		var ackedAt sql.NullTime
		if err := rows.Scan(
			&b.ID, &b.Peer, &b.Channel, &b.FromNo, &b.ToNo,
			&b.TxnCount, &b.RowCount, &b.Status, &b.Attempts,
			&lastErr, &b.CreatedAt, &ackedAt,
		); err != nil {
			return nil, fmt.Errorf("admin: scan batch: %w", err)
		}
		if lastErr.Valid {
			v := lastErr.String
			b.LastError = &v
		}
		if ackedAt.Valid {
			v := ackedAt.Time
			b.AckedAt = &v
		}
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("admin: list batches rows: %w", err)
	}
	return out, nil
}

type batchLockRow struct {
	peer     string
	channel  string
	fromNo   int64
	toNo     int64
	rowCount int
	status   string
}

// Retry flips a failed batch back to ready, resets attempts and clears
// last_error. The sender's next cycle picks the ready batch up and resends it.
func (o *BatchOps) Retry(ctx context.Context, id uuid.UUID, by string) error {
	if err := o.check(); err != nil {
		return err
	}
	var row batchLockRow
	err := db.InTx(ctx, o.Pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, adminBatchForUpdateSQL, id).Scan(
			&row.peer, &row.channel, &row.fromNo, &row.toNo, &row.rowCount, &row.status,
		)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: %s", ErrBatchNotFound, id)
		}
		if err != nil {
			return fmt.Errorf("admin: retry read batch %s: %w", id, err)
		}
		if row.status != "failed" {
			return fmt.Errorf("%w: %s has status %s", ErrBatchNotFailed, id, row.status)
		}
		tag, err := tx.Exec(ctx, adminBatchRetrySQL, id)
		if err != nil {
			return fmt.Errorf("admin: retry batch %s: %w", id, err)
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("%w: %s", ErrBatchNotFailed, id)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("admin: retry batch: %w", err)
	}
	o.Logger.InfoContext(ctx, "batch retry requested by operator",
		slog.String(logging.KeyBatchID, id.String()),
		slog.String(logging.KeyPeer, row.peer),
		slog.String(logging.KeyChannel, row.channel),
		slog.String("by", by),
	)
	logaudit.Log(ctx, o.Logger, by, "batch.retry", id.String(), "peer", row.peer, "channel", row.channel)
	return nil
}

// Skip marks a failed batch acked and advances the cursor to its to_no in one
// transaction. Skipping loses the batch's data on purpose.
func (o *BatchOps) Skip(ctx context.Context, id uuid.UUID, by string) error {
	if err := o.check(); err != nil {
		return err
	}
	var row batchLockRow
	now := o.Clock.Now()
	err := db.InTx(ctx, o.Pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, adminBatchForUpdateSQL, id).Scan(
			&row.peer, &row.channel, &row.fromNo, &row.toNo, &row.rowCount, &row.status,
		)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: %s", ErrBatchNotFound, id)
		}
		if err != nil {
			return fmt.Errorf("admin: skip read batch %s: %w", id, err)
		}
		if row.status != "failed" {
			return fmt.Errorf("%w: %s has status %s", ErrBatchNotFailed, id, row.status)
		}
		tag, err := tx.Exec(ctx, adminBatchSkipSQL, id, now)
		if err != nil {
			return fmt.Errorf("admin: skip mark batch %s acked: %w", id, err)
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("%w: %s", ErrBatchNotFailed, id)
		}
		if _, err := tx.Exec(ctx, adminBatchCursorUpsertSQL, row.peer, row.channel, row.toNo, now); err != nil {
			return fmt.Errorf("admin: skip advance cursor: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("admin: skip batch: %w", err)
	}
	o.Logger.WarnContext(ctx, "batch skipped, data loss by operator",
		slog.String(logging.KeyBatchID, id.String()),
		slog.String(logging.KeyPeer, row.peer),
		slog.String(logging.KeyChannel, row.channel),
		slog.Int64("from_no", row.fromNo),
		slog.Int64("to_no", row.toNo),
		slog.Int("row_count", row.rowCount),
		slog.String("by", by),
	)
	logaudit.Log(ctx, o.Logger, by, "batch.skip", id.String(), "peer", row.peer, "channel", row.channel, "row_count", row.rowCount)
	return nil
}

// ListBatches is the package-level convenience form of BatchOps.List.
func ListBatches(ctx context.Context, pool *pgxpool.Pool, f BatchFilter) ([]BatchRow, error) {
	return NewBatchOps(pool).List(ctx, f)
}

// RetryBatch is the package-level convenience form of BatchOps.Retry.
func RetryBatch(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID, by string) error {
	return NewBatchOps(pool).Retry(ctx, id, by)
}

// SkipBatch is the package-level convenience form of BatchOps.Skip.
func SkipBatch(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID, by string) error {
	return NewBatchOps(pool).Skip(ctx, id, by)
}

// DeadLetter is one failed transaction to record in hs_dead_letter. Rows are
// the whole transaction's rows in wire row JSON shape.
type DeadLetter struct {
	BatchID  uuid.UUID
	CommitNo int64
	Rows     []json.RawMessage
	Error    string
}

// DeadLetterRow is one hs_dead_letter row with peer from hs_applied_batch,
// channel from hs_table, and list summaries derived from rows.
type DeadLetterRow struct {
	ID         int64
	At         time.Time
	BatchID    uuid.UUID
	Peer       string
	Channel    string
	CommitNo   int64
	Error      string
	Rows       json.RawMessage
	Status     string
	ResolvedAt *time.Time
	ResolvedBy *string
	RowCount   int
	Tables     []string
}

func validateDeadLetterRows(rows []json.RawMessage) error {
	for i, r := range rows {
		if !json.Valid(r) {
			return fmt.Errorf("admin: dead letter row %d: invalid JSON", i)
		}
		trimmed := trimSpaceJSON(r)
		if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
			return fmt.Errorf("admin: dead letter row %d: must be a JSON object", i)
		}
	}
	return nil
}

func trimSpaceJSON(b []byte) []byte {
	start, end := 0, len(b)
	for start < end && isJSONSpace(b[start]) {
		start++
	}
	for end > start && isJSONSpace(b[end-1]) {
		end--
	}
	return b[start:end]
}

func isJSONSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n'
}

// Record writes ONE hs_dead_letter row for the whole failed transaction using
// the caller's transaction. Error is truncated to 1000 runes; row values are
// never logged.
func Record(ctx context.Context, tx pgx.Tx, d DeadLetter) error {
	if tx == nil {
		return errors.New("admin: record dead letter: nil tx")
	}
	if err := validateDeadLetterRows(d.Rows); err != nil {
		return err
	}
	rows := d.Rows
	if rows == nil {
		rows = []json.RawMessage{}
	}
	payload, err := json.Marshal(rows)
	if err != nil {
		return fmt.Errorf("admin: record dead letter: marshal rows: %w", err)
	}
	msg := truncateRunes(d.Error, maxDeadLetterRunes)
	if _, err := tx.Exec(ctx, adminBatchDeadLetterInsSQL,
		d.BatchID, d.CommitNo, msg, string(payload)); err != nil {
		return fmt.Errorf("admin: record dead letter for batch %s commit %d: %w", d.BatchID, d.CommitNo, err)
	}
	return nil
}

// List returns dead letters newest first, up to limit (default 50).
func List(ctx context.Context, pool *pgxpool.Pool, limit int) ([]DeadLetterRow, error) {
	if pool == nil {
		return nil, errors.New("admin: list dead letters: nil pool")
	}
	if limit <= 0 {
		limit = defaultBatchListLimit
	}
	rows, err := pool.Query(ctx, adminBatchDeadLetterListSQL, limit)
	if err != nil {
		return nil, fmt.Errorf("admin: list dead letters: %w", err)
	}
	defer rows.Close()
	return scanDeadLetters(rows)
}

// Get returns one dead letter by id.
func Get(ctx context.Context, pool *pgxpool.Pool, id int64) (DeadLetterRow, error) {
	if pool == nil {
		return DeadLetterRow{}, errors.New("admin: get dead letter: nil pool")
	}
	return getDeadLetter(ctx, pool, id)
}

func getDeadLetter(ctx context.Context, q pgxQuerier, id int64) (DeadLetterRow, error) {
	rows, err := q.Query(ctx, adminBatchDeadLetterGetSQL, id)
	if err != nil {
		return DeadLetterRow{}, fmt.Errorf("admin: get dead letter %d: %w", id, err)
	}
	defer rows.Close()
	out, err := scanDeadLetters(rows)
	if err != nil {
		return DeadLetterRow{}, err
	}
	if len(out) == 0 {
		return DeadLetterRow{}, fmt.Errorf("%w: %d", ErrDeadLetterNotFound, id)
	}
	return out[0], nil
}

func scanDeadLetters(rows pgx.Rows) ([]DeadLetterRow, error) {
	out := make([]DeadLetterRow, 0)
	for rows.Next() {
		var d DeadLetterRow
		var rawRows []byte
		var resolvedAt sql.NullTime
		var resolvedBy sql.NullString
		if err := rows.Scan(
			&d.ID, &d.At, &d.BatchID, &d.Peer, &d.Channel,
			&d.CommitNo, &d.Error, &rawRows, &d.Status, &resolvedAt, &resolvedBy,
			&d.RowCount, &d.Tables,
		); err != nil {
			return nil, fmt.Errorf("admin: scan dead letter: %w", err)
		}
		d.Rows = json.RawMessage(rawRows)
		if resolvedAt.Valid {
			t := resolvedAt.Time
			d.ResolvedAt = &t
		}
		if resolvedBy.Valid {
			v := resolvedBy.String
			d.ResolvedBy = &v
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("admin: dead letter rows: %w", err)
	}
	return out, nil
}

// OnRowError reads hs_meta key on_row_error. Missing key means block; any
// value other than block or dead_letter is an error.
func OnRowError(ctx context.Context, q pgxQuerier) (string, error) {
	if q == nil {
		return "", errors.New("admin: read on_row_error: nil querier")
	}
	var v string
	err := q.QueryRow(ctx, adminBatchOnRowErrorSQL).Scan(&v)
	if errors.Is(err, pgx.ErrNoRows) {
		return OnRowErrorBlock, nil
	}
	if err != nil {
		return "", fmt.Errorf("admin: read on_row_error: %w", err)
	}
	switch v {
	case OnRowErrorBlock, OnRowErrorDeadLetter:
		return v, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrOnRowErrorInvalid, v)
	}
}

func truncateRunes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n])
}
