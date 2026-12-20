// Package outbox implements the commit-ticket cursor, batch cutter and resend
// stream described in spec section 5.
//
// M1 notes:
//   - A batch is bounded by the channel's max_rows (default 20000 when the
//     channel has no hs_channel row) and max_bytes (default 32 MiB), measured
//     as the text length of each row plus framing. Both are soft: the first transaction
//     is always taken.
//   - Next may return a batch whose routed content is empty (Stream returns 0);
//     callers may Ack such a batch without sending it.
//   - The Routing predicate SQL is appended after the fixed $1..$3 arguments
//     of the content query; its args start at $4 and are appended after
//     channel, from_no and to_no.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/db"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

const (
	defaultMaxRows        = int64(20000)
	defaultMaxBytes       = int64(32 << 20)
	defaultMaxAttempt int = 10

	// The candidate window of a cut: it starts small and grows by cutWindowGrow
	// while the window ends before max_rows or max_bytes do.
	cutWindowStart    = 256
	cutWindowGrow     = 8
	cutWindowMax      = 10000
	maxLastErrorRunes = 1000

	predicateMarker = "/* routing_predicate */"
)

var (
	// ErrBatchBlocked is returned (wrapped) by Fail when a batch has exceeded
	// MaxAttempts. The caller decides whether and how to block the peer.
	ErrBatchBlocked = errors.New("outbox: batch blocked")
	// ErrBatchNotFound is returned when a batch id does not exist.
	ErrBatchNotFound = errors.New("outbox: batch not found")
	// ErrDeliveryGap is returned (wrapped) when the cursor is behind outbox
	// history that was already purged. Active and loading peers are marked
	// needs_load (disabled and blocked statuses are preserved) so the hub can
	// answer reload_required instead of cutting or acking an empty batch that
	// would skip the missing transactions.
	ErrDeliveryGap = errors.New("outbox: delivery gap")

	errBatchConflict = errors.New("outbox: open batch conflict")
	// errCursorMoved: a rewind or reload changed the cursor between the cut's
	// read and its batch insert; the cut starts over.
	errCursorMoved = errors.New("outbox: cursor moved during cut")
)

var (
	sqlOpenBatch     = sqlfs.Must("outbox_open_batch.sql")
	sqlCutCandidates = sqlfs.Must("outbox_cut_candidates.sql")
	sqlInsertBatch   = sqlfs.Must("outbox_insert_batch.sql")
	sqlVerifyCursor  = sqlfs.Must("outbox_cut_verify_cursor.sql")
	sqlBatchContent  = sqlfs.Must("outbox_batch_content.sql")
	sqlBatchCount    = sqlfs.Must("outbox_batch_count.sql")
	sqlBatchCounts   = sqlfs.Must("outbox_batch_counts.sql")
	sqlMarkSent      = sqlfs.Must("outbox_mark_sent.sql")
	sqlBatchForAck   = sqlfs.Must("outbox_batch_for_ack.sql")
	sqlMarkAcked     = sqlfs.Must("outbox_mark_acked.sql")
	sqlCursorUpsert  = sqlfs.Must("outbox_cursor_upsert.sql")
	sqlFailBatch     = sqlfs.Must("outbox_fail_batch.sql")
	sqlBatchStatus   = sqlfs.Must("outbox_batch_status.sql")
	sqlDeliveryGap   = sqlfs.Must("outbox_delivery_gap.sql")
	sqlMarkNeedsLoad = sqlfs.Must("outbox_mark_needs_load.sql")
)

// QueryRower is the query surface needed by ReadGap; *pgxpool.Pool and
// pgx.Tx implement it.
type QueryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// GapInfo is the cursor and retained-history state used to detect a delivery
// gap (cursor behind purged history) for one peer and channel.
type GapInfo struct {
	AckedNo        int64
	HasCursor      bool
	OldestRetained *int64
	PurgeSeen      bool
	PurgedThrough  int64
}

// Gapped reports whether the cursor sits behind purged history. When the
// janitor has recorded purge watermarks, the per-channel watermark is exact:
// any purged transaction for the channel above acked_no is a gap. Before any
// purge watermark exists (an upgraded or manually damaged database), it falls
// back to comparing acked_no+1 with the oldest retained commit_no over all
// channels. Commit numbers come from one sequence shared by every channel, so a
// channel's own oldest commit_no can be above acked_no+1 without any purge
// (the lower numbers went to other channels); the global minimum cannot. A
// fresh channel with no cursor row is not treated as a gap.
func (g GapInfo) Gapped() bool {
	if g.PurgeSeen {
		return g.PurgedThrough > g.AckedNo
	}
	if g.OldestRetained == nil {
		return false
	}
	if !g.HasCursor && g.AckedNo == 0 {
		return false
	}
	return g.AckedNo+1 < *g.OldestRetained
}

// ReadGap reads the gap check inputs for peer and channel.
func ReadGap(ctx context.Context, q QueryRower, peer, channel string) (GapInfo, error) {
	if q == nil {
		return GapInfo{}, errors.New("outbox: gap check: nil queryer")
	}
	var g GapInfo
	if err := q.QueryRow(ctx, sqlDeliveryGap, peer, channel).Scan(
		&g.AckedNo, &g.HasCursor, &g.OldestRetained, &g.PurgeSeen, &g.PurgedThrough,
	); err != nil {
		return GapInfo{}, fmt.Errorf("outbox: gap check: %w", err)
	}
	return g, nil
}

func deliveryGapError(peer, channel string, g GapInfo) error {
	oldest := "none"
	if g.OldestRetained != nil {
		oldest = fmt.Sprintf("%d", *g.OldestRetained)
	}
	return fmt.Errorf("%w: peer %s channel %s acked_no %d oldest_retained %s purged_through %d",
		ErrDeliveryGap, peer, channel, g.AckedNo, oldest, g.PurgedThrough)
}

// Batch is one hs_batch row.
type Batch struct {
	ID       uuid.UUID
	Peer     string
	Channel  string
	FromNo   int64
	ToNo     int64
	Epoch    int64 // cursor epoch the batch was cut under (migration 00013)
	TxnCount int
	RowCount int
	Status   string
	Attempts int
}

// Cutter cuts, streams and acknowledges batches for one sending node.
type Cutter interface {
	Next(ctx context.Context, peer, channel string) (*Batch, error) // nil, nil = nothing to send
	Stream(ctx context.Context, b *Batch, w wire.RowWriter) (int, error)
	MarkSent(ctx context.Context, id uuid.UUID) error
	Ack(ctx context.Context, id uuid.UUID) error
	Fail(ctx context.Context, id uuid.UUID, cause error) error
}

// Predicate returns extra SQL and args appended to the content query for a
// (peer, channel). The agent-side default returns ("", nil, nil), meaning
// every row of the channel.
type Predicate func(peer, channel string) (sql string, args []any, err error)

// Options configures New.
type Options struct {
	Pool        *pgxpool.Pool
	IDs         func() uuid.UUID // default uuid.NewV7
	Clock       clock.Clock      // default clock.Real{}
	MaxAttempts int              // default 10
	Routing     Predicate        // default every row of the channel
}

type cutter struct {
	pool        *pgxpool.Pool
	ids         func() uuid.UUID
	clk         clock.Clock
	maxAttempts int
	routing     Predicate
}

// New builds a Cutter with defaults for zero-valued Options fields.
func New(o Options) Cutter {
	if o.IDs == nil {
		o.IDs = func() uuid.UUID { return uuid.Must(uuid.NewV7()) }
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	if o.MaxAttempts <= 0 {
		o.MaxAttempts = defaultMaxAttempt
	}
	if o.Routing == nil {
		o.Routing = func(peer, channel string) (string, []any, error) { return "", nil, nil }
	}
	return &cutter{
		pool:        o.Pool,
		ids:         o.IDs,
		clk:         o.Clock,
		maxAttempts: o.MaxAttempts,
		routing:     o.Routing,
	}
}

// Next returns the open (ready, sent or failed) batch for peer and channel
// unchanged, or cuts a new ready batch from the transactions after the
// cursor's acked_no. It returns (nil, nil) when there is nothing to send.
func (c *cutter) Next(ctx context.Context, peer, channel string) (*Batch, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("outbox: next: %w", err)
		}

		b, err := c.openBatch(ctx, peer, channel)
		if err == nil {
			// Check the gap even for an open batch: an empty routed batch must
			// not be acked past purged history.
			gap, gerr := ReadGap(ctx, c.pool, peer, channel)
			if gerr != nil {
				return nil, fmt.Errorf("outbox: next: %w", gerr)
			}
			if gap.Gapped() {
				return nil, c.markGap(ctx, peer, channel, gap)
			}
			return b, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("outbox: next read open batch: %w", err)
		}

		b, err = c.cut(ctx, peer, channel)
		if err == nil {
			return b, nil
		}
		if errors.Is(err, errCursorMoved) {
			continue
		}
		if !errors.Is(err, errBatchConflict) {
			return nil, err
		}

		// The partial unique index rejected our insert because another Next
		// committed an open batch first. Return that batch if it is visible.
		b, err = c.openBatch(ctx, peer, channel)
		if err == nil {
			gap, gerr := ReadGap(ctx, c.pool, peer, channel)
			if gerr != nil {
				return nil, fmt.Errorf("outbox: next: %w", gerr)
			}
			if gap.Gapped() {
				return nil, c.markGap(ctx, peer, channel, gap)
			}
			return b, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("outbox: reread open batch: %w", err)
		}
	}
}

func (c *cutter) markGap(ctx context.Context, peer, channel string, gap GapInfo) error {
	gerr := deliveryGapError(peer, channel, gap)
	err := db.InTx(ctx, c.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, sqlMarkNeedsLoad, peer); err != nil {
			return fmt.Errorf("mark node needs_load: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("%w (mark needs_load: %v)", gerr, err)
	}
	return gerr
}

func (c *cutter) openBatch(ctx context.Context, peer, channel string) (*Batch, error) {
	var b Batch
	err := c.pool.QueryRow(ctx, sqlOpenBatch, peer, channel).Scan(
		&b.ID, &b.Peer, &b.Channel, &b.FromNo, &b.ToNo,
		&b.TxnCount, &b.RowCount, &b.Status, &b.Attempts, &b.Epoch,
	)
	if err != nil {
		return nil, err
	}
	return &b, nil
}

// candidateRead is what one run of the candidate query yields.
type candidateRead struct {
	ackedNo, lastNo, lastRows int64
	count                     int
	gap                       GapInfo
	// windowSpent: every candidate of the window fit under max_rows and
	// max_bytes, so the transactions after the window were not looked at.
	windowSpent bool
}

func (c *cutter) readCandidates(ctx context.Context, tx pgx.Tx, peer, channel string, window int) (candidateRead, error) {
	var cr candidateRead
	rows, err := tx.Query(ctx, sqlCutCandidates, peer, channel, window)
	if err != nil {
		return cr, fmt.Errorf("outbox: candidate query: %w", err)
	}
	defer rows.Close()

	maxRows, maxBytes := defaultMaxRows, defaultMaxBytes
	returned := 0
	limited := false
	for rows.Next() {
		var chMaxRows, chMaxBytes, commitNo, rowsSoFar, bytesSoFar *int64
		if err := rows.Scan(&cr.ackedNo, &chMaxRows, &chMaxBytes,
			&cr.gap.OldestRetained, &cr.gap.HasCursor, &cr.gap.PurgeSeen, &cr.gap.PurgedThrough,
			&commitNo, &rowsSoFar, &bytesSoFar); err != nil {
			return cr, fmt.Errorf("outbox: scan candidate: %w", err)
		}
		cr.gap.AckedNo = cr.ackedNo
		if chMaxRows != nil {
			maxRows = *chMaxRows
		}
		if chMaxBytes != nil {
			maxBytes = *chMaxBytes
		}
		if commitNo == nil { // no candidate after the cursor
			break
		}
		returned++
		// Always take at least the first transaction, however large.
		if cr.count > 0 && (*rowsSoFar > maxRows || (bytesSoFar != nil && *bytesSoFar > maxBytes)) {
			limited = true
			break
		}
		cr.lastNo = *commitNo
		cr.lastRows = *rowsSoFar
		cr.count++
	}
	if err := rows.Err(); err != nil {
		return cr, fmt.Errorf("outbox: candidate rows: %w", err)
	}
	cr.windowSpent = !limited && returned >= window
	return cr, nil
}

func (c *cutter) cut(ctx context.Context, peer, channel string) (*Batch, error) {
	var out *Batch
	var gap *GapInfo
	err := db.InTx(ctx, c.pool, func(tx pgx.Tx) error {
		// One statement returns the cursor, max_rows, gap inputs and candidates
		// (sql/outbox_cut_candidates.sql). The gap is re-checked in this same
		// transaction so a concurrent purge or rewind cannot leave a batch that
		// skips purged history.
		var cr candidateRead
		for window := cutWindowStart; ; window = min(window*cutWindowGrow, cutWindowMax) {
			var err error
			if cr, err = c.readCandidates(ctx, tx, peer, channel, window); err != nil {
				return err
			}
			// A window that ran out before a limit may hide more transactions
			// that still fit; a gap or the end of the backlog needs no more.
			if !cr.windowSpent || window >= cutWindowMax || cr.gap.Gapped() {
				break
			}
		}
		ackedNo, lastNo, lastRows, count, g := cr.ackedNo, cr.lastNo, cr.lastRows, cr.count, cr.gap

		if g.Gapped() {
			gap = &g
			if _, err := tx.Exec(ctx, sqlMarkNeedsLoad, peer); err != nil {
				return fmt.Errorf("outbox: mark node needs_load: %w", err)
			}
			return nil
		}

		if count == 0 {
			return nil
		}

		id := c.ids()
		rec := &Batch{
			ID:       id,
			Peer:     peer,
			Channel:  channel,
			FromNo:   ackedNo,
			ToNo:     lastNo,
			TxnCount: count,
			RowCount: int(lastRows),
			Status:   "ready",
			Attempts: 0,
		}
		if err := tx.QueryRow(ctx, sqlInsertBatch,
			rec.ID, rec.Peer, rec.Channel, rec.FromNo, rec.ToNo,
			rec.TxnCount, rec.RowCount, c.clk.Now(),
		).Scan(&rec.Epoch); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "hs_batch_one_open" {
				return errBatchConflict
			}
			return fmt.Errorf("outbox: insert batch: %w", err)
		}
		// Lock the cursor now that the batch is in, so a rewind or reload either
		// waits for this cut (and deletes the batch) or has committed and shows.
		var curNo int64
		switch err := tx.QueryRow(ctx, sqlVerifyCursor, peer, channel).Scan(&curNo); {
		case errors.Is(err, pgx.ErrNoRows):
			if g.HasCursor {
				return errCursorMoved
			}
		case err != nil:
			return fmt.Errorf("outbox: verify cursor: %w", err)
		case !g.HasCursor || curNo != ackedNo:
			return errCursorMoved
		}
		out = rec
		return nil
	})
	if err != nil {
		return nil, err
	}
	if gap != nil {
		return nil, deliveryGapError(peer, channel, *gap)
	}
	return out, nil
}

// StreamCounts holds post-routing row and transaction counts for a batch.
type StreamCounts struct {
	Rows int
	Txns int
}

type batchExecQuerier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type atomicStreamer interface {
	streamAtomic(ctx context.Context, b *Batch, fn func(counts StreamCounts, markSent func() error, stream func(wire.RowWriter) (int, error)) error) error
}

// SupportsStreamAtomic reports whether c implements atomic count+markSent+stream
// in a single REPEATABLE READ transaction without acquiring a second pool connection.
func SupportsStreamAtomic(c Cutter) bool {
	_, ok := c.(atomicStreamer)
	return ok
}

// StreamAtomic counts, optionally marks sent, and streams a batch inside one
// REPEATABLE READ transaction using a single evaluation of the routing
// predicate. Callers must use the provided markSent callback instead of
// calling MarkSent on the outer Cutter to avoid nested pool acquisition.
// If markSent is not called (for example on an empty routed batch), the
// transaction performs no writes.
func StreamAtomic(ctx context.Context, c Cutter, b *Batch, fn func(counts StreamCounts, markSent func() error, stream func(wire.RowWriter) (int, error)) error) error {
	s, ok := c.(atomicStreamer)
	if !ok {
		return errors.New("outbox: cutter does not support StreamAtomic")
	}
	return s.streamAtomic(ctx, b, fn)
}

func (c *cutter) streamAtomic(ctx context.Context, b *Batch, fn func(counts StreamCounts, markSent func() error, stream func(wire.RowWriter) (int, error)) error) error {
	if b == nil {
		return errors.New("outbox: stream atomic: nil batch")
	}
	if fn == nil {
		return errors.New("outbox: stream atomic: nil callback")
	}
	predSQL, predArgs, err := c.routing(b.Peer, b.Channel)
	if err != nil {
		return fmt.Errorf("outbox: stream atomic predicate: %w", err)
	}
	countsQuery := withPredicate(sqlBatchCounts, predSQL)
	contentQuery := withPredicate(sqlBatchContent, predSQL)
	args := make([]any, 0, 3+len(predArgs))
	args = append(args, b.Channel, b.FromNo, b.ToNo)
	args = append(args, predArgs...)

	return db.InTxOpts(ctx, c.pool,
		pgx.TxOptions{IsoLevel: pgx.RepeatableRead},
		func(tx pgx.Tx) error {
			var rowCount, txnCount int64
			if err := tx.QueryRow(ctx, countsQuery, args...).Scan(&rowCount, &txnCount); err != nil {
				return fmt.Errorf("outbox: counts query: %w", err)
			}
			closed := false
			defer func() { closed = true }()
			markSent := func() error {
				if closed {
					return errors.New("outbox: markSent called after callback returned")
				}
				return markSentOn(ctx, tx, b.ID)
			}
			stream := func(w wire.RowWriter) (int, error) {
				if closed {
					return 0, errors.New("outbox: stream called after callback returned")
				}
				if w == nil {
					return 0, errors.New("outbox: stream: nil row writer")
				}
				return streamBatchRows(ctx, tx, contentQuery, args, w)
			}
			return fn(StreamCounts{Rows: int(rowCount), Txns: int(txnCount)}, markSent, stream)
		})
}

func streamBatchRows(ctx context.Context, tx pgx.Tx, query string, args []any, w wire.RowWriter) (int, error) {
	written := 0
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("outbox: content query: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var commitNo, seq int64
		var origin, tableName, op string
		var pk, rowData []byte
		if err := rows.Scan(&commitNo, &seq, &origin, &tableName, &op, &pk, &rowData); err != nil {
			return written, fmt.Errorf("outbox: scan content row: %w", err)
		}
		row := wire.Row{
			C:      commitNo,
			Seq:    seq,
			Origin: origin,
			T:      tableName,
			Op:     op,
			PK:     json.RawMessage(pk),
			Row:    json.RawMessage(rowData),
		}
		if err := w.WriteRow(&row); err != nil {
			return written, fmt.Errorf("outbox: write row: %w", err)
		}
		written++
	}
	if err := rows.Err(); err != nil {
		return written, fmt.Errorf("outbox: content rows: %w", err)
	}
	return written, nil
}

// Stream runs the batch content query in one REPEATABLE READ, read-only
// transaction and writes each row to w without building the batch in memory.
// It returns the number of rows written.
func (c *cutter) Stream(ctx context.Context, b *Batch, w wire.RowWriter) (int, error) {
	if b == nil {
		return 0, errors.New("outbox: stream: nil batch")
	}
	if w == nil {
		return 0, errors.New("outbox: stream: nil row writer")
	}
	predSQL, predArgs, err := c.routing(b.Peer, b.Channel)
	if err != nil {
		return 0, fmt.Errorf("outbox: stream predicate: %w", err)
	}
	query := withPredicate(sqlBatchContent, predSQL)
	args := make([]any, 0, 3+len(predArgs))
	args = append(args, b.Channel, b.FromNo, b.ToNo)
	args = append(args, predArgs...)

	written := 0
	err = db.InTxOpts(ctx, c.pool,
		pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly},
		func(tx pgx.Tx) error {
			n, qerr := streamBatchRows(ctx, tx, query, args, w)
			written = n
			return qerr
		})
	if err != nil {
		return written, err
	}
	return written, nil
}

func (c *cutter) countRows(ctx context.Context, b *Batch) (int, error) {
	if b == nil {
		return 0, errors.New("outbox: count rows: nil batch")
	}
	predSQL, predArgs, err := c.routing(b.Peer, b.Channel)
	if err != nil {
		return 0, fmt.Errorf("outbox: count rows predicate: %w", err)
	}
	query := withPredicate(sqlBatchCount, predSQL)
	args := make([]any, 0, 3+len(predArgs))
	args = append(args, b.Channel, b.FromNo, b.ToNo)
	args = append(args, predArgs...)

	var count int64
	err = db.InTxOpts(ctx, c.pool,
		pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly},
		func(tx pgx.Tx) error {
			if err := tx.QueryRow(ctx, query, args...).Scan(&count); err != nil {
				return fmt.Errorf("outbox: count query: %w", err)
			}
			return nil
		})
	if err != nil {
		return 0, err
	}
	return int(count), nil
}

// CountRows runs the batch content query as count(*) inside one REPEATABLE
// READ transaction. The sender uses it for the header row_count (spec S2).
func CountRows(ctx context.Context, c Cutter, b *Batch) (int, error) {
	counter, ok := c.(interface {
		countRows(context.Context, *Batch) (int, error)
	})
	if !ok {
		return 0, errors.New("outbox: cutter does not support CountRows")
	}
	return counter.countRows(ctx, b)
}

// MarkSent moves a ready, sent or failed batch to status sent. Attempts is
// unchanged.
func (c *cutter) MarkSent(ctx context.Context, id uuid.UUID) error {
	return markSentOn(ctx, c.pool, id)
}

func markSentOn(ctx context.Context, q batchExecQuerier, id uuid.UUID) error {
	tag, err := q.Exec(ctx, sqlMarkSent, id)
	if err != nil {
		return fmt.Errorf("outbox: mark sent: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return notOpenOn(ctx, q, id, "mark sent")
	}
	return nil
}

// Ack marks the batch acked and advances the cursor to its to_no in one
// transaction. Acking an already acked batch is a no-op success; an unknown
// id is an error.
func (c *cutter) Ack(ctx context.Context, id uuid.UUID) error {
	var gap *GapInfo
	var gapPeer, gapChannel string
	err := db.InTx(ctx, c.pool, func(tx pgx.Tx) error {
		var peer, channel, status string
		var toNo int64
		var g GapInfo
		err := tx.QueryRow(ctx, sqlBatchForAck, id).Scan(
			&peer, &channel, &toNo, &status,
			&g.AckedNo, &g.HasCursor,
			&g.OldestRetained, &g.PurgeSeen, &g.PurgedThrough,
		)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: %s", ErrBatchNotFound, id)
		}
		if err != nil {
			return fmt.Errorf("outbox: ack read batch %s: %w", id, err)
		}
		if status == "acked" {
			return nil
		}
		if g.Gapped() {
			gap = &g
			gapPeer, gapChannel = peer, channel
			if _, err := tx.Exec(ctx, sqlMarkNeedsLoad, peer); err != nil {
				return fmt.Errorf("outbox: mark node needs_load: %w", err)
			}
			return nil
		}
		now := c.clk.Now()
		if _, err := tx.Exec(ctx, sqlMarkAcked, id, now); err != nil {
			return fmt.Errorf("outbox: mark batch %s acked: %w", id, err)
		}
		if _, err := tx.Exec(ctx, sqlCursorUpsert, peer, channel, toNo, now); err != nil {
			return fmt.Errorf("outbox: advance cursor: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if gap != nil {
		return deliveryGapError(gapPeer, gapChannel, *gap)
	}
	return nil
}

// Fail increments attempts, stores the truncated cause text and marks the
// batch failed. When attempts exceed MaxAttempts it returns ErrBatchBlocked
// wrapped; blocking the peer is left to the caller.
func (c *cutter) Fail(ctx context.Context, id uuid.UUID, cause error) error {
	lastError := lastErrorText(cause)
	var attempts int
	err := c.pool.QueryRow(ctx, sqlFailBatch, id, lastError).Scan(&attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return c.notOpen(ctx, id, "fail")
	}
	if err != nil {
		return fmt.Errorf("outbox: fail batch %s: %w", id, err)
	}
	if attempts > c.maxAttempts {
		return fmt.Errorf("outbox: batch %s blocked after %d attempts: %w", id, attempts, ErrBatchBlocked)
	}
	return nil
}

func (c *cutter) notOpen(ctx context.Context, id uuid.UUID, op string) error {
	return notOpenOn(ctx, c.pool, id, op)
}

func notOpenOn(ctx context.Context, q batchExecQuerier, id uuid.UUID, op string) error {
	var status string
	err := q.QueryRow(ctx, sqlBatchStatus, id).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: %s", ErrBatchNotFound, id)
	}
	if err != nil {
		return fmt.Errorf("outbox: %s batch %s: read status: %w", op, id, err)
	}
	return fmt.Errorf("outbox: %s batch %s: status %s is not open", op, id, status)
}

func withPredicate(tmpl, pred string) string {
	return strings.Replace(tmpl, predicateMarker, pred, 1)
}

// lastErrorText renders cause for hs_batch.last_error. The text can come from a
// peer (a decoded error envelope), and PostgreSQL text rejects NUL and invalid
// UTF-8, which would make the UPDATE fail and lose the recorded attempt.
func lastErrorText(cause error) string {
	if cause == nil {
		return ""
	}
	return truncateRunes(strings.ToValidUTF8(strings.ReplaceAll(cause.Error(), "\x00", ""), "\uFFFD"), maxLastErrorRunes)
}

func truncateRunes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n])
}
