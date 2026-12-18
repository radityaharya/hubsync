package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/db"
	"hubsync/internal/logging"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

var (
	// ErrDeadLetterResolved is returned when replaying or discarding a dead
	// letter that is no longer pending.
	ErrDeadLetterResolved = errors.New("admin: dead letter already resolved")

	adminDeadLetterForUpdateSQL = sqlfs.Must("admin_deadletter_for_update.sql")
	adminDeadLetterResolveSQL   = sqlfs.Must("admin_deadletter_resolve.sql")
	adminDeadLetterTableSQL     = sqlfs.Must("admin_capture_hs_table.sql")
)

const (
	DeadLetterPending   = "pending"
	DeadLetterReplayed  = "replayed"
	DeadLetterDiscarded = "discarded"
)

// ReplayDeadLetter re-applies the stored transaction through the normal
// applier path with a fresh batch id (so hs_applied_batch does not treat it as
// a duplicate of the original batch). On success the dead letter is marked
// replayed with the operator identity. A transaction that still fails leaves
// the dead letter pending and returns the error.
func ReplayDeadLetter(ctx context.Context, pool *pgxpool.Pool, id int64, by string, clk clock.Clock) error {
	return ReplayDeadLetterWithSkew(ctx, pool, id, by, clk, 0)
}

// ReplayDeadLetterWithSkew is ReplayDeadLetter with the hub's
// lww_max_future_skew guard applied to the replayed rows, as on /v1/push.
func ReplayDeadLetterWithSkew(ctx context.Context, pool *pgxpool.Pool, id int64, by string, clk clock.Clock, maxFutureSkew time.Duration) error {
	if pool == nil {
		return errors.New("admin: replay dead letter: nil pool")
	}
	if clk == nil {
		clk = clock.Real{}
	}
	row, err := Get(ctx, pool, id)
	if err != nil {
		return fmt.Errorf("admin: replay dead letter %d: %w", id, err)
	}
	if row.Status != "" && row.Status != DeadLetterPending {
		return fmt.Errorf("%w: %d (%s)", ErrDeadLetterResolved, id, row.Status)
	}
	var rows []wire.Row
	if err := json.Unmarshal(row.Rows, &rows); err != nil {
		return fmt.Errorf("admin: replay dead letter %d: parse rows: %w", id, err)
	}
	if len(rows) == 0 {
		return fmt.Errorf("admin: replay dead letter %d: no rows stored", id)
	}

	channel := row.Channel
	if channel == "" {
		var mode string
		var pkCols []string
		err := pool.QueryRow(ctx, adminDeadLetterTableSQL, rows[0].T).Scan(&channel, &mode, &pkCols)
		if err != nil {
			return fmt.Errorf("admin: replay dead letter %d: resolve channel for %s: %w", id, rows[0].T, err)
		}
	}
	peer := row.Peer
	if peer == "" {
		peer = "hub"
	}
	fromNo := int64(0)
	toNo := int64(1)
	if row.CommitNo > 0 {
		fromNo = row.CommitNo - 1
		toNo = row.CommitNo
	}
	h := wire.Header{
		BatchID:       uuid.New(),
		Node:          peer,
		Channel:       channel,
		SchemaVersion: 1,
		FromNo:        fromNo,
		ToNo:          toNo,
		TxnCount:      1,
		RowCount:      len(rows),
	}
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	if err := enc.WriteHeader(&h); err != nil {
		return fmt.Errorf("admin: replay dead letter %d: encode header: %w", id, err)
	}
	for i := range rows {
		if err := enc.WriteRow(&rows[i]); err != nil {
			return fmt.Errorf("admin: replay dead letter %d: encode row %d: %w", id, i+1, err)
		}
	}
	if err := enc.Flush(); err != nil {
		return fmt.Errorf("admin: replay dead letter %d: flush batch: %w", id, err)
	}

	var localNode string
	var hasHubNode, hasHubCursor bool
	if err := pool.QueryRow(ctx, adminIdentitySQL).Scan(&localNode, &hasHubNode, &hasHubCursor); err != nil {
		return fmt.Errorf("admin: replay dead letter %d: identify local node: %w", id, err)
	}
	isHub := localNode == "hub"
	ap, err := apply.New(apply.Options{
		Pool:          pool,
		Clock:         clk,
		Logger:        slog.Default(),
		Relay:         isHub,
		EnforceRoutes: isHub && row.Peer != "",
		MaxFutureSkew: maxFutureSkew,
		OnRowError:    func(context.Context, pgx.Tx) (string, error) { return OnRowErrorBlock, nil },
	})
	if err != nil {
		return fmt.Errorf("admin: replay dead letter %d: applier: %w", id, err)
	}
	if _, err := ap.Apply(ctx, peer, wire.NewDecoder(bytes.NewReader(buf.Bytes()))); err != nil {
		return fmt.Errorf("admin: replay dead letter %d: %w", id, err)
	}
	if err := resolveDeadLetter(ctx, pool, id, DeadLetterReplayed, by, clk.Now().UTC()); err != nil {
		return fmt.Errorf("admin: replay dead letter %d: %w", id, err)
	}
	slog.Default().Info("admin: dead letter replayed",
		logging.KeyBatchID, row.BatchID.String(), "dead_letter_id", id, "by", by)
	return nil
}

// DiscardDeadLetter marks a pending dead letter discarded and records who did it.
func DiscardDeadLetter(ctx context.Context, pool *pgxpool.Pool, id int64, by string, clk clock.Clock) error {
	if pool == nil {
		return errors.New("admin: discard dead letter: nil pool")
	}
	if clk == nil {
		clk = clock.Real{}
	}
	if err := resolveDeadLetter(ctx, pool, id, DeadLetterDiscarded, by, clk.Now().UTC()); err != nil {
		return fmt.Errorf("admin: discard dead letter %d: %w", id, err)
	}
	slog.Default().Warn("admin: dead letter discarded",
		"dead_letter_id", id, "by", by)
	return nil
}

func resolveDeadLetter(ctx context.Context, pool *pgxpool.Pool, id int64, status, by string, at time.Time) error {
	return db.InTx(ctx, pool, func(tx pgx.Tx) error {
		var current string
		err := tx.QueryRow(ctx, adminDeadLetterForUpdateSQL, id).Scan(&current)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: %d", ErrDeadLetterNotFound, id)
		}
		if err != nil {
			return fmt.Errorf("read dead letter: %w", err)
		}
		if current != DeadLetterPending {
			return fmt.Errorf("%w: %d (%s)", ErrDeadLetterResolved, id, current)
		}
		tag, err := tx.Exec(ctx, adminDeadLetterResolveSQL, id, status, at, by)
		if err != nil {
			return fmt.Errorf("resolve dead letter: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("%w: %d", ErrDeadLetterResolved, id)
		}
		return nil
	})
}
