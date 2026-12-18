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
	adminDeadLetterLockSQL      = sqlfs.Must("admin_deadletter_lock.sql")
	adminDeadLetterUnlockSQL    = sqlfs.Must("admin_deadletter_unlock.sql")
	adminDeadLetterXactLockSQL  = sqlfs.Must("admin_deadletter_xact_lock.sql")
	adminDeadLetterTableSQL     = sqlfs.Must("admin_capture_hs_table.sql")

	// deadLetterReplayNamespace is a fixed UUIDv5 namespace used to derive a
	// deterministic replay batch_id per dead letter so hs_applied_batch
	// deduplicates retries after a crash between ap.Apply and resolveDeadLetter.
	deadLetterReplayNamespace = uuid.MustParse("c3d4e5f6-7a8b-4c9d-8e0f-1a2b3c4d5e6f")
)

const (
	DeadLetterPending   = "pending"
	DeadLetterReplayed  = "replayed"
	DeadLetterDiscarded = "discarded"
)

func deadLetterReplayBatchID(id int64, origBatchID uuid.UUID) uuid.UUID {
	return uuid.NewSHA1(deadLetterReplayNamespace, []byte(fmt.Sprintf("deadletter:%d:%s", id, origBatchID)))
}

// ReplayDeadLetter re-applies the stored transaction through the normal
// applier path with a deterministic replay batch id derived from the dead
// letter id (so hs_applied_batch does not treat it as a duplicate of the
// original batch, while crash retries remain idempotent). Concurrent replays
// and discards of the same dead letter are serialized with an advisory lock.
// On success the dead letter is marked replayed with the operator identity. A
// transaction that still fails leaves the dead letter pending and returns the
// error.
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

	// Serialize concurrent replays and discards of the same dead letter across
	// both transactions (ap.Apply and resolveDeadLetter).
	lockConn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("admin: replay dead letter %d: acquire lock conn: %w", id, err)
	}
	if _, err := lockConn.Exec(ctx, adminDeadLetterLockSQL, id); err != nil {
		// Close the connection before releasing so a cancelled context cannot
		// return a connection still holding a session advisory lock to the pool.
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = lockConn.Conn().Close(closeCtx)
		cancel()
		lockConn.Release()
		return fmt.Errorf("admin: replay dead letter %d: lock: %w", id, err)
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, uerr := lockConn.Exec(unlockCtx, adminDeadLetterUnlockSQL, id); uerr != nil {
			_ = lockConn.Conn().Close(unlockCtx)
		}
		lockConn.Release()
	}()

	row, err := getDeadLetter(ctx, lockConn, id)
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
		err := lockConn.QueryRow(ctx, adminDeadLetterTableSQL, rows[0].T).Scan(&channel, &mode, &pkCols)
		if err != nil {
			return fmt.Errorf("admin: replay dead letter %d: resolve channel for %s: %w", id, rows[0].T, err)
		}
	}

	var localNode string
	var hasHubNode, hasHubCursor bool
	if err := lockConn.QueryRow(ctx, adminIdentitySQL).Scan(&localNode, &hasHubNode, &hasHubCursor); err != nil {
		return fmt.Errorf("admin: replay dead letter %d: identify local node: %w", id, err)
	}
	isHub := localNode == "hub"

	peer := row.Peer
	if peer == "" {
		if isHub {
			if rows[0].Origin != "" && rows[0].Origin != "hub" {
				peer = rows[0].Origin
			} else {
				return fmt.Errorf("admin: replay dead letter %d: cannot determine pushing peer", id)
			}
		} else {
			peer = "hub"
		}
	}
	fromNo := int64(0)
	toNo := int64(1)
	if row.CommitNo > 0 {
		fromNo = row.CommitNo - 1
		toNo = row.CommitNo
	}
	h := wire.Header{
		BatchID:       deadLetterReplayBatchID(id, row.BatchID),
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

	ap, err := apply.New(apply.Options{
		Pool:          pool,
		Clock:         clk,
		Logger:        slog.Default(),
		Relay:         isHub,
		EnforceRoutes: isHub,
		MaxFutureSkew: maxFutureSkew,
		OnRowError:    func(context.Context, pgx.Tx) (string, error) { return OnRowErrorBlock, nil },
	})
	if err != nil {
		return fmt.Errorf("admin: replay dead letter %d: applier: %w", id, err)
	}
	res, err := ap.Apply(ctx, peer, wire.NewDecoder(bytes.NewReader(buf.Bytes())))
	if err != nil {
		return fmt.Errorf("admin: replay dead letter %d: %w", id, err)
	}
	if err := resolveDeadLetter(ctx, lockConn, id, DeadLetterReplayed, by, clk.Now().UTC(), false); err != nil {
		return fmt.Errorf("admin: replay dead letter %d: %w", id, err)
	}
	slog.Default().Info("admin: dead letter replayed",
		logging.KeyBatchID, row.BatchID.String(), "dead_letter_id", id, "by", by, "duplicate", res == apply.Duplicate)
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
	if err := resolveDeadLetter(ctx, pool, id, DeadLetterDiscarded, by, clk.Now().UTC(), true); err != nil {
		return fmt.Errorf("admin: discard dead letter %d: %w", id, err)
	}
	slog.Default().Warn("admin: dead letter discarded",
		"dead_letter_id", id, "by", by)
	return nil
}

func resolveDeadLetter(ctx context.Context, b db.TxBeginner, id int64, status, by string, at time.Time, acquireLock bool) error {
	return db.InTx(ctx, b, func(tx pgx.Tx) error {
		if acquireLock {
			if _, err := tx.Exec(ctx, adminDeadLetterXactLockSQL, id); err != nil {
				return fmt.Errorf("lock dead letter: %w", err)
			}
		}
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
