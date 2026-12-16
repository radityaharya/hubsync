package admin

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/db"
	"hubsync/internal/logging"
	sqlfs "hubsync/sql"
)

// ErrRewindForward is returned when the rewind target is in the future.
var ErrRewindForward = errors.New("admin: rewind target is in the future")

// ErrNodeNotFound is returned when rewind names an unknown node or the hub.
var ErrNodeNotFound = errors.New("admin: node not found")

var (
	adminRewindNodeSQL          = sqlfs.Must("admin_rewind_node.sql")
	adminRewindCursorsSQL       = sqlfs.Must("admin_rewind_cursors.sql")
	adminRewindDeleteBatchesSQL = sqlfs.Must("admin_rewind_delete_batches.sql")
	adminRewindSetCursorSQL     = sqlfs.Must("admin_rewind_set_cursor.sql")
)

// RewindChannel is one channel's cursor movement.
type RewindChannel struct {
	From int64
	To   int64
}

// RewindResult describes what Rewind changed.
type RewindResult struct {
	Channels     map[string]RewindChannel
	BatchesReset int
}

// Rewind moves a spoke's cursors on the hub back to TS and deletes the batches
// created at or after TS for that peer, so the hub re-cuts and re-sends the
// transactions after the rewind point.
//
// hs_txn has no timestamp column (only the day date), so the rewind point is
// derived from hs_batch.created_at: for each channel, the node's cursor
// acked_no is set to the from_no of the earliest batch for (node, channel)
// with created_at >= to, and every batch for that peer and channel with
// created_at >= to is deleted (acked and unacked rows alike). Channels with no
// such batch are left untouched, which makes a repeated rewind idempotent.
// The node's status is not changed. Rewind runs in one transaction and logs a
// WARN line with by, node and to.
func Rewind(ctx context.Context, pool *pgxpool.Pool, node string, to time.Time, by string) (RewindResult, error) {
	if to.After(clock.Real{}.Now()) {
		return RewindResult{}, fmt.Errorf("%w: %s", ErrRewindForward, to.UTC().Format(time.RFC3339))
	}
	if node == "" || node == "hub" {
		return RewindResult{}, fmt.Errorf("%w: %s", ErrNodeNotFound, node)
	}
	if pool == nil {
		return RewindResult{}, errors.New("admin: rewind: nil pool")
	}

	now := clock.Real{}.Now()
	toUTC := to.UTC()
	res := RewindResult{Channels: map[string]RewindChannel{}}
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		res = RewindResult{Channels: map[string]RewindChannel{}}

		var group string
		err := tx.QueryRow(ctx, adminRewindNodeSQL, node).Scan(&group)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: %s", ErrNodeNotFound, node)
		}
		if err != nil {
			return fmt.Errorf("read hs_node: %w", err)
		}
		if group != "store" {
			return fmt.Errorf("%w: %s", ErrNodeNotFound, node)
		}

		cursors := make(map[string]int64)
		crows, err := tx.Query(ctx, adminRewindCursorsSQL, node)
		if err != nil {
			return fmt.Errorf("read hs_cursor: %w", err)
		}
		for crows.Next() {
			var channel string
			var ackedNo int64
			if err := crows.Scan(&channel, &ackedNo); err != nil {
				crows.Close()
				return fmt.Errorf("scan hs_cursor: %w", err)
			}
			cursors[channel] = ackedNo
		}
		if err := crows.Err(); err != nil {
			crows.Close()
			return fmt.Errorf("read hs_cursor: %w", err)
		}
		crows.Close()

		type deletedChannel struct {
			minFromNo int64
			count     int
		}
		deleted := make(map[string]*deletedChannel)
		drows, err := tx.Query(ctx, adminRewindDeleteBatchesSQL, node, toUTC)
		if err != nil {
			return fmt.Errorf("delete hs_batch: %w", err)
		}
		for drows.Next() {
			var channel string
			var fromNo int64
			if err := drows.Scan(&channel, &fromNo); err != nil {
				drows.Close()
				return fmt.Errorf("scan deleted hs_batch: %w", err)
			}
			agg := deleted[channel]
			if agg == nil {
				agg = &deletedChannel{minFromNo: fromNo}
				deleted[channel] = agg
			} else if fromNo < agg.minFromNo {
				agg.minFromNo = fromNo
			}
			agg.count++
		}
		if err := drows.Err(); err != nil {
			drows.Close()
			return fmt.Errorf("delete hs_batch: %w", err)
		}
		drows.Close()

		channels := make([]string, 0, len(deleted))
		for channel := range deleted {
			channels = append(channels, channel)
		}
		sort.Strings(channels)
		for _, channel := range channels {
			agg := deleted[channel]
			if _, err := tx.Exec(ctx, adminRewindSetCursorSQL, node, channel, agg.minFromNo, now); err != nil {
				return fmt.Errorf("set cursor for channel %s: %w", channel, err)
			}
			res.Channels[channel] = RewindChannel{From: cursors[channel], To: agg.minFromNo}
			res.BatchesReset += agg.count
		}
		return nil
	})
	if err != nil {
		return RewindResult{}, fmt.Errorf("admin: rewind: %w", err)
	}

	slog.Default().Warn("admin: rewind",
		logging.KeyNodeID, node,
		"by", by,
		"to", toUTC.Format(time.RFC3339),
	)
	return res, nil
}
