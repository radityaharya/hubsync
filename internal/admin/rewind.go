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
	"hubsync/internal/logaudit"
	"hubsync/internal/logging"
	sqlfs "hubsync/sql"
)

// ErrRewindForward is returned when the rewind target is in the future.
var ErrRewindForward = errors.New("admin: rewind target is in the future")

var (
	adminRewindNodeSQL          = sqlfs.Must("admin_rewind_node.sql")
	adminRewindCursorsSQL       = sqlfs.Must("admin_rewind_cursors.sql")
	adminRewindTxnsSQL          = sqlfs.Must("admin_rewind_txns.sql")
	adminRewindDeleteBatchesSQL = sqlfs.Must("admin_rewind_delete_batches.sql")
	adminRewindSetCursorSQL     = sqlfs.Must("admin_rewind_set_cursor.sql")
)

// RewindChannel is one channel's cursor movement.
type RewindChannel struct {
	From int64
	To   int64
}

// RewindResult describes what Rewind or RewindLocal changed.
type RewindResult struct {
	Channels     map[string]RewindChannel
	BatchesReset int
	// Truncated is true when a rewound channel's requested range reached into
	// outbox history that was already purged; TruncatedChannels lists those
	// channels in sorted order so the operator can run admin backfill.
	Truncated         bool
	TruncatedChannels []string
}

// Rewind moves a spoke's cursors on the hub back to the transaction time TS
// and deletes the batches that contain transactions started at or after TS, so
// the hub re-cuts and re-sends those transactions.
//
// For each channel, the rewind point is the smallest commit_no among hs_txn
// rows with started_at >= to. The node's cursor acked_no is set to that
// commit_no - 1 when it is lower than the current acked_no, and every batch
// for that node and channel with to_no >= that commit_no (acked and unacked)
// is deleted. Channels with no such transaction are left untouched, which
// makes a repeated rewind idempotent; deleting a batch whose cursor is already
// at commit_no - 1 re-cuts it without reporting a cursor movement.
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

		type channelCandidate struct {
			channel           string
			targetCommit      int64
			oldestCommit      *int64
			oldestStarted     *time.Time
			targetDayRetained bool
		}
		var candidates []channelCandidate
		trows, err := tx.Query(ctx, adminRewindTxnsSQL, toUTC)
		if err != nil {
			return fmt.Errorf("read rewind transactions: %w", err)
		}
		for trows.Next() {
			var c channelCandidate
			if err := trows.Scan(&c.channel, &c.targetCommit, &c.oldestCommit,
				&c.oldestStarted, &c.targetDayRetained); err != nil {
				trows.Close()
				return fmt.Errorf("scan rewind transactions: %w", err)
			}
			candidates = append(candidates, c)
		}
		if err := trows.Err(); err != nil {
			trows.Close()
			return fmt.Errorf("read rewind transactions: %w", err)
		}
		trows.Close()

		for _, cand := range candidates {
			from := cursors[cand.channel]
			target := cand.targetCommit - 1
			truncated := false
			if cand.oldestStarted != nil && cand.oldestStarted.After(toUTC) &&
				!cand.targetDayRetained && cand.oldestCommit != nil {
				if *cand.oldestCommit-1 < target {
					target = *cand.oldestCommit - 1
				}
				truncated = true
			}
			moved := false
			if target < from {
				if _, err := tx.Exec(ctx, adminRewindSetCursorSQL, node, cand.channel, target, now); err != nil {
					return fmt.Errorf("set cursor for channel %s: %w", cand.channel, err)
				}
				res.Channels[cand.channel] = RewindChannel{From: from, To: target}
				moved = true
			}
			tag, err := tx.Exec(ctx, adminRewindDeleteBatchesSQL, node, cand.channel, cand.targetCommit)
			if err != nil {
				return fmt.Errorf("delete hs_batch for channel %s: %w", cand.channel, err)
			}
			res.BatchesReset += int(tag.RowsAffected())
			if truncated && moved {
				res.Truncated = true
				res.TruncatedChannels = append(res.TruncatedChannels, cand.channel)
			}
		}
		return nil
	})
	if err != nil {
		return RewindResult{}, fmt.Errorf("admin: rewind: %w", err)
	}
	sort.Strings(res.TruncatedChannels)

	slog.Default().Warn("admin: rewind",
		logging.KeyNodeID, node,
		"by", by,
		"to", toUTC.Format(time.RFC3339),
		"truncated", res.Truncated,
	)
	logaudit.Log(ctx, slog.Default(), by, "rewind.node", node, "to", toUTC.Format(time.RFC3339))
	return res, nil
}
