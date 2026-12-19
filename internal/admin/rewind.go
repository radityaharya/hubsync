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
	adminRewindBumpEpochSQL     = sqlfs.Must("admin_rewind_bump_epoch.sql")
	adminRewindBumpFloorSQL     = sqlfs.Must("admin_rewind_bump_floor.sql")
	adminRewindBumpBatchesSQL   = sqlfs.Must("admin_rewind_bump_batches.sql")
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
			channel           *string
			targetCommit      *int64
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

		var targetDayRetained bool
		seen := make(map[string]bool, len(candidates))
		for _, cand := range candidates {
			targetDayRetained = cand.targetDayRetained
			if cand.channel == nil {
				continue
			}
			ch := *cand.channel
			seen[ch] = true
			if cand.targetCommit == nil {
				if cand.oldestCommit == nil && !cand.targetDayRetained && cursors[ch] > 0 {
					res.Truncated = true
					res.TruncatedChannels = append(res.TruncatedChannels, ch)
				}
				continue
			}
			from := cursors[ch]
			target := *cand.targetCommit - 1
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
				if _, err := tx.Exec(ctx, adminRewindSetCursorSQL, node, ch, target, now); err != nil {
					return fmt.Errorf("set cursor for channel %s: %w", ch, err)
				}
				res.Channels[ch] = RewindChannel{From: from, To: target}
				moved = true
			}
			tag, err := tx.Exec(ctx, adminRewindDeleteBatchesSQL, node, ch, *cand.targetCommit)
			if err != nil {
				return fmt.Errorf("delete hs_batch for channel %s: %w", ch, err)
			}
			res.BatchesReset += int(tag.RowsAffected())
			if truncated && moved {
				res.Truncated = true
				res.TruncatedChannels = append(res.TruncatedChannels, ch)
			}
		}
		// A rewind is the operator saying "this peer may see ranges again": a
		// cursor that did not move still re-cuts old ranges when this node was
		// itself restored, so every cursor of the peer gets a new epoch and the
		// peer's position guard accepts the re-send.
		if err := bumpPeerEpochs(ctx, tx, node); err != nil {
			return err
		}
		// Report cursors whose entire outbox history is gone when the target day
		// partition is no longer attached, without moving them below zero.
		for ch, ackedNo := range cursors {
			if seen[ch] || ackedNo <= 0 || targetDayRetained {
				continue
			}
			res.Truncated = true
			res.TruncatedChannels = append(res.TruncatedChannels, ch)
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

// bumpPeerEpochs moves everything the sender will send to peer into a new
// epoch: its cursors, its unacked batches (re-served under their old ids, so a
// receiver that already applied one still answers duplicate) and the per-peer
// floor that batches of a channel without a cursor row take.
func bumpPeerEpochs(ctx context.Context, tx pgx.Tx, peer string) error {
	if _, err := tx.Exec(ctx, adminRewindBumpEpochSQL, peer); err != nil {
		return fmt.Errorf("bump epochs: %w", err)
	}
	var floor int64
	if err := tx.QueryRow(ctx, adminRewindBumpFloorSQL, peer).Scan(&floor); err != nil {
		return fmt.Errorf("bump epoch floor: %w", err)
	}
	if _, err := tx.Exec(ctx, adminRewindBumpBatchesSQL, peer, floor); err != nil {
		return fmt.Errorf("bump open batch epochs: %w", err)
	}
	return nil
}
