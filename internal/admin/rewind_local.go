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

// ErrNotSpoke is returned when RewindLocal runs against a database that is
// not a spoke (for example the hub's own database).
var ErrNotSpoke = errors.New("admin: rewind --local requires a spoke database")

var (
	adminRewindLocalIdentitySQL      = sqlfs.Must("admin_rewind_local_identity.sql")
	adminRewindLocalCursorsSQL       = sqlfs.Must("admin_rewind_local_cursors.sql")
	adminRewindLocalTxnsSQL          = sqlfs.Must("admin_rewind_local_txns.sql")
	adminRewindLocalDeleteBatchesSQL = sqlfs.Must("admin_rewind_local_delete_batches.sql")
	adminRewindLocalSetCursorSQL     = sqlfs.Must("admin_rewind_local_set_cursor.sql")
)

// RewindLocal rewinds a spoke's own push cursor (hs_cursor peer 'hub') to the
// transaction time TS so the spoke re-pushes its changes to the hub after a
// hub restore. It runs in one transaction on the spoke's database.
//
// Database check: the local node is taken from hubsync.node_id (or
// hs_meta.node_id). A database is refused with ErrNotSpoke when it carries the
// hub node row or local node 'hub', when the local node's hs_node row has a
// non-store group, or when there is neither a store self row nor an
// hs_cursor(peer='hub') row. This rejects the hub database and an
// uninitialised database before any cursor is touched.
//
// For every channel with an hs_cursor(peer='hub') row, the rewind point is the
// smallest commit_no among retained hs_txn rows with started_at >= to. The
// cursor's acked_no is set to that commit_no - 1 when lower than the current
// acked_no, and every hs_batch row for peer 'hub' and that channel with
// to_no >= that commit_no is deleted so the cutter re-cuts from the new
// cursor. Channels with no such transaction are left untouched.
//
// Retention: if the requested TS predates all retained transactions and the
// daily hs_txn partition covering TS is gone (so rows at or after TS may have
// been purged), the cursor is clamped to the oldest retained commit_no - 1,
// Truncated is set, and the channel is listed in TruncatedChannels so the CLI
// warns the operator to run admin backfill for the older rows. The cursor is
// never moved below history that is gone without that warning.
func RewindLocal(ctx context.Context, pool *pgxpool.Pool, to time.Time, by string) (RewindResult, error) {
	if to.After(clock.Real{}.Now()) {
		return RewindResult{}, fmt.Errorf("%w: %s", ErrRewindForward, to.UTC().Format(time.RFC3339))
	}
	if pool == nil {
		return RewindResult{}, errors.New("admin: rewind --local: nil pool")
	}

	now := clock.Real{}.Now()
	toUTC := to.UTC()
	res := RewindResult{Channels: map[string]RewindChannel{}}
	var localNode string
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		res = RewindResult{Channels: map[string]RewindChannel{}}
		localNode = ""

		var hasHubNode, hasHubCursor bool
		if err := tx.QueryRow(ctx, adminRewindLocalIdentitySQL).
			Scan(&localNode, &hasHubNode, &hasHubCursor); err != nil {
			return fmt.Errorf("identify local node: %w", err)
		}
		if localNode == "hub" || hasHubNode {
			return fmt.Errorf("%w: this is the hub database, not a spoke", ErrNotSpoke)
		}
		spoke := false
		if localNode != "" {
			var group string
			err := tx.QueryRow(ctx, adminRewindNodeSQL, localNode).Scan(&group)
			switch {
			case err == nil:
				if group != "store" {
					return fmt.Errorf("%w: local node %s has group %q", ErrNotSpoke, localNode, group)
				}
				spoke = true
			case errors.Is(err, pgx.ErrNoRows):
			default:
				return fmt.Errorf("read local hs_node row: %w", err)
			}
		}
		if !spoke && !hasHubCursor {
			return fmt.Errorf("%w: no local store node row and no hs_cursor row for peer hub", ErrNotSpoke)
		}

		type cursorRow struct {
			channel string
			ackedNo int64
		}
		var cursors []cursorRow
		crows, err := tx.Query(ctx, adminRewindLocalCursorsSQL)
		if err != nil {
			return fmt.Errorf("read hs_cursor: %w", err)
		}
		for crows.Next() {
			var c cursorRow
			if err := crows.Scan(&c.channel, &c.ackedNo); err != nil {
				crows.Close()
				return fmt.Errorf("scan hs_cursor: %w", err)
			}
			cursors = append(cursors, c)
		}
		if err := crows.Err(); err != nil {
			crows.Close()
			return fmt.Errorf("read hs_cursor: %w", err)
		}
		crows.Close()

		for _, c := range cursors {
			var targetCommit, oldestCommit *int64
			var oldestStarted *time.Time
			var targetDayRetained bool
			if err := tx.QueryRow(ctx, adminRewindLocalTxnsSQL, c.channel, toUTC).
				Scan(&targetCommit, &oldestCommit, &oldestStarted, &targetDayRetained); err != nil {
				return fmt.Errorf("read rewind transactions for channel %s: %w", c.channel, err)
			}
			if targetCommit == nil {
				if oldestCommit == nil && !targetDayRetained && c.ackedNo > 0 {
					res.Truncated = true
					res.TruncatedChannels = append(res.TruncatedChannels, c.channel)
				}
				continue
			}

			target := *targetCommit - 1
			truncated := false
			if oldestStarted != nil && oldestStarted.After(toUTC) && !targetDayRetained && oldestCommit != nil {
				if *oldestCommit-1 < target {
					target = *oldestCommit - 1
				}
				truncated = true
			}

			moved := false
			if target < c.ackedNo {
				if _, err := tx.Exec(ctx, adminRewindLocalSetCursorSQL, c.channel, target, now); err != nil {
					return fmt.Errorf("set cursor for channel %s: %w", c.channel, err)
				}
				res.Channels[c.channel] = RewindChannel{From: c.ackedNo, To: target}
				moved = true
			}
			tag, err := tx.Exec(ctx, adminRewindLocalDeleteBatchesSQL, c.channel, *targetCommit)
			if err != nil {
				return fmt.Errorf("delete hs_batch for channel %s: %w", c.channel, err)
			}
			res.BatchesReset += int(tag.RowsAffected())

			if truncated && moved {
				res.Truncated = true
				res.TruncatedChannels = append(res.TruncatedChannels, c.channel)
			}
		}
		if _, err := tx.Exec(ctx, adminRewindBumpEpochSQL, "hub"); err != nil {
			return fmt.Errorf("bump epochs: %w", err)
		}
		return nil
	})
	if err != nil {
		return RewindResult{}, fmt.Errorf("admin: rewind --local: %w", err)
	}
	sort.Strings(res.TruncatedChannels)

	logaudit.Log(ctx, slog.Default(), by, "rewind.local", "local", "to", toUTC.Format(time.RFC3339))
	slog.Default().Warn("admin: rewind --local",
		logging.KeyNodeID, localNode,
		logging.KeyPeer, "hub",
		"by", by,
		"to", toUTC.Format(time.RFC3339),
		"truncated", res.Truncated,
	)
	return res, nil
}
