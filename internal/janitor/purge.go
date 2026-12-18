package janitor

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"hubsync/internal/db"
	"hubsync/internal/logging"
	sqlfs "hubsync/sql"
)

const (
	reasonTooRecent         = "too_recent"
	reasonOpenTransaction   = "open_transaction"
	reasonPreparedXact      = "prepared_xact"
	reasonUncommitted       = "uncommitted_ticket"
	reasonLockTimeout       = "lock_timeout"
	reasonStatsVisibility   = "pg_stat_activity_incomplete"
	reasonUnknownLocalGroup = "unknown_local_group"
	reasonUnackedPrefix     = "unacked:"
	partitionDateLayout     = "20060102"

	localGroupHub     = "hub"
	localGroupStore   = "store"
	localGroupUnknown = ""
	hubPeer           = "hub"
)

var (
	janitorPurgePartitionsSQL       = sqlfs.Must("janitor_purge_partitions.sql")
	janitorPurgeOldestXactSQL       = sqlfs.Must("janitor_purge_oldest_xact.sql")
	janitorPurgeOldestPreparedSQL   = sqlfs.Must("janitor_purge_oldest_prepared.sql")
	janitorPurgeDayStatsSQL         = sqlfs.Must("janitor_purge_day_stats.sql")
	janitorPurgePeerAckedSQL        = sqlfs.Must("janitor_purge_peer_acked.sql")
	janitorPurgeSpokePeerAckedSQL   = sqlfs.Must("janitor_purge_spoke_peer_acked.sql")
	janitorPurgeLocalGroupSQL       = sqlfs.Must("janitor_purge_local_group.sql")
	janitorPurgeMarkOfflineSQL      = sqlfs.Must("janitor_purge_mark_offline.sql")
	janitorPurgeDetachOutboxSQL     = sqlfs.Must("janitor_purge_detach_outbox.sql")
	janitorPurgeDetachTxnSQL        = sqlfs.Must("janitor_purge_detach_txn.sql")
	janitorPurgeDropOutboxSQL       = sqlfs.Must("janitor_purge_drop_outbox.sql")
	janitorPurgeDropTxnSQL          = sqlfs.Must("janitor_purge_drop_txn.sql")
	janitorPurgeDeleteBatchChunkSQL = sqlfs.Must("janitor_purge_delete_batch_chunk.sql")
	janitorPurgeDeleteAppliedSQL    = sqlfs.Must("janitor_purge_delete_applied_chunk.sql")
	janitorPurgeVisibilitySQL       = sqlfs.Must("janitor_purge_visibility.sql")
	janitorPurgeWatermarkSQL        = sqlfs.Must("janitor_purge_watermark_upsert.sql")
	janitorPurgeRelationExistsSQL   = sqlfs.Must("janitor_purge_relation_exists.sql")
)

// queryer is the read surface shared by *pgxpool.Pool and pgx.Tx so purge
// safety checks can run both before and inside the detach/drop transaction.
type queryer interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// decideDrop applies the purge rule from spec section 5. A day is droppable
// only when it is at least one full UTC day in the past, no transaction or
// prepared transaction started before the end of the day, and every hs_txn
// row in the day has a commit number at or below the minimum acked_no of the
// store peers for its channel. The floor includes active store nodes, and
// disabled and blocked store nodes while they are within max_outbox_age.
// needs_load and loading nodes are excluded because their next sync is a
// snapshot load, which establishes a fresh cursor. A blocked or disabled node
// keeps its admin-set status but leaves the floor once offline past
// max_outbox_age; a later unblock or resume with a stale cursor is caught by
// the delivery-gap check, which forces a load.
//
// minAcked and maxCommit are keyed by channel. A channel missing from minAcked
// has no cursor-holding store peers and imposes no ack bound. The returned unacked reason is
// "unacked:<channel>"; retainReason appends ":<peer>" using the blocking peer
// found while building minAcked.
func decideDrop(day time.Time, today time.Time, oldestXact *time.Time, hasPrepared bool, uncommitted bool, minAcked map[string]int64, maxCommit map[string]int64) (bool, string) {
	d := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, time.UTC)
	endOfDay := d.AddDate(0, 0, 1)
	if endOfDay.After(today) {
		return false, reasonTooRecent
	}
	if oldestXact != nil && oldestXact.Before(endOfDay) {
		return false, reasonOpenTransaction
	}
	if hasPrepared {
		return false, reasonPreparedXact
	}
	if uncommitted {
		return false, reasonUncommitted
	}
	channels := make([]string, 0, len(maxCommit))
	for ch := range maxCommit {
		channels = append(channels, ch)
	}
	sort.Strings(channels)
	for _, ch := range channels {
		min, ok := minAcked[ch]
		if !ok {
			continue // no store peers for this channel
		}
		if maxCommit[ch] > min {
			return false, reasonUnackedPrefix + ch
		}
	}
	return true, ""
}

func retainReason(reason string, blocker map[string]string) string {
	if !strings.HasPrefix(reason, reasonUnackedPrefix) {
		return reason
	}
	channel := strings.TrimPrefix(reason, reasonUnackedPrefix)
	if peer, ok := blocker[channel]; ok {
		return reason + ":" + peer
	}
	return reason
}

type purgeDay struct {
	day        time.Time
	key        string
	txnName    string
	outboxName string
}

// PurgePartitions drops daily partitions of hs_txn and hs_outbox that meet the
// purge rule. The pair for one day is detached (not CONCURRENTLY) and dropped
// together in one transaction, outbox first to match capture's lock order.
// A lock timeout leaves the day for the next pass and records lock_timeout.
func (j *Janitor) PurgePartitions(ctx context.Context) ([]string, map[string]string, error) {
	dropped := []string{}
	retained := make(map[string]string)

	days, err := j.listPurgeDays(ctx)
	if err != nil {
		return dropped, retained, fmt.Errorf("janitor: list daily partitions: %w", err)
	}
	localGroup, err := j.resolveLocalGroup(ctx)
	if err != nil {
		return dropped, retained, fmt.Errorf("janitor: determine local group: %w", err)
	}
	if localGroup == localGroupUnknown {
		for _, pd := range days {
			retained[pd.key] = reasonUnknownLocalGroup
		}
		j.logger.Warn("janitor: local node group unknown; retaining all partitions",
			"days", len(days))
		return dropped, retained, nil
	}
	fullVisibility, err := j.statsVisibility(ctx, j.pool)
	if err != nil {
		return dropped, retained, fmt.Errorf("janitor: stats visibility: %w", err)
	}
	if !fullVisibility {
		for _, pd := range days {
			retained[pd.key] = reasonStatsVisibility
		}
		j.logger.Warn("janitor: purge blocked: pg_stat_activity cannot see other roles' transactions; grant pg_read_all_stats or run as a superuser",
			"reason", reasonStatsVisibility, "days", len(days))
		return dropped, retained, nil
	}
	oldestXact, err := j.oldestXactStart(ctx, j.pool)
	if err != nil {
		return dropped, retained, fmt.Errorf("janitor: oldest transaction: %w", err)
	}
	oldestPrepared, err := j.oldestPreparedXact(ctx, j.pool)
	if err != nil {
		return dropped, retained, fmt.Errorf("janitor: oldest prepared transaction: %w", err)
	}
	now := j.clock.Now().UTC()
	cutoff := now.Add(-j.maxOutboxAge)

	for _, pd := range days {
		if err := ctx.Err(); err != nil {
			return dropped, retained, err
		}
		hasPrepared := oldestPrepared != nil && oldestPrepared.Before(pd.day.AddDate(0, 0, 1))
		uncommitted, maxCommit, err := j.purgeDayStats(ctx, j.pool, pd.day)
		if err != nil {
			return dropped, retained, fmt.Errorf("janitor: stats for %s: %w", pd.key, err)
		}
		minAcked, blocker, err := j.purgePeerAcked(ctx, j.pool, localGroup, pd.day, cutoff)
		if err != nil {
			return dropped, retained, fmt.Errorf("janitor: peer cursors for %s: %w", pd.key, err)
		}
		drop, reason := decideDrop(pd.day, now, oldestXact, hasPrepared, uncommitted, minAcked, maxCommit)
		if !drop {
			retained[pd.key] = retainReason(reason, blocker)
			continue
		}
		outcome, err := j.dropPurgeDay(ctx, pd, localGroup, cutoff)
		if err != nil {
			if isLockTimeout(err) {
				j.logger.Warn("janitor: purge hit lock timeout; retrying next pass",
					"day", pd.key, "error", err)
				retained[pd.key] = reasonLockTimeout
				continue
			}
			return dropped, retained, fmt.Errorf("janitor: drop day %s: %w", pd.key, err)
		}
		if outcome.skipped {
			continue
		}
		if !outcome.dropped {
			if outcome.reason == reasonStatsVisibility {
				j.logger.Warn("janitor: purge blocked inside drop transaction: pg_stat_activity cannot see other roles' transactions; grant pg_read_all_stats or run as a superuser",
					"day", pd.key, "reason", reasonStatsVisibility)
			}
			retained[pd.key] = outcome.reason
			continue
		}
		dropped = append(dropped, pd.key)
	}
	return dropped, retained, nil
}

func (j *Janitor) listPurgeDays(ctx context.Context) ([]purgeDay, error) {
	rows, err := j.pool.Query(ctx, janitorPurgePartitionsSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	byKey := make(map[string]*purgeDay)
	for rows.Next() {
		var rel string
		if err := rows.Scan(&rel); err != nil {
			return nil, fmt.Errorf("scan partition name: %w", err)
		}
		var prefix, kind string
		switch {
		case strings.HasPrefix(rel, "hs_txn_"):
			prefix, kind = "hs_txn_", "txn"
		case strings.HasPrefix(rel, "hs_outbox_"):
			prefix, kind = "hs_outbox_", "outbox"
		default:
			continue
		}
		suffix := strings.TrimPrefix(rel, prefix)
		day, err := time.ParseInLocation(partitionDateLayout, suffix, time.UTC)
		if err != nil {
			return nil, fmt.Errorf("partition %s: %w", rel, err)
		}
		key := day.Format(dateLayout)
		pd := byKey[key]
		if pd == nil {
			pd = &purgeDay{day: day, key: key}
			byKey[key] = pd
		}
		if kind == "txn" {
			pd.txnName = rel
		} else {
			pd.outboxName = rel
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]purgeDay, 0, len(byKey))
	for _, pd := range byKey {
		out = append(out, *pd)
	}
	sort.Slice(out, func(i, k int) bool { return out[i].day.Before(out[k].day) })
	return out, nil
}

func (j *Janitor) oldestXactStart(ctx context.Context, q queryer) (*time.Time, error) {
	var ts pgtype.Timestamptz
	if err := q.QueryRow(ctx, janitorPurgeOldestXactSQL).Scan(&ts); err != nil {
		return nil, err
	}
	if !ts.Valid {
		return nil, nil
	}
	t := ts.Time.UTC()
	return &t, nil
}

func (j *Janitor) oldestPreparedXact(ctx context.Context, q queryer) (*time.Time, error) {
	var ts pgtype.Timestamptz
	if err := q.QueryRow(ctx, janitorPurgeOldestPreparedSQL).Scan(&ts); err != nil {
		return nil, err
	}
	if !ts.Valid {
		return nil, nil
	}
	t := ts.Time.UTC()
	return &t, nil
}

func (j *Janitor) statsVisibility(ctx context.Context, q queryer) (bool, error) {
	var fullVisibility, otherUsers bool
	if err := q.QueryRow(ctx, janitorPurgeVisibilitySQL).Scan(&fullVisibility, &otherUsers); err != nil {
		return false, err
	}
	return fullVisibility || !otherUsers, nil
}

func (j *Janitor) purgeDayStats(ctx context.Context, q queryer, day time.Time) (bool, map[string]int64, error) {
	rows, err := q.Query(ctx, janitorPurgeDayStatsSQL, day)
	if err != nil {
		return false, nil, err
	}
	defer rows.Close()

	uncommitted := false
	maxCommit := make(map[string]int64)
	for rows.Next() {
		var channel string
		var hasNull bool
		var maxNo pgtype.Int8
		if err := rows.Scan(&channel, &hasNull, &maxNo); err != nil {
			return false, nil, fmt.Errorf("scan day stats: %w", err)
		}
		if hasNull {
			uncommitted = true
		}
		if maxNo.Valid {
			maxCommit[channel] = maxNo.Int64
		}
	}
	if err := rows.Err(); err != nil {
		return false, nil, err
	}
	return uncommitted, maxCommit, nil
}

func (j *Janitor) resolveLocalGroup(ctx context.Context) (string, error) {
	if j.localGroup != "" {
		return j.localGroup, nil
	}
	var group string
	err := j.pool.QueryRow(ctx, janitorPurgeLocalGroupSQL).Scan(&group)
	if errors.Is(err, pgx.ErrNoRows) {
		return localGroupUnknown, nil
	}
	if err != nil {
		return "", err
	}
	switch group {
	case localGroupHub, localGroupStore:
		return group, nil
	default:
		return localGroupUnknown, nil
	}
}

func (j *Janitor) purgePeerAcked(ctx context.Context, q queryer, localGroup string, day time.Time, cutoff time.Time) (map[string]int64, map[string]string, error) {
	minAcked := make(map[string]int64)
	blocker := make(map[string]string)
	if localGroup == localGroupStore {
		rows, err := q.Query(ctx, janitorPurgeSpokePeerAckedSQL, day)
		if err != nil {
			return nil, nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var channel string
			var acked int64
			if err := rows.Scan(&channel, &acked); err != nil {
				return nil, nil, fmt.Errorf("scan spoke peer acked: %w", err)
			}
			minAcked[channel] = acked
			blocker[channel] = hubPeer
		}
		if err := rows.Err(); err != nil {
			return nil, nil, err
		}
		return minAcked, blocker, nil
	}
	rows, err := q.Query(ctx, janitorPurgePeerAckedSQL, day, cutoff)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var peer, channel string
		var acked int64
		if err := rows.Scan(&peer, &channel, &acked); err != nil {
			return nil, nil, fmt.Errorf("scan peer acked: %w", err)
		}
		cur, ok := minAcked[channel]
		if !ok || acked < cur {
			minAcked[channel] = acked
			blocker[channel] = peer
			continue
		}
		if acked == cur && peer < blocker[channel] {
			blocker[channel] = peer
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return minAcked, blocker, nil
}

type dropOutcome struct {
	dropped bool
	skipped bool
	reason  string
}

// dropPurgeDay detaches and drops the day's partition pair in one transaction.
// After taking the janitor advisory lock and the parent table locks, it re-runs
// every purge safety check inside the transaction and fails closed if any
// check no longer passes or if transaction visibility is incomplete.
func (j *Janitor) dropPurgeDay(ctx context.Context, pd purgeDay, localGroup string, cutoff time.Time) (dropOutcome, error) {
	var outcome dropOutcome
	err := db.InTx(ctx, j.pool, func(tx pgx.Tx) error {
		if err := execStep(ctx, tx, "advisory lock", janitorLockSQL); err != nil {
			return err
		}
		if err := execStep(ctx, tx, "set lock_timeout", janitorLockTimeoutSQL); err != nil {
			return err
		}
		// Capture locks hs_outbox before hs_txn. Take the parent locks in the
		// same order before detaching either partition.
		if err := execStep(ctx, tx, "lock hs_outbox", janitorLockOutboxSQL); err != nil {
			return err
		}
		if err := execStep(ctx, tx, "lock hs_txn", janitorLockTxnSQL); err != nil {
			return err
		}

		// Another janitor may have dropped the pair after our pre-check.
		outboxExists, err := j.relationExists(ctx, tx, pd.outboxName)
		if err != nil {
			return fmt.Errorf("recheck outbox partition %s: %w", pd.outboxName, err)
		}
		txnExists, err := j.relationExists(ctx, tx, pd.txnName)
		if err != nil {
			return fmt.Errorf("recheck txn partition %s: %w", pd.txnName, err)
		}
		if !outboxExists && !txnExists {
			outcome.skipped = true
			return nil
		}
		if !outboxExists {
			pd.outboxName = ""
		}
		if !txnExists {
			pd.txnName = ""
		}

		// Re-check safety inside the transaction after the locks. A new peer,
		// cursor movement, open transaction, prepared transaction or
		// uncommitted ticket row since the pre-check retains the day.
		fullVisibility, err := j.statsVisibility(ctx, tx)
		if err != nil {
			return fmt.Errorf("recheck stats visibility: %w", err)
		}
		if !fullVisibility {
			outcome.reason = reasonStatsVisibility
			return nil
		}
		oldestXact, err := j.oldestXactStart(ctx, tx)
		if err != nil {
			return fmt.Errorf("recheck oldest transaction: %w", err)
		}
		oldestPrepared, err := j.oldestPreparedXact(ctx, tx)
		if err != nil {
			return fmt.Errorf("recheck oldest prepared transaction: %w", err)
		}
		uncommitted, maxCommit, err := j.purgeDayStats(ctx, tx, pd.day)
		if err != nil {
			return fmt.Errorf("recheck day stats: %w", err)
		}
		minAcked, blocker, err := j.purgePeerAcked(ctx, tx, localGroup, pd.day, cutoff)
		if err != nil {
			return fmt.Errorf("recheck peer cursors: %w", err)
		}
		now := j.clock.Now().UTC()
		hasPrepared := oldestPrepared != nil && oldestPrepared.Before(pd.day.AddDate(0, 0, 1))
		drop, reason := decideDrop(pd.day, now, oldestXact, hasPrepared, uncommitted, minAcked, maxCommit)
		if !drop {
			outcome.reason = retainReason(reason, blocker)
			return nil
		}

		if err := j.recordPurgeWatermark(ctx, tx, maxCommit); err != nil {
			return fmt.Errorf("record purge watermark: %w", err)
		}
		if pd.outboxName != "" {
			ident := pgx.Identifier{pd.outboxName}.Sanitize()
			if _, err := tx.Exec(ctx, fmt.Sprintf(janitorPurgeDetachOutboxSQL, ident)); err != nil {
				return fmt.Errorf("detach %s: %w", pd.outboxName, err)
			}
		}
		if pd.txnName != "" {
			ident := pgx.Identifier{pd.txnName}.Sanitize()
			if _, err := tx.Exec(ctx, fmt.Sprintf(janitorPurgeDetachTxnSQL, ident)); err != nil {
				return fmt.Errorf("detach %s: %w", pd.txnName, err)
			}
		}
		if pd.outboxName != "" {
			ident := pgx.Identifier{pd.outboxName}.Sanitize()
			if _, err := tx.Exec(ctx, fmt.Sprintf(janitorPurgeDropOutboxSQL, ident)); err != nil {
				return fmt.Errorf("drop %s: %w", pd.outboxName, err)
			}
		}
		if pd.txnName != "" {
			ident := pgx.Identifier{pd.txnName}.Sanitize()
			if _, err := tx.Exec(ctx, fmt.Sprintf(janitorPurgeDropTxnSQL, ident)); err != nil {
				return fmt.Errorf("drop %s: %w", pd.txnName, err)
			}
		}
		outcome.dropped = true
		return nil
	})
	if err != nil {
		return dropOutcome{}, fmt.Errorf("drop partition pair %s: %w", pd.key, err)
	}
	return outcome, nil
}

func (j *Janitor) relationExists(ctx context.Context, q queryer, name string) (bool, error) {
	if name == "" {
		return false, nil
	}
	var exists bool
	if err := q.QueryRow(ctx, janitorPurgeRelationExistsSQL, name).Scan(&exists); err != nil {
		return false, err
	}
	return exists, nil
}

// recordPurgeWatermark persists the highest commit_no purged per channel so
// the cutter can detect a cursor left behind purged history even when commit
// numbers are sparse across channels.
func (j *Janitor) recordPurgeWatermark(ctx context.Context, tx pgx.Tx, maxCommit map[string]int64) error {
	channels := make([]string, 0, len(maxCommit))
	for ch := range maxCommit {
		channels = append(channels, ch)
	}
	sort.Strings(channels)
	if _, err := tx.Exec(ctx, janitorPurgeWatermarkSQL, "purge_watermark", "1"); err != nil {
		return err
	}
	for _, ch := range channels {
		key := "purge_watermark:" + ch
		if _, err := tx.Exec(ctx, janitorPurgeWatermarkSQL, key,
			strconv.FormatInt(maxCommit[ch], 10)); err != nil {
			return err
		}
	}
	return nil
}

// MarkOfflineNodes moves active or loading store nodes whose last_seen (or,
// when last_seen is NULL, created_at) is older than max_outbox_age to
// needs_load. Blocked and disabled nodes keep their admin-set status; the
// purge floor excludes them by the same age cutoff instead, so they stop
// holding old partitions without being silently unblocked or resumed. Nodes
// already in needs_load or decommissioned are left unchanged. The hub's own
// row and the local node are never touched.
func (j *Janitor) MarkOfflineNodes(ctx context.Context) ([]string, error) {
	localGroup, err := j.resolveLocalGroup(ctx)
	if err != nil {
		return nil, fmt.Errorf("janitor: determine local group: %w", err)
	}
	if localGroup != localGroupHub {
		if localGroup == localGroupUnknown {
			j.logger.Warn("janitor: local node group unknown; skipping offline node marking")
		}
		return nil, nil
	}
	cutoff := j.clock.Now().UTC().Add(-j.maxOutboxAge)
	var nodes []string
	err = db.InTx(ctx, j.pool, func(tx pgx.Tx) error {
		if err := execStep(ctx, tx, "advisory lock", janitorLockSQL); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, janitorPurgeMarkOfflineSQL, cutoff)
		if err != nil {
			return fmt.Errorf("update hs_node: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return fmt.Errorf("scan offline node: %w", err)
			}
			nodes = append(nodes, id)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("janitor: mark offline nodes: %w", err)
	}
	sort.Strings(nodes)
	for _, id := range nodes {
		j.logger.Warn("janitor: node offline past max_outbox_age; marked needs_load",
			logging.KeyNodeID, id, "max_outbox_age", j.maxOutboxAge.String())
	}
	return nodes, nil
}

// CleanupBatches deletes old hs_batch (acked more than BatchRetention ago) and
// hs_applied_batch (applied more than AppliedRetention ago) rows in chunks of
// 10,000, each chunk in its own transaction. Non-acked hs_batch rows are never
// deleted.
//
// WARNING: deleting hs_applied_batch rows older than AppliedRetention (default
// 30 days) re-opens the duplicate window for a batch that is re-sent after
// that long. The spec accepts this: a peer offline that long is forced through
// an initial load instead of a resend.
func (j *Janitor) CleanupBatches(ctx context.Context) (map[string]int64, error) {
	now := j.clock.Now().UTC()
	cleaned := map[string]int64{
		"hs_batch":         0,
		"hs_applied_batch": 0,
	}
	batchCutoff := now.Add(-j.batchRetention)
	n, err := j.deleteChunks(ctx, janitorPurgeDeleteBatchChunkSQL, batchCutoff)
	cleaned["hs_batch"] = n
	if err != nil {
		return cleaned, fmt.Errorf("janitor: cleanup hs_batch: %w", err)
	}
	appliedCutoff := now.Add(-j.appliedRetention)
	n, err = j.deleteChunks(ctx, janitorPurgeDeleteAppliedSQL, appliedCutoff)
	cleaned["hs_applied_batch"] = n
	if err != nil {
		return cleaned, fmt.Errorf("janitor: cleanup hs_applied_batch: %w", err)
	}
	return cleaned, nil
}

func (j *Janitor) deleteChunks(ctx context.Context, query string, cutoff time.Time) (int64, error) {
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		var n int64
		err := db.InTx(ctx, j.pool, func(tx pgx.Tx) error {
			if err := execStep(ctx, tx, "advisory lock", janitorLockSQL); err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, query, cutoff)
			if err != nil {
				return fmt.Errorf("delete chunk: %w", err)
			}
			n = tag.RowsAffected()
			return nil
		})
		if err != nil {
			return total, err
		}
		total += n
		if n == 0 {
			return total, nil
		}
	}
}

// OldestRetainedDay returns the UTC day of the oldest attached daily partition
// of hs_txn or hs_outbox (metric hook). It returns the zero time when no daily
// partition remains.
func (j *Janitor) OldestRetainedDay(ctx context.Context) (time.Time, error) {
	days, err := j.listPurgeDays(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("janitor: oldest retained day: %w", err)
	}
	if len(days) == 0 {
		return time.Time{}, nil
	}
	return days[0].day, nil
}
