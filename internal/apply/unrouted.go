package apply

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/logging"
	sqlfs "hubsync/sql"
)

// Unrouted rows (D-037.1, spec section 6). The hub is the enforcement point:
// a pushed row is applied only when an enabled route sends its table from the
// pushing node's group to hub. Other rows of registered tables are removed from
// hs_stage right after the batch is staged and before any apply step looks at
// it, so the fast path, the sequential path, LWW, relay and dead-letter
// bisection only ever see routed rows. Rows keep their (commit_no, seq) order
// because nothing is reordered, only removed. The batch is still recorded in
// hs_applied_batch and acknowledged.

var skipUnroutedSQL = sqlfs.Must("apply_skip_unrouted.sql")

// ReasonNoRoute is the reason label of hubsync_rows_skipped_total.
const ReasonNoRoute = "no_route"

// skipWarnWindow is how long a (node, table) pair stays quiet after its WARN.
const skipWarnWindow = 10 * time.Minute

// maxSkipWarnEntries bounds the warn-once map; expired entries are pruned first.
const maxSkipWarnEntries = 4096

type skippedRows struct {
	channel string
	table   string
	rows    int64
}

type skipWarnKey struct{ node, table string }

type skipWarnState struct {
	mu   sync.Mutex
	last map[skipWarnKey]time.Time
}

// allow reports whether a WARN for k is due at now and records it.
func (s *skipWarnState) allow(k skipWarnKey, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.last == nil {
		s.last = make(map[skipWarnKey]time.Time)
	}
	if t, ok := s.last[k]; ok && now.Sub(t) < skipWarnWindow {
		return false
	}
	if len(s.last) >= maxSkipWarnEntries {
		for key, t := range s.last {
			if now.Sub(t) >= skipWarnWindow {
				delete(s.last, key)
			}
		}
		if len(s.last) >= maxSkipWarnEntries {
			return false
		}
	}
	s.last[k] = now
	return true
}

// skipUnrouted removes the staged rows peer may not push and returns what it
// removed. It runs inside the apply transaction.
func skipUnrouted(ctx context.Context, tx pgx.Tx, peer string) ([]skippedRows, error) {
	rows, err := tx.Query(ctx, skipUnroutedSQL, peer)
	if err != nil {
		return nil, fmt.Errorf("apply: skip unrouted rows: %w", err)
	}
	defer rows.Close()
	var out []skippedRows
	for rows.Next() {
		var s skippedRows
		if err := rows.Scan(&s.table, &s.channel, &s.rows); err != nil {
			return nil, fmt.Errorf("apply: scan skipped rows: %w", err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("apply: skip unrouted rows: %w", err)
	}
	return out, nil
}

// recordSkipped counts and logs the rows skipped by one committed batch. It is
// bookkeeping only and never fails the batch. Logs name the node, the channel
// and the table, never row data.
func (a *Applier) recordSkipped(batchID, peer string, skipped []skippedRows) {
	if len(skipped) == 0 {
		return
	}
	now := a.clk.Now()
	for _, s := range skipped {
		if a.spec != nil {
			a.spec.skipped.WithLabelValues(a.spec.channel(s.channel), s.table, ReasonNoRoute).Add(float64(s.rows))
		}
		if a.skipWarn.allow(skipWarnKey{node: peer, table: s.table}, now) {
			a.log.Warn("rows skipped: table has no enabled route from the pushing node's group to hub",
				logging.KeyPeer, peer, logging.KeyBatchID, batchID,
				logging.KeyChannel, s.channel, logging.KeyTable, s.table,
				"reason", ReasonNoRoute, "rows", s.rows)
		}
	}
}
