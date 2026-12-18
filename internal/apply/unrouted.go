package apply

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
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

var (
	skipUnroutedSQL      = sqlfs.Must("apply_skip_unrouted.sql")
	pushSkippedUpsertSQL = sqlfs.Must("apply_push_skipped_upsert.sql")
	pushSkippedClearSQL  = sqlfs.Must("apply_push_skipped_clear.sql")
)

// ReasonNoRoute is the reason label of hubsync_rows_skipped_total.
const ReasonNoRoute = "no_route"

const pushSkippedKeyPrefix = "push_skipped:"

// skipWarnWindow is how long a (node, table) pair stays quiet after its WARN.
const skipWarnWindow = 10 * time.Minute

// skipSummaryWindow is how often the ERROR-level cumulative summary is
// emitted for a node pushing unrouted rows.
const skipSummaryWindow = time.Hour

// maxSkipWarnEntries bounds the warn-once map; expired entries are pruned first.
const maxSkipWarnEntries = 4096

type skippedRows struct {
	channel string
	table   string
	rows    int64
}

type skipWarnKey struct{ node, table string }

// skipSummaryState accumulates skipped rows per node and returns a summary
// when at least skipSummaryWindow passed since the previous ERROR summary.
type skipSummaryState struct {
	mu     sync.Mutex
	last   map[string]time.Time
	rows   map[string]int64
	tables map[string]map[string]int64
}

// summarize adds this batch's skipped rows and reports whether an ERROR
// summary is due, returning the accumulated rows and per-table counts.
func (s *skipSummaryState) summarize(node string, skipped []skippedRows, now time.Time) (bool, int64, map[string]int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.last == nil {
		s.last = make(map[string]time.Time)
		s.rows = make(map[string]int64)
		s.tables = make(map[string]map[string]int64)
	}
	if s.tables[node] == nil {
		s.tables[node] = make(map[string]int64)
	}
	for _, sk := range skipped {
		s.rows[node] += sk.rows
		s.tables[node][sk.table] += sk.rows
	}
	t, ok := s.last[node]
	if ok && now.Sub(t) < skipSummaryWindow {
		return false, 0, nil
	}
	rows := s.rows[node]
	tables := make(map[string]int64, len(s.tables[node]))
	for table, n := range s.tables[node] {
		tables[table] = n
	}
	s.last[node] = now
	delete(s.rows, node)
	delete(s.tables, node)
	return true, rows, tables
}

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
	if due, rows, tables := a.skipSummary.summarize(peer, skipped, now); due {
		names := make([]string, 0, len(tables))
		for table := range tables {
			names = append(names, table)
		}
		sort.Strings(names)
		parts := make([]string, 0, len(names))
		for _, table := range names {
			parts = append(parts, fmt.Sprintf("%s=%d", table, tables[table]))
		}
		a.log.Error("rows skipped summary: tables have no enabled route from the pushing node's group to hub",
			logging.KeyPeer, peer, "reason", ReasonNoRoute,
			"rows", rows, "tables", len(names), "by_table", strings.Join(parts, ","))
	}
}

type pushSkippedPayload struct {
	At      time.Time `json:"at"`
	Code    string    `json:"code"`
	Message string    `json:"message"`
	Channel string    `json:"channel"`
	Tables  []string  `json:"tables"`
	Rows    int64     `json:"rows"`
}

// recordPushSkipped writes or clears the push_error-style hs_meta record
// push_skipped:<node_id> for the console. It is bookkeeping only, runs after
// the batch committed, and never changes the batch result.
func (a *Applier) recordPushSkipped(ctx context.Context, peer, channel string, skipped []skippedRows) {
	key := pushSkippedKeyPrefix + peer
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if len(skipped) == 0 {
		if _, err := a.pool.Exec(rctx, pushSkippedClearSQL, key); err != nil {
			a.log.Debug("clear push_skipped record failed", logging.KeyPeer, peer, "error", err)
		}
		return
	}
	byTable := make(map[string]int64, len(skipped))
	var total int64
	for _, sk := range skipped {
		byTable[sk.table] += sk.rows
		total += sk.rows
	}
	tables := make([]string, 0, len(byTable))
	for table := range byTable {
		tables = append(tables, table)
	}
	sort.Strings(tables)
	msg := "rows skipped: table has no enabled route from the pushing node's group to hub"
	payload, err := json.Marshal(pushSkippedPayload{
		At:      a.clk.Now().UTC(),
		Code:    "unrouted_rows",
		Message: msg,
		Channel: channel,
		Tables:  tables,
		Rows:    total,
	})
	if err != nil {
		a.log.Debug("encode push_skipped record failed", logging.KeyPeer, peer, "error", err)
		return
	}
	if _, err := a.pool.Exec(rctx, pushSkippedUpsertSQL, key, string(payload)); err != nil {
		a.log.Debug("store push_skipped record failed", logging.KeyPeer, peer, "error", err)
	}
}
