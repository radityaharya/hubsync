// Package metrics exposes the hub-side operational gauges named in spec
// section 10. Queries run on scrape, each with a 2 s timeout, and the result
// is cached for 5 s using the injected Clock so frequent scrapes never hammer
// the database.
//
// Peer lag is computed from hs_txn.started_at: hubsync_peer_lag_seconds is
// the age of the next unacked transaction (lowest commit_no above the peer's
// acked_no), 0 when there is none. The index probe is bounded by LIMIT 1, so
// commit order approximates start order and the age is within one long-running
// transaction of the true oldest unacked transaction.
package metrics

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
	sqlfs "hubsync/sql"
)

const (
	defaultQueryTimeout = 2 * time.Second
	defaultCacheTTL     = 5 * time.Second

	// maxPeerChannelSeries caps hubsync_peer_lag_seconds,
	// hubsync_peer_backlog_rows and hubsync_peer_reported_lag_seconds label
	// combinations per family.
	maxPeerChannelSeries = 2000

	// maxReportedLagSeconds matches the hub's telemetry bound for integer
	// gauges; larger or negative stored values are ignored.
	maxReportedLagSeconds = int64(1) << 60

	// outboxExactCountThreshold is the estimated live-outbox size below which
	// the scrape counts rows exactly. At or above it, reltuples and pg_stats
	// estimates are used instead so a scrape never scans the whole outbox.
	outboxExactCountThreshold = int64(5_000_000)
)

var (
	sqlOutboxRelTuples      = sqlfs.Must("metrics_outbox_reltuples.sql")
	sqlOutboxRowsExact      = sqlfs.Must("metrics_outbox_rows_exact.sql")
	sqlOutboxRowsEstimate   = sqlfs.Must("metrics_outbox_rows_estimate.sql")
	sqlOutboxPartitions     = sqlfs.Must("metrics_outbox_partitions.sql")
	sqlDefaultPartitionRows = sqlfs.Must("metrics_default_partition_rows.sql")
	sqlPeerLag              = sqlfs.Must("metrics_peer_lag.sql")
	sqlPeerBacklog          = sqlfs.Must("metrics_peer_backlog.sql")
	sqlPeerReportedLag      = sqlfs.Must("metrics_peer_reported_lag.sql")
	sqlPeerLastSeen         = sqlfs.Must("metrics_peer_last_seen.sql")
	sqlCommitTicketWaiters  = sqlfs.Must("metrics_commit_ticket_waiters.sql")
	sqlNodeBlocked          = sqlfs.Must("metrics_node_blocked.sql")
	sqlPushErrors           = sqlfs.Must("metrics_push_errors.sql")
)

var (
	descOutboxRows = prometheus.NewDesc(
		"hubsync_outbox_rows",
		"Rows in live outbox partitions, by channel.",
		[]string{"channel"}, nil)
	descOutboxPartitions = prometheus.NewDesc(
		"hubsync_outbox_partitions",
		"Number of attached daily outbox partitions.",
		nil, nil)
	descDefaultPartitionRows = prometheus.NewDesc(
		"hubsync_default_partition_rows",
		"Rows in the DEFAULT partitions of hs_txn and hs_outbox; must be 0.",
		nil, nil)
	descPeerLag = prometheus.NewDesc(
		"hubsync_peer_lag_seconds",
		"Age in seconds of the next unacked hub-to-peer transaction for the peer and channel; 0 when none is unacked.",
		[]string{"peer", "channel"}, nil)
	descPeerBacklog = prometheus.NewDesc(
		"hubsync_peer_backlog_rows",
		"Rows waiting in the hub outbox for the peer, by channel.",
		[]string{"peer", "channel"}, nil)
	descPeerReportedLag = prometheus.NewDesc(
		"hubsync_peer_reported_lag_seconds",
		"Age in seconds of the oldest store-to-hub transaction not acked, as last reported by the peer in /v1/hello telemetry.",
		[]string{"peer", "channel"}, nil)
	descPeerLastSeen = prometheus.NewDesc(
		"hubsync_peer_last_seen_timestamp",
		"Unix timestamp of the last successful /hello from a peer.",
		[]string{"peer"}, nil)
	descCommitWaiters = prometheus.NewDesc(
		"hubsync_commit_ticket_waiters",
		"Sessions waiting on the commit ticket advisory lock.",
		nil, nil)
	descNodeBlocked = prometheus.NewDesc(
		"hubsync_node_blocked",
		"Store nodes whose hs_node.status is blocked (1 for each blocked node).",
		[]string{"peer"}, nil)
	descPushError = prometheus.NewDesc(
		"hubsync_push_error",
		"Store nodes whose last push was rejected and has not yet been cleared by a successful push (1 per node).",
		[]string{"peer"}, nil)
)

// Querier is the database interface the collector needs; *pgxpool.Pool
// implements it.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type snapshot struct {
	fetchedAt time.Time

	outboxRowsOK    bool
	outboxRows      []channelRows
	outboxPartsOK   bool
	outboxParts     int64
	defaultRowsOK   bool
	defaultRows     int64
	peerLagOK       bool
	peerLag         []peerChannelValue
	peerBacklogOK   bool
	peerBacklog     []peerChannelValue
	peerReportedOK  bool
	peerReportedLag []peerChannelValue
	peerLastSeenOK  bool
	peerLastSeen    []peerValue
	commitWaitersOK bool
	commitWaiters   int64
	nodeBlockedOK   bool
	nodeBlocked     []string
	pushErrorOK     bool
	pushErrors      []string
}

type channelRows struct {
	channel string
	rows    int64
}

type peerChannelValue struct {
	peer    string
	channel string
	value   float64
}

type peerValue struct {
	peer  string
	value float64
}

// HubCollector implements prometheus.Collector for the hub-side operational
// gauges. It has no global state; cache state lives on the collector.
type HubCollector struct {
	q       Querier
	clk     clock.Clock
	log     *slog.Logger
	timeout time.Duration
	ttl     time.Duration

	mu          sync.Mutex
	haveCache   bool
	cached      snapshot
	truncLogged bool
}

var _ prometheus.Collector = (*HubCollector)(nil)

// NewHubCollector returns a collector backed by q. Time and query freshness
// come from clk; logs use log. Nil clk and log select clock.Real{} and
// slog.Default().
func NewHubCollector(q Querier, clk clock.Clock, log *slog.Logger) *HubCollector {
	if clk == nil {
		clk = clock.Real{}
	}
	if log == nil {
		log = slog.Default()
	}
	return newHubCollector(q, clk, log, defaultQueryTimeout, defaultCacheTTL)
}

func newHubCollector(q Querier, clk clock.Clock, log *slog.Logger, timeout, ttl time.Duration) *HubCollector {
	if timeout <= 0 {
		timeout = defaultQueryTimeout
	}
	if ttl <= 0 {
		ttl = defaultCacheTTL
	}
	return &HubCollector{q: q, clk: clk, log: log, timeout: timeout, ttl: ttl}
}

// Describe sends every metric descriptor this collector can emit.
func (c *HubCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{
		descOutboxRows,
		descOutboxPartitions,
		descDefaultPartitionRows,
		descPeerLag,
		descPeerBacklog,
		descPeerReportedLag,
		descPeerLastSeen,
		descCommitWaiters,
		descNodeBlocked,
		descPushError,
	} {
		ch <- d
	}
}

// Collect emits the cached snapshot, refreshing it when the 5 s TTL expired.
func (c *HubCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.snapshot()
	if s.outboxRowsOK {
		for _, r := range s.outboxRows {
			ch <- prometheus.MustNewConstMetric(descOutboxRows, prometheus.GaugeValue, float64(r.rows), r.channel)
		}
	}
	if s.outboxPartsOK {
		ch <- prometheus.MustNewConstMetric(descOutboxPartitions, prometheus.GaugeValue, float64(s.outboxParts))
	}
	if s.defaultRowsOK {
		ch <- prometheus.MustNewConstMetric(descDefaultPartitionRows, prometheus.GaugeValue, float64(s.defaultRows))
	}
	if s.peerLagOK {
		for _, v := range s.peerLag {
			ch <- prometheus.MustNewConstMetric(descPeerLag, prometheus.GaugeValue, v.value, v.peer, v.channel)
		}
	}
	if s.peerBacklogOK {
		for _, v := range s.peerBacklog {
			ch <- prometheus.MustNewConstMetric(descPeerBacklog, prometheus.GaugeValue, v.value, v.peer, v.channel)
		}
	}
	if s.peerReportedOK {
		for _, v := range s.peerReportedLag {
			ch <- prometheus.MustNewConstMetric(descPeerReportedLag, prometheus.GaugeValue, v.value, v.peer, v.channel)
		}
	}
	if s.peerLastSeenOK {
		for _, v := range s.peerLastSeen {
			ch <- prometheus.MustNewConstMetric(descPeerLastSeen, prometheus.GaugeValue, v.value, v.peer)
		}
	}
	if s.commitWaitersOK {
		ch <- prometheus.MustNewConstMetric(descCommitWaiters, prometheus.GaugeValue, float64(s.commitWaiters))
	}
	if s.nodeBlockedOK {
		for _, peer := range s.nodeBlocked {
			ch <- prometheus.MustNewConstMetric(descNodeBlocked, prometheus.GaugeValue, 1, peer)
		}
	}
	if s.pushErrorOK {
		for _, peer := range s.pushErrors {
			ch <- prometheus.MustNewConstMetric(descPushError, prometheus.GaugeValue, 1, peer)
		}
	}
}

func (c *HubCollector) snapshot() snapshot {
	now := c.clk.Now().UTC()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.haveCache {
		age := now.Sub(c.cached.fetchedAt)
		if age >= 0 && age < c.ttl {
			return c.cached
		}
	}
	s := snapshot{fetchedAt: now}
	c.loadOutboxRows(&s)
	c.loadOutboxPartitions(&s)
	c.loadDefaultPartitionRows(&s)
	c.loadPeerLag(&s, now)
	c.loadPeerBacklog(&s)
	c.loadPeerReportedLag(&s)
	c.loadPeerLastSeen(&s)
	c.loadCommitWaiters(&s)
	c.loadNodeBlocked(&s)
	c.loadPushErrors(&s)
	c.cached = s
	c.haveCache = true
	return s
}

func (c *HubCollector) warn(metric string, err error) {
	c.log.Warn("metrics: query failed; omitting metric family for this scrape",
		"metric", metric, "error", err)
}

func (c *HubCollector) queryContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), c.timeout)
}

// queryRow runs one scalar query, recovering panics from a misconfigured
// querier (for example a zero-value pool in unit tests) as an error.
func (c *HubCollector) queryRow(ctx context.Context, sql string, args []any, dest ...any) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("metrics: query panic: %v", r)
		}
	}()
	if c.q == nil {
		return errors.New("metrics: no database querier")
	}
	return c.q.QueryRow(ctx, sql, args...).Scan(dest...)
}

// queryRows runs a row query and scans every row, recovering panics as an
// error. A mid-query error discards all partial rows.
func (c *HubCollector) queryRows(ctx context.Context, sql string, args []any, scan func(pgx.Rows) error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("metrics: query panic: %v", r)
		}
	}()
	if c.q == nil {
		return errors.New("metrics: no database querier")
	}
	rs, err := c.q.Query(ctx, sql, args...)
	if err != nil {
		return err
	}
	if rs == nil {
		return errors.New("metrics: nil rows")
	}
	defer rs.Close()
	if err := scan(rs); err != nil {
		return err
	}
	return rs.Err()
}

func (c *HubCollector) loadOutboxRows(s *snapshot) {
	ctx, cancel := c.queryContext()
	var est int64
	err := c.queryRow(ctx, sqlOutboxRelTuples, nil, &est)
	cancel()
	if err != nil {
		c.warn("hubsync_outbox_rows", err)
		return
	}

	query := sqlOutboxRowsExact
	if est >= outboxExactCountThreshold {
		query = sqlOutboxRowsEstimate
	}
	ctx, cancel = c.queryContext()
	defer cancel()
	var rows []channelRows
	err = c.queryRows(ctx, query, nil, func(rs pgx.Rows) error {
		out := make([]channelRows, 0)
		for rs.Next() {
			var r channelRows
			if err := rs.Scan(&r.channel, &r.rows); err != nil {
				return err
			}
			out = append(out, r)
		}
		rows = out
		return nil
	})
	if err != nil {
		c.warn("hubsync_outbox_rows", err)
		return
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].channel < rows[j].channel })
	s.outboxRows = rows
	s.outboxRowsOK = true
}

func (c *HubCollector) loadOutboxPartitions(s *snapshot) {
	ctx, cancel := c.queryContext()
	defer cancel()
	var n int64
	if err := c.queryRow(ctx, sqlOutboxPartitions, nil, &n); err != nil {
		c.warn("hubsync_outbox_partitions", err)
		return
	}
	s.outboxParts = n
	s.outboxPartsOK = true
}

func (c *HubCollector) loadDefaultPartitionRows(s *snapshot) {
	ctx, cancel := c.queryContext()
	defer cancel()
	var n int64
	if err := c.queryRow(ctx, sqlDefaultPartitionRows, nil, &n); err != nil {
		c.warn("hubsync_default_partition_rows", err)
		return
	}
	s.defaultRows = n
	s.defaultRowsOK = true
}

func (c *HubCollector) loadPeerLag(s *snapshot, now time.Time) {
	ctx, cancel := c.queryContext()
	defer cancel()
	var rows []peerChannelValue
	err := c.queryRows(ctx, sqlPeerLag, []any{now}, func(rs pgx.Rows) error {
		out := make([]peerChannelValue, 0)
		for rs.Next() {
			var p peerChannelValue
			if err := rs.Scan(&p.peer, &p.channel, &p.value); err != nil {
				return err
			}
			out = append(out, p)
		}
		rows = out
		return nil
	})
	if err != nil {
		c.warn("hubsync_peer_lag_seconds", err)
		return
	}
	s.peerLag = c.trimPeerChannels(rows)
	s.peerLagOK = true
}

func (c *HubCollector) loadPeerBacklog(s *snapshot) {
	ctx, cancel := c.queryContext()
	defer cancel()
	var rows []peerChannelValue
	err := c.queryRows(ctx, sqlPeerBacklog, nil, func(rs pgx.Rows) error {
		out := make([]peerChannelValue, 0)
		for rs.Next() {
			var peer, channel string
			var n int64
			if err := rs.Scan(&peer, &channel, &n); err != nil {
				return err
			}
			out = append(out, peerChannelValue{peer: peer, channel: channel, value: float64(n)})
		}
		rows = out
		return nil
	})
	if err != nil {
		c.warn("hubsync_peer_backlog_rows", err)
		return
	}
	s.peerBacklog = c.trimPeerChannels(rows)
	s.peerBacklogOK = true
}

func (c *HubCollector) loadPeerReportedLag(s *snapshot) {
	ctx, cancel := c.queryContext()
	defer cancel()
	var rows []peerChannelValue
	err := c.queryRows(ctx, sqlPeerReportedLag, nil, func(rs pgx.Rows) error {
		out := make([]peerChannelValue, 0)
		for rs.Next() {
			var key, raw string
			if err := rs.Scan(&key, &raw); err != nil {
				return err
			}
			peer, ok := strings.CutPrefix(key, "telemetry:")
			if !ok || peer == "" {
				continue
			}
			var report struct {
				Lag map[string]struct {
					OldestAgeS *int64 `json:"oldest_age_s"`
				} `json:"lag"`
			}
			if err := json.Unmarshal([]byte(raw), &report); err != nil {
				continue
			}
			for channel, info := range report.Lag {
				if channel == "" || info.OldestAgeS == nil {
					continue
				}
				age := *info.OldestAgeS
				if age < 0 || age > maxReportedLagSeconds {
					continue
				}
				out = append(out, peerChannelValue{peer: peer, channel: channel, value: float64(age)})
			}
		}
		rows = out
		return nil
	})
	if err != nil {
		c.warn("hubsync_peer_reported_lag_seconds", err)
		return
	}
	s.peerReportedLag = c.trimPeerChannels(rows)
	s.peerReportedOK = true
}

func (c *HubCollector) loadPeerLastSeen(s *snapshot) {
	ctx, cancel := c.queryContext()
	defer cancel()
	var rows []peerValue
	err := c.queryRows(ctx, sqlPeerLastSeen, nil, func(rs pgx.Rows) error {
		out := make([]peerValue, 0)
		for rs.Next() {
			var p peerValue
			if err := rs.Scan(&p.peer, &p.value); err != nil {
				return err
			}
			out = append(out, p)
		}
		rows = out
		return nil
	})
	if err != nil {
		c.warn("hubsync_peer_last_seen_timestamp", err)
		return
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].peer < rows[j].peer })
	if len(rows) > maxPeerChannelSeries {
		rows = rows[:maxPeerChannelSeries]
		c.logTruncated()
	}
	s.peerLastSeen = rows
	s.peerLastSeenOK = true
}

func (c *HubCollector) loadCommitWaiters(s *snapshot) {
	ctx, cancel := c.queryContext()
	defer cancel()
	var n int64
	if err := c.queryRow(ctx, sqlCommitTicketWaiters, nil, &n); err != nil {
		c.warn("hubsync_commit_ticket_waiters", err)
		return
	}
	s.commitWaiters = n
	s.commitWaitersOK = true
}

func (c *HubCollector) loadNodeBlocked(s *snapshot) {
	ctx, cancel := c.queryContext()
	defer cancel()
	var nodes []string
	err := c.queryRows(ctx, sqlNodeBlocked, nil, func(rs pgx.Rows) error {
		out := make([]string, 0)
		for rs.Next() {
			var node string
			if err := rs.Scan(&node); err != nil {
				return err
			}
			out = append(out, node)
		}
		nodes = out
		return nil
	})
	if err != nil {
		c.warn("hubsync_node_blocked", err)
		return
	}
	sort.Strings(nodes)
	if len(nodes) > maxPeerChannelSeries {
		nodes = nodes[:maxPeerChannelSeries]
		c.logTruncated()
	}
	s.nodeBlocked = nodes
	s.nodeBlockedOK = true
}

func (c *HubCollector) loadPushErrors(s *snapshot) {
	ctx, cancel := c.queryContext()
	defer cancel()
	var nodes []string
	err := c.queryRows(ctx, sqlPushErrors, nil, func(rs pgx.Rows) error {
		out := make([]string, 0)
		for rs.Next() {
			var node string
			if err := rs.Scan(&node); err != nil {
				return err
			}
			out = append(out, node)
		}
		nodes = out
		return nil
	})
	if err != nil {
		c.warn("hubsync_push_error", err)
		return
	}
	sort.Strings(nodes)
	if len(nodes) > maxPeerChannelSeries {
		nodes = nodes[:maxPeerChannelSeries]
		c.logTruncated()
	}
	s.pushErrors = nodes
	s.pushErrorOK = true
}

func (c *HubCollector) trimPeerChannels(rows []peerChannelValue) []peerChannelValue {
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].peer != rows[j].peer {
			return rows[i].peer < rows[j].peer
		}
		return rows[i].channel < rows[j].channel
	})
	if len(rows) <= maxPeerChannelSeries {
		return rows
	}
	rows = rows[:maxPeerChannelSeries]
	c.logTruncated()
	return rows
}

func (c *HubCollector) logTruncated() {
	if c.truncLogged {
		return
	}
	c.truncLogged = true
	c.log.Warn("metrics: peer-channel series cardinality cap exceeded; truncating",
		"limit", maxPeerChannelSeries)
}
