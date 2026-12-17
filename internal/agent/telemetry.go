package agent

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/clock"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

const (
	agentTelemetryQueryTimeout = 2 * time.Second
	agentTelemetryExpensiveTTL = 60 * time.Second
	rttEWMAAlpha               = 0.2
)

var (
	sqlAgentTelemetryDBBytes      = sqlfs.Must("agent_telemetry_db_bytes.sql")
	sqlAgentTelemetryOutboxRows   = sqlfs.Must("agent_telemetry_outbox_rows.sql")
	sqlAgentTelemetryOldestTxnAge = sqlfs.Must("agent_telemetry_oldest_txn_age.sql")
	sqlAgentTelemetryCaptureStats = sqlfs.Must("agent_telemetry_capture_stats.sql")
	sqlAgentTelemetryOpenTxnAge   = sqlfs.Must("agent_telemetry_open_txn_age.sql")
	sqlAgentTelemetryLag          = sqlfs.Must("agent_telemetry_lag.sql")
	sqlAgentTelemetryBacklog      = sqlfs.Must("agent_telemetry_backlog.sql")
)

// telemetryQuerier is the subset of *pgxpool.Pool the collector uses.
type telemetryQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// telemetryFS abstracts statfs so disk gauges can be tested without a data
// directory.
type telemetryFS interface {
	StatFS(path string) (freeBytes, totalBytes int64, err error)
}

type osTelemetryFS struct{}

func (osTelemetryFS) StatFS(path string) (int64, int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, 0, err
	}
	free := statfsBytes(st.Bavail, st.Bsize)
	total := statfsBytes(st.Blocks, st.Bsize)
	return free, total, nil
}

func statfsBytes(blocks uint64, bsize int64) int64 {
	if blocks == 0 || bsize <= 0 {
		return 0
	}
	if blocks > uint64(math.MaxInt64/bsize) { //nolint:gosec // bsize > 0 is checked above
		return math.MaxInt64
	}
	return int64(blocks) * bsize //nolint:gosec // bounded by the saturation check above
}

func saturatingInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v) //nolint:gosec // bounded by the saturation check above
}

// telemetryCounters are the agent-side in-memory gauges. They use atomics so
// push, pull and hello never take a lock on their hot paths.
type telemetryCounters struct {
	retries  atomic.Int64
	timeouts atomic.Int64
	sentRows dailyCounter
	recvRows dailyCounter
	// rttNs stores EWMA nanoseconds plus one; zero means no hello completed yet.
	rttNs atomic.Int64
	calls callStats // per-call timing and counts, see calltimer.go
}

func (c *telemetryCounters) addSent(now time.Time, rows int64) {
	if rows > 0 {
		c.sentRows.Add(now, rows)
	}
}

func (c *telemetryCounters) addReceived(now time.Time, rows int64) {
	if rows > 0 {
		c.recvRows.Add(now, rows)
	}
}

func (c *telemetryCounters) recordHubError(err error) {
	if err == nil {
		return
	}
	if isTimeoutError(err) {
		c.timeouts.Add(1)
		return
	}
	c.retries.Add(1)
}

func isTimeoutError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var ne interface{ Timeout() bool }
	return errors.As(err, &ne) && ne.Timeout()
}

func (c *telemetryCounters) observeRTT(d time.Duration) {
	ns := d.Nanoseconds()
	if ns < 0 {
		ns = 0
	}
	for {
		v := c.rttNs.Load()
		if v == 0 {
			if c.rttNs.CompareAndSwap(0, ns+1) {
				return
			}
			continue
		}
		old := v - 1
		next := old + int64(float64(ns-old)*rttEWMAAlpha)
		if c.rttNs.CompareAndSwap(v, next+1) {
			return
		}
	}
}

func (c *telemetryCounters) rttMs() (float64, bool) {
	v := c.rttNs.Load()
	if v == 0 {
		return 0, false
	}
	return float64(v-1) / 1e6, true
}

type dailyBucket struct {
	day int64
	n   atomic.Int64
}

// dailyCounter resets at 00:00 UTC using the injected clock. Old buckets are
// dropped when the day changes, so no lock is needed on the add path.
type dailyCounter struct {
	p atomic.Pointer[dailyBucket]
}

func startOfUTCDay(t time.Time) int64 {
	y, m, d := t.UTC().Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Unix()
}

func (c *dailyCounter) bucket(now time.Time) *dailyBucket {
	day := startOfUTCDay(now)
	for {
		b := c.p.Load()
		if b != nil && b.day == day {
			return b
		}
		nb := &dailyBucket{day: day}
		if c.p.CompareAndSwap(b, nb) {
			return nb
		}
	}
}

func (c *dailyCounter) Add(now time.Time, n int64) {
	c.bucket(now).n.Add(n)
}

func (c *dailyCounter) Load(now time.Time) int64 {
	return c.bucket(now).n.Load()
}

type telemetryExpensive struct {
	dbBytes       int64
	hasDBBytes    bool
	captureMeanMs float64
	hasCapture    bool
}

type telemetryCollector struct {
	clk          clock.Clock
	db           telemetryQuerier
	fs           telemetryFS
	dataDir      string
	compression  string
	startedAt    time.Time
	timeout      time.Duration
	expensiveTTL time.Duration
	log          *slog.Logger
	counters     *telemetryCounters

	mu     sync.Mutex
	exp    telemetryExpensive
	expAt  time.Time
	expSet bool
}

type telemetryState struct {
	counters  telemetryCounters
	collector telemetryCollector
}

func newTelemetryState(o Options, clk clock.Clock, log *slog.Logger) *telemetryState {
	comp := o.Compression
	if comp == "" {
		comp = defaultCompression
	}
	if log == nil {
		log = slog.Default()
	}
	ts := &telemetryState{}
	ts.collector = telemetryCollector{
		clk:          clk,
		fs:           osTelemetryFS{},
		dataDir:      o.DataDir,
		compression:  comp,
		startedAt:    clk.Now().UTC(),
		timeout:      agentTelemetryQueryTimeout,
		expensiveTTL: agentTelemetryExpensiveTTL,
		log:          log,
		counters:     &ts.counters,
	}
	if o.Pool != nil {
		ts.collector.db = o.Pool
	}
	return ts
}

func (a *Agent) recordHubFailure(err error) {
	if a.telemetry == nil || err == nil || errors.Is(err, context.Canceled) {
		return
	}
	a.telemetry.counters.recordHubError(err)
}

func (a *Agent) addSentRows(rows int64) {
	if a.telemetry != nil {
		a.telemetry.counters.addSent(a.clock.Now().UTC(), rows)
	}
}

func (a *Agent) addReceivedRows(rows int64) {
	if a.telemetry != nil {
		a.telemetry.counters.addReceived(a.clock.Now().UTC(), rows)
	}
}

func (a *Agent) observeHelloRTT(d time.Duration) {
	if a.telemetry != nil {
		a.telemetry.counters.observeRTT(d)
	}
}

func (a *Agent) collectHelloTelemetry(ctx context.Context) (map[string]wire.LagInfo, *wire.Telemetry) {
	if a.telemetry == nil {
		return map[string]wire.LagInfo{}, nil
	}
	return a.telemetry.collector.collect(ctx)
}

func telemetryInt64Ptr(v int64) *int64 { return &v }

func telemetryNumber(v float64) *json.Number {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil
	}
	n := json.Number(strconv.FormatFloat(v, 'f', -1, 64))
	return &n
}

func (c *telemetryCollector) collect(ctx context.Context) (map[string]wire.LagInfo, *wire.Telemetry) {
	now := c.clk.Now().UTC()
	lag := make(map[string]wire.LagInfo)

	uptime := int64(now.Sub(c.startedAt).Seconds())
	if uptime < 0 {
		uptime = 0
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	tel := &wire.Telemetry{
		UptimeS:           telemetryInt64Ptr(uptime),
		MemoryBytes:       telemetryInt64Ptr(saturatingInt64(ms.Sys)),
		Goroutines:        telemetryInt64Ptr(int64(runtime.NumGoroutine())),
		Compression:       c.compression,
		Retries:           telemetryInt64Ptr(c.counters.retries.Load()),
		Timeouts:          telemetryInt64Ptr(c.counters.timeouts.Load()),
		SentTodayRows:     telemetryInt64Ptr(c.counters.sentRows.Load(now)),
		ReceivedTodayRows: telemetryInt64Ptr(c.counters.recvRows.Load(now)),
	}
	if rtt, ok := c.counters.rttMs(); ok {
		tel.RTTMs = telemetryNumber(rtt)
	}
	c.counters.calls.fill(now, tel)

	if c.dataDir != "" && c.fs != nil {
		if free, total, err := c.fs.StatFS(c.dataDir); err == nil {
			tel.DiskFreeBytes = telemetryInt64Ptr(free)
			tel.DiskTotalBytes = telemetryInt64Ptr(total)
		}
	}

	if c.db == nil {
		return lag, tel
	}

	timeout := c.timeout
	if timeout <= 0 {
		timeout = agentTelemetryQueryTimeout
	}
	qctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if v, err := c.queryInt64(qctx, sqlAgentTelemetryOutboxRows); err == nil {
		tel.OutboxRows = telemetryInt64Ptr(v)
	} else {
		c.logQueryError("outbox_rows", err)
	}
	if v, err := c.queryInt64(qctx, sqlAgentTelemetryOldestTxnAge, now); err == nil {
		tel.OutboxOldestAgeS = telemetryInt64Ptr(v)
	} else {
		c.logQueryError("outbox_oldest_age_s", err)
	}
	if v, err := c.queryInt64(qctx, sqlAgentTelemetryOpenTxnAge, now); err == nil {
		tel.OldestOpenTxnAgeS = telemetryInt64Ptr(v)
	} else {
		c.logQueryError("oldest_open_txn_age_s", err)
	}
	if rows, txns, err := c.queryBacklog(qctx); err == nil {
		tel.BacklogRows = telemetryInt64Ptr(rows)
		tel.BacklogTxns = telemetryInt64Ptr(txns)
	} else {
		c.logQueryError("backlog", err)
	}
	if l, err := c.queryLag(qctx, now); err == nil {
		lag = l
	} else {
		c.logQueryError("lag", err)
	}

	exp := c.expensive(qctx, now)
	if exp.hasDBBytes {
		tel.DBBytes = telemetryInt64Ptr(exp.dbBytes)
	}
	if exp.hasCapture {
		tel.CaptureMeanMs = telemetryNumber(exp.captureMeanMs)
	}
	return lag, tel
}

func (c *telemetryCollector) logQueryError(name string, err error) {
	if c.log != nil {
		c.log.Debug("agent telemetry query failed", "query", name, "error", err)
	}
}

func (c *telemetryCollector) queryInt64(ctx context.Context, query string, args ...any) (int64, error) {
	var v int64
	if err := c.db.QueryRow(ctx, query, args...).Scan(&v); err != nil {
		return 0, err
	}
	return v, nil
}

func (c *telemetryCollector) queryBacklog(ctx context.Context) (int64, int64, error) {
	var rows, txns int64
	if err := c.db.QueryRow(ctx, sqlAgentTelemetryBacklog, hubPeer).Scan(&rows, &txns); err != nil {
		return 0, 0, err
	}
	return rows, txns, nil
}

func (c *telemetryCollector) queryLag(ctx context.Context, now time.Time) (map[string]wire.LagInfo, error) {
	rows, err := c.db.Query(ctx, sqlAgentTelemetryLag, now, hubPeer)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]wire.LagInfo)
	for rows.Next() {
		var channel string
		var pending, age int64
		if err := rows.Scan(&channel, &pending, &age); err != nil {
			return nil, err
		}
		out[channel] = wire.LagInfo{PendingTxns: pending, OldestAgeS: age}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *telemetryCollector) expensive(qctx context.Context, now time.Time) telemetryExpensive {
	ttl := c.expensiveTTL
	if ttl <= 0 {
		ttl = agentTelemetryExpensiveTTL
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.expSet && now.Before(c.expAt.Add(ttl)) {
		return c.exp
	}
	var out telemetryExpensive
	if v, err := c.queryInt64(qctx, sqlAgentTelemetryDBBytes); err == nil {
		out.dbBytes = v
		out.hasDBBytes = true
	} else {
		c.logQueryError("db_bytes", err)
	}
	var capture float64
	if err := c.db.QueryRow(qctx, sqlAgentTelemetryCaptureStats).Scan(&capture); err == nil &&
		!math.IsNaN(capture) && capture >= 0 {
		out.captureMeanMs = capture
		out.hasCapture = true
	} else if err != nil {
		c.logQueryError("capture_mean", err)
	}
	c.exp = out
	c.expAt = now
	c.expSet = true
	return out
}
