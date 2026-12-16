package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/clock"
	"hubsync/internal/wire"
)

type fakeTelemetryRow struct {
	vals []any
	err  error
}

func (r fakeTelemetryRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	return telemetryAssign(dest, r.vals)
}

type fakeTelemetryRows struct {
	pgx.Rows
	rows [][]any
	i    int
	err  error
}

func (r *fakeTelemetryRows) Next() bool {
	if r.i >= len(r.rows) {
		return false
	}
	r.i++
	return true
}

func (r *fakeTelemetryRows) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	return telemetryAssign(dest, r.rows[r.i-1])
}

func (r *fakeTelemetryRows) Close()     {}
func (r *fakeTelemetryRows) Err() error { return r.err }

func telemetryAssign(dest, vals []any) error {
	if len(dest) != len(vals) {
		return fmt.Errorf("scan: %d destinations, %d values", len(dest), len(vals))
	}
	for i, d := range dest {
		rv := reflect.ValueOf(d)
		if rv.Kind() != reflect.Pointer || rv.IsNil() {
			return fmt.Errorf("scan: dest %d is not a pointer", i)
		}
		ev := rv.Elem()
		v := reflect.ValueOf(vals[i])
		if !v.Type().AssignableTo(ev.Type()) {
			return fmt.Errorf("scan: cannot assign %T to %s", vals[i], ev.Type())
		}
		ev.Set(v)
	}
	return nil
}

type fakeTelemetryDB struct {
	mu           sync.Mutex
	calls        map[string]int
	rowVals      map[string]any
	rowsOverride map[string][]any
	rowErr       map[string]error
	qRows        map[string][][]any
	qErr         map[string]error
	block        bool
}

func newFakeTelemetryDB() *fakeTelemetryDB {
	return &fakeTelemetryDB{
		calls:   map[string]int{},
		rowVals: map[string]any{},
		rowErr:  map[string]error{},
		qRows:   map[string][][]any{},
		qErr:    map[string]error{},
	}
}

func (f *fakeTelemetryDB) wait(ctx context.Context) error {
	if !f.block {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(5 * time.Second):
		return errors.New("fake db block timed out")
	}
}

func (f *fakeTelemetryDB) count(sql string) {
	f.mu.Lock()
	f.calls[sql]++
	f.mu.Unlock()
}

func (f *fakeTelemetryDB) callCount(sql string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[sql]
}

func (f *fakeTelemetryDB) Query(ctx context.Context, sql string, _ ...any) (pgx.Rows, error) {
	f.count(sql)
	if err := f.wait(ctx); err != nil {
		return nil, err
	}
	if err := f.qErr[sql]; err != nil {
		return nil, err
	}
	return &fakeTelemetryRows{rows: f.qRows[sql]}, nil
}

func (f *fakeTelemetryDB) QueryRow(ctx context.Context, sql string, _ ...any) pgx.Row {
	f.count(sql)
	if err := f.wait(ctx); err != nil {
		return fakeTelemetryRow{err: err}
	}
	if err := f.rowErr[sql]; err != nil {
		return fakeTelemetryRow{err: err}
	}
	if vals, ok := f.rowsOverride[sql]; ok {
		return fakeTelemetryRow{vals: vals}
	}
	return fakeTelemetryRow{vals: []any{f.rowVals[sql]}}
}

type fakeTelemetryFS struct {
	free, total int64
	err         error
	calls       int
}

func (f *fakeTelemetryFS) StatFS(string) (int64, int64, error) {
	f.calls++
	return f.free, f.total, f.err
}

func testCollector(clk clock.Clock, db telemetryQuerier, fs telemetryFS) (*telemetryCollector, *telemetryCounters) {
	counters := &telemetryCounters{}
	c := &telemetryCollector{
		clk:          clk,
		db:           db,
		fs:           fs,
		dataDir:      "/data",
		compression:  "zstd",
		startedAt:    clk.Now().UTC().Add(-90 * time.Second),
		timeout:      time.Second,
		expensiveTTL: 60 * time.Second,
		log:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		counters:     counters,
	}
	return c, counters
}

func TestD027_AgentTelemetryCollector_AllFields(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	db := newFakeTelemetryDB()
	db.rowVals[sqlAgentTelemetryDBBytes] = int64(1000)
	db.rowVals[sqlAgentTelemetryOutboxRows] = int64(55)
	db.rowVals[sqlAgentTelemetryOldestTxnAge] = int64(7)
	db.rowVals[sqlAgentTelemetryCaptureStats] = 1.25
	db.rowVals[sqlAgentTelemetryOpenTxnAge] = int64(3)
	db.qRows[sqlAgentTelemetryLag] = [][]any{{"trading", int64(2), int64(30)}}
	db.rowsOverride = map[string][]any{
		sqlAgentTelemetryBacklog: {int64(44), int64(5)},
	}
	fs := &fakeTelemetryFS{free: 300, total: 500}
	c, counters := testCollector(fc, db, fs)
	counters.retries.Store(3)
	counters.timeouts.Store(4)
	counters.sentRows.Add(t0, 11)
	counters.recvRows.Add(t0, 22)
	counters.observeRTT(10 * time.Millisecond)
	counters.observeRTT(20 * time.Millisecond)

	lag, tel := c.collect(context.Background())
	if len(lag) != 1 || lag["trading"].PendingTxns != 2 || lag["trading"].OldestAgeS != 30 {
		t.Fatalf("lag = %+v", lag)
	}
	if tel == nil {
		t.Fatal("nil telemetry")
	}
	if tel.UptimeS == nil || *tel.UptimeS != 90 {
		t.Errorf("uptime_s = %v, want 90", tel.UptimeS)
	}
	if tel.DiskFreeBytes == nil || *tel.DiskFreeBytes != 300 ||
		tel.DiskTotalBytes == nil || *tel.DiskTotalBytes != 500 {
		t.Errorf("disk = %v/%v", tel.DiskFreeBytes, tel.DiskTotalBytes)
	}
	if tel.DBBytes == nil || *tel.DBBytes != 1000 {
		t.Errorf("db_bytes = %v", tel.DBBytes)
	}
	if tel.OutboxRows == nil || *tel.OutboxRows != 55 {
		t.Errorf("outbox_rows = %v", tel.OutboxRows)
	}
	if tel.OutboxOldestAgeS == nil || *tel.OutboxOldestAgeS != 7 {
		t.Errorf("outbox_oldest_age_s = %v", tel.OutboxOldestAgeS)
	}
	if tel.CaptureP50Ms == nil || tel.CaptureP50Ms.String() != "1.25" ||
		tel.CaptureP99Ms == nil || tel.CaptureP99Ms.String() != "1.25" {
		t.Errorf("capture ms = %v/%v", tel.CaptureP50Ms, tel.CaptureP99Ms)
	}
	if tel.OldestOpenTxnAgeS == nil || *tel.OldestOpenTxnAgeS != 3 {
		t.Errorf("oldest_open_txn_age_s = %v", tel.OldestOpenTxnAgeS)
	}
	if tel.BacklogRows == nil || *tel.BacklogRows != 44 || tel.BacklogTxns == nil || *tel.BacklogTxns != 5 {
		t.Errorf("backlog = %v/%v", tel.BacklogRows, tel.BacklogTxns)
	}
	if tel.MemoryBytes == nil || *tel.MemoryBytes <= 0 || tel.Goroutines == nil || *tel.Goroutines <= 0 {
		t.Errorf("memory/goroutines = %v/%v", tel.MemoryBytes, tel.Goroutines)
	}
	if tel.Compression != "zstd" || tel.Retries == nil || *tel.Retries != 3 ||
		tel.Timeouts == nil || *tel.Timeouts != 4 {
		t.Errorf("compression/counters = %q/%v/%v", tel.Compression, tel.Retries, tel.Timeouts)
	}
	if tel.SentTodayRows == nil || *tel.SentTodayRows != 11 ||
		tel.ReceivedTodayRows == nil || *tel.ReceivedTodayRows != 22 {
		t.Errorf("today rows = %v/%v", tel.SentTodayRows, tel.ReceivedTodayRows)
	}
	if tel.RTTMs == nil {
		t.Fatal("rtt_ms = nil, want EWMA of 10 then 20")
	}
	if got, _ := tel.RTTMs.Float64(); math.Abs(got-12.0) > 1e-9 {
		t.Errorf("rtt_ms = %v, want 12 (EWMA of 10 then 20)", got)
	}
	if fs.calls != 1 {
		t.Errorf("statfs calls = %d, want 1", fs.calls)
	}
}

func TestD027_AgentTelemetryCollector_ExpensiveCache(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	db := newFakeTelemetryDB()
	db.rowVals[sqlAgentTelemetryDBBytes] = int64(1000)
	db.rowVals[sqlAgentTelemetryOutboxRows] = int64(1)
	db.rowVals[sqlAgentTelemetryOldestTxnAge] = int64(0)
	db.rowVals[sqlAgentTelemetryCaptureStats] = 1.0
	db.rowVals[sqlAgentTelemetryOpenTxnAge] = int64(0)
	db.qRows[sqlAgentTelemetryLag] = nil
	db.rowsOverride = map[string][]any{sqlAgentTelemetryBacklog: {int64(0), int64(0)}}
	c, _ := testCollector(fc, db, &fakeTelemetryFS{})

	c.collect(context.Background())
	c.collect(context.Background())
	if got := db.callCount(sqlAgentTelemetryDBBytes); got != 1 {
		t.Fatalf("db_bytes query calls within TTL = %d, want 1", got)
	}
	if got := db.callCount(sqlAgentTelemetryCaptureStats); got != 1 {
		t.Fatalf("capture stats query calls within TTL = %d, want 1", got)
	}
	if got := db.callCount(sqlAgentTelemetryBacklog); got != 2 {
		t.Fatalf("cheap backlog query calls = %d, want 2", got)
	}
	fc.Advance(61 * time.Second)
	c.collect(context.Background())
	if got := db.callCount(sqlAgentTelemetryDBBytes); got != 2 {
		t.Fatalf("db_bytes query calls after TTL = %d, want 2", got)
	}
	if got := db.callCount(sqlAgentTelemetryCaptureStats); got != 2 {
		t.Fatalf("capture stats query calls after TTL = %d, want 2", got)
	}
}

func TestD027_AgentTelemetryCollector_TimeoutOmitsFields(t *testing.T) {
	fc := &clock.Fake{T: time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)}
	db := newFakeTelemetryDB()
	db.block = true
	fs := &fakeTelemetryFS{err: errors.New("statfs boom")}
	c, _ := testCollector(fc, db, fs)
	c.timeout = 20 * time.Millisecond

	start := time.Now()
	lag, tel := c.collect(context.Background())
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("collect took %s with blocking db, want bounded by query timeout", elapsed)
	}
	if lag == nil || len(lag) != 0 {
		t.Fatalf("lag = %#v, want non-nil empty map", lag)
	}
	if tel == nil {
		t.Fatal("nil telemetry")
	}
	for name, p := range map[string]*int64{
		"disk_free": tel.DiskFreeBytes, "disk_total": tel.DiskTotalBytes,
		"db_bytes": tel.DBBytes, "outbox_rows": tel.OutboxRows,
		"outbox_oldest": tel.OutboxOldestAgeS, "oldest_open_txn": tel.OldestOpenTxnAgeS,
		"backlog_rows": tel.BacklogRows, "backlog_txns": tel.BacklogTxns,
	} {
		if p != nil {
			t.Errorf("%s = %d, want absent on failure", name, *p)
		}
	}
	for name, p := range map[string]*json.Number{
		"capture_p50": tel.CaptureP50Ms, "capture_p99": tel.CaptureP99Ms,
	} {
		if p != nil {
			t.Errorf("%s = %v, want absent on failure", name, *p)
		}
	}
	if tel.UptimeS == nil || *tel.UptimeS != 90 {
		t.Errorf("uptime_s = %v, want 90", tel.UptimeS)
	}
}

func TestD027_AgentTelemetryCounters_MidnightAndEWMA(t *testing.T) {
	fc := &clock.Fake{T: time.Date(2026, 12, 16, 23, 59, 59, 0, time.UTC)}
	var c telemetryCounters
	c.sentRows.Add(fc.Now(), 5)
	if got := c.sentRows.Load(fc.Now()); got != 5 {
		t.Fatalf("sent rows before midnight = %d, want 5", got)
	}
	fc.Advance(2 * time.Second)
	if got := c.sentRows.Load(fc.Now()); got != 0 {
		t.Fatalf("sent rows after midnight = %d, want 0", got)
	}
	c.sentRows.Add(fc.Now(), 3)
	if got := c.sentRows.Load(fc.Now()); got != 3 {
		t.Fatalf("sent rows next day = %d, want 3", got)
	}

	c.observeRTT(10 * time.Millisecond)
	if ms, ok := c.rttMs(); !ok || ms != 10 {
		t.Fatalf("first rtt = %v/%v, want 10/true", ms, ok)
	}
	c.observeRTT(20 * time.Millisecond)
	if ms, ok := c.rttMs(); !ok || math.Abs(ms-12) > 1e-9 {
		t.Fatalf("second rtt = %v/%v, want 12/true", ms, ok)
	}
	c.observeRTT(0)
	if ms, ok := c.rttMs(); !ok || math.Abs(ms-9.6) > 1e-9 {
		t.Fatalf("third rtt = %v/%v, want 9.6/true", ms, ok)
	}

	c.recordHubError(context.DeadlineExceeded)
	if c.timeouts.Load() != 1 || c.retries.Load() != 0 {
		t.Fatalf("after deadline: timeouts=%d retries=%d", c.timeouts.Load(), c.retries.Load())
	}
	c.recordHubError(errors.New("connection refused"))
	if c.timeouts.Load() != 1 || c.retries.Load() != 1 {
		t.Fatalf("after error: timeouts=%d retries=%d", c.timeouts.Load(), c.retries.Load())
	}
}

func TestD027_AgentTelemetryHelloIncludesGauges(t *testing.T) {
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		writeHelloOK(w, 1, "active")
	})
	opts := testOptions(hub.URL())
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := a.Hello(context.Background()); err != nil {
		t.Fatalf("first Hello: %v", err)
	}
	if _, err := a.Hello(context.Background()); err != nil {
		t.Fatalf("second Hello: %v", err)
	}
	reqs := hub.requests()
	if len(reqs) != 2 {
		t.Fatalf("requests = %d, want 2", len(reqs))
	}
	var first wire.HelloRequest
	if err := json.Unmarshal(reqs[0].Body, &first); err != nil {
		t.Fatalf("decode first hello: %v", err)
	}
	if first.Telemetry == nil {
		t.Fatal("first hello missing telemetry")
	}
	if first.Telemetry.UptimeS == nil || *first.Telemetry.UptimeS != 0 {
		t.Errorf("first uptime_s = %v, want 0", first.Telemetry.UptimeS)
	}
	if first.Telemetry.Compression != "zstd" {
		t.Errorf("first compression = %q, want zstd", first.Telemetry.Compression)
	}
	if first.Telemetry.RTTMs != nil {
		t.Errorf("first rtt_ms = %v, want absent before a previous hello", *first.Telemetry.RTTMs)
	}
	var second wire.HelloRequest
	if err := json.Unmarshal(reqs[1].Body, &second); err != nil {
		t.Fatalf("decode second hello: %v", err)
	}
	if second.Telemetry == nil || second.Telemetry.RTTMs == nil {
		t.Fatalf("second rtt_ms = %+v, want present and >= 0", second.Telemetry)
	}
	if v, err := second.Telemetry.RTTMs.Float64(); err != nil || v < 0 {
		t.Fatalf("second rtt_ms = %v (%v), want >= 0", v, err)
	}
}
