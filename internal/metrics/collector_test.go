package metrics

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"hubsync/internal/clock"
)

// fakeRows embeds pgx.Rows to satisfy its large interface; only Next, Scan,
// Err and Close are used by the collector.
type fakeRows struct {
	pgx.Rows
	rows [][]any
	err  error
	i    int
}

func (r *fakeRows) Next() bool {
	if r.i >= len(r.rows) {
		return false
	}
	r.i++
	return true
}

func (r *fakeRows) Scan(dest ...any) error {
	if r.i == 0 || r.i > len(r.rows) {
		return errors.New("fakeRows: Scan without Next")
	}
	return assignRow(dest, r.rows[r.i-1])
}

func (r *fakeRows) Err() error { return r.err }
func (r *fakeRows) Close()     {}

type fakeRow struct {
	vals []any
	err  error
}

func (r *fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	return assignRow(dest, r.vals)
}

func assignRow(dest []any, vals []any) error {
	if len(dest) != len(vals) {
		return fmt.Errorf("scan: %d destinations, %d values", len(dest), len(vals))
	}
	for i := range dest {
		switch d := dest[i].(type) {
		case *string:
			v, ok := vals[i].(string)
			if !ok {
				return fmt.Errorf("scan column %d: got %T, want string", i, vals[i])
			}
			*d = v
		case *int64:
			switch v := vals[i].(type) {
			case int64:
				*d = v
			case int:
				*d = int64(v)
			default:
				return fmt.Errorf("scan column %d: got %T, want int64", i, vals[i])
			}
		case *float64:
			switch v := vals[i].(type) {
			case float64:
				*d = v
			case int64:
				*d = float64(v)
			default:
				return fmt.Errorf("scan column %d: got %T, want float64", i, vals[i])
			}
		default:
			return fmt.Errorf("scan column %d: unsupported destination %T", i, dest[i])
		}
	}
	return nil
}

type queryFn func(ctx context.Context, args ...any) (pgx.Rows, error)
type rowFn func(ctx context.Context, args ...any) (pgx.Row, error)

type fakeQuerier struct {
	mu       sync.Mutex
	calls    int
	queryFns map[string]queryFn
	rowFns   map[string]rowFn
}

func newFakeQuerier() *fakeQuerier {
	return &fakeQuerier{
		queryFns: map[string]queryFn{},
		rowFns:   map[string]rowFn{},
	}
}

func (f *fakeQuerier) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	f.mu.Lock()
	f.calls++
	fn := f.queryFns[sql]
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, args...)
	}
	return &fakeRows{}, nil
}

func (f *fakeQuerier) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	f.mu.Lock()
	f.calls++
	fn := f.rowFns[sql]
	f.mu.Unlock()
	if fn == nil {
		return &fakeRow{err: fmt.Errorf("unexpected QueryRow: %q", sql)}
	}
	row, err := fn(ctx, args...)
	if err != nil {
		return &fakeRow{err: err}
	}
	return row
}

func (f *fakeQuerier) callsCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeQuerier) setRows(sql string, rows ...[]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queryFns[sql] = func(context.Context, ...any) (pgx.Rows, error) {
		return &fakeRows{rows: rows}, nil
	}
}

func (f *fakeQuerier) setRowErr(sql string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rowFns[sql] = func(context.Context, ...any) (pgx.Row, error) {
		return nil, err
	}
}

func (f *fakeQuerier) setScalar(sql string, vals ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rowFns[sql] = func(context.Context, ...any) (pgx.Row, error) {
		return &fakeRow{vals: vals}, nil
	}
}

func emptyFakeQuerier() *fakeQuerier {
	f := newFakeQuerier()
	f.setScalar(sqlOutboxRelTuples, int64(0))
	f.setRows(sqlOutboxRowsExact)
	f.setScalar(sqlOutboxPartitions, int64(0))
	f.setScalar(sqlDefaultPartitionRows, int64(0))
	f.setRows(sqlPeerLag)
	f.setRows(sqlPeerBacklog)
	f.setRows(sqlPeerReportedLag)
	f.setRows(sqlPeerLastSeen)
	f.setScalar(sqlCommitTicketWaiters, int64(0))
	return f
}

type logBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func testLogger() (*slog.Logger, *logBuf) {
	b := &logBuf{}
	return slog.New(slog.NewTextHandler(b, &slog.HandlerOptions{Level: slog.LevelDebug})), b
}

func gatherFamilies(t *testing.T, c *HubCollector) map[string]*dto.MetricFamily {
	t.Helper()
	reg := prometheus.NewRegistry()
	if err := reg.Register(c); err != nil {
		t.Fatalf("register collector: %v", err)
	}
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	out := make(map[string]*dto.MetricFamily, len(mfs))
	for _, mf := range mfs {
		out[mf.GetName()] = mf
	}
	return out
}

func labelsOf(m *dto.Metric) map[string]string {
	out := make(map[string]string, len(m.GetLabel()))
	for _, l := range m.GetLabel() {
		out[l.GetName()] = l.GetValue()
	}
	return out
}

func TestMetrics_CacheTTLHonoursFakeClock(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: t0}
	f := emptyFakeQuerier()
	log, _ := testLogger()
	c := NewHubCollector(f, clk, log)

	collectOnce := func() {
		t.Helper()
		_ = gatherFamilies(t, c)
	}

	collectOnce()
	first := f.callsCount()
	if first == 0 {
		t.Fatal("first scrape made no queries")
	}

	collectOnce()
	if got := f.callsCount(); got != first {
		t.Fatalf("cached scrape made queries: calls %d, want %d", got, first)
	}

	clk.Advance(4 * time.Second)
	collectOnce()
	if got := f.callsCount(); got != first {
		t.Fatalf("scrape within TTL made queries: calls %d, want %d", got, first)
	}

	clk.Advance(time.Second)
	collectOnce()
	if got := f.callsCount(); got <= first {
		t.Fatalf("scrape after TTL did not refresh: calls %d, want > %d", got, first)
	}
}

func TestMetrics_FailedQueryOmitsFamilyAndDoesNotPanic(t *testing.T) {
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	f := emptyFakeQuerier()
	f.setRowErr(sqlOutboxPartitions, errors.New("db unavailable"))
	f.setScalar(sqlDefaultPartitionRows, int64(2))
	log, buf := testLogger()
	c := NewHubCollector(f, clk, log)

	mfs := gatherFamilies(t, c)
	if _, ok := mfs["hubsync_outbox_partitions"]; ok {
		t.Fatal("failed family hubsync_outbox_partitions was emitted")
	}
	if _, ok := mfs["hubsync_default_partition_rows"]; !ok {
		t.Fatal("healthy family hubsync_default_partition_rows was omitted")
	}
	logged := buf.String()
	if !strings.Contains(logged, "level=WARN") {
		t.Fatalf("failed query was not logged at WARN: %s", logged)
	}
	if !strings.Contains(logged, "hubsync_outbox_partitions") {
		t.Fatalf("log does not name the failed metric: %s", logged)
	}
}

func TestMetrics_QueryTimeoutOmitsFamily(t *testing.T) {
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	f := emptyFakeQuerier()
	f.mu.Lock()
	f.rowFns[sqlOutboxPartitions] = func(ctx context.Context, _ ...any) (pgx.Row, error) {
		<-ctx.Done()
		return &fakeRow{err: ctx.Err()}, nil
	}
	f.mu.Unlock()
	log, buf := testLogger()
	c := newHubCollector(f, clk, log, 20*time.Millisecond, defaultCacheTTL)

	start := time.Now()
	mfs := gatherFamilies(t, c)
	elapsed := time.Since(start)
	if elapsed > time.Second {
		t.Fatalf("scrape blocked for %s, want under 1s with 20ms timeout", elapsed)
	}
	if _, ok := mfs["hubsync_outbox_partitions"]; ok {
		t.Fatal("timed-out family was emitted")
	}
	if !strings.Contains(buf.String(), "level=WARN") {
		t.Fatalf("timeout was not logged at WARN: %s", buf.String())
	}
}

func TestMetrics_PeerChannelCardinalityCap(t *testing.T) {
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	f := emptyFakeQuerier()
	makeLag := func() [][]any {
		rows := make([][]any, 0, maxPeerChannelSeries+1)
		for i := maxPeerChannelSeries; i >= 0; i-- {
			rows = append(rows, []any{fmt.Sprintf("store-%04d", i), "trading", float64(i)})
		}
		return rows
	}
	makeBacklog := func() [][]any {
		rows := make([][]any, 0, maxPeerChannelSeries+1)
		for i := maxPeerChannelSeries; i >= 0; i-- {
			rows = append(rows, []any{fmt.Sprintf("store-%04d", i), "trading", int64(i)})
		}
		return rows
	}
	makeReported := func() [][]any {
		rows := make([][]any, 0, maxPeerChannelSeries+1)
		for i := maxPeerChannelSeries; i >= 0; i-- {
			rows = append(rows, []any{
				fmt.Sprintf("telemetry:store-%04d", i),
				fmt.Sprintf(`{"lag":{"trading":{"pending_txns":1,"oldest_age_s":%d}}}`, i),
			})
		}
		return rows
	}
	f.setRows(sqlPeerLag, makeLag()...)
	f.setRows(sqlPeerBacklog, makeBacklog()...)
	f.setRows(sqlPeerReportedLag, makeReported()...)
	log, buf := testLogger()
	c := NewHubCollector(f, clk, log)

	first := gatherFamilies(t, c)
	for _, family := range []string{
		"hubsync_peer_lag_seconds",
		"hubsync_peer_backlog_rows",
		"hubsync_peer_reported_lag_seconds",
	} {
		mf, ok := first[family]
		if !ok {
			t.Fatalf("family %s missing", family)
		}
		if got := len(mf.GetMetric()); got != maxPeerChannelSeries {
			t.Fatalf("%s series = %d, want cap %d", family, got, maxPeerChannelSeries)
		}
	}
	for _, family := range []string{"hubsync_peer_lag_seconds", "hubsync_peer_reported_lag_seconds"} {
		for _, m := range first[family].GetMetric() {
			if labelsOf(m)["peer"] == "store-2000" {
				t.Fatalf("%s sort/truncate kept store-2000; want deterministic first 2000", family)
			}
		}
	}

	clk.Advance(defaultCacheTTL)
	_ = gatherFamilies(t, c)
	if got := strings.Count(buf.String(), "cardinality"); got != 1 {
		t.Fatalf("cardinality warning logged %d times, want once; log:\n%s", got, buf.String())
	}
}

type expectedMetric struct {
	name   string
	labels []string
}

// specHubMetrics mirrors the hub-side gauge rows of the metrics table in
// docs/spec.md section 10 that this collector owns. Agent-side counters and
// histograms are registered elsewhere; hubsync_clock_skew_seconds is an
// in-process GaugeVec registered by the hub server on /v1/hello.
var specHubMetrics = []expectedMetric{
	{name: "hubsync_outbox_rows", labels: []string{"channel"}},
	{name: "hubsync_outbox_partitions"},
	{name: "hubsync_default_partition_rows"},
	{name: "hubsync_peer_lag_seconds", labels: []string{"channel", "peer"}},
	{name: "hubsync_peer_backlog_rows", labels: []string{"channel", "peer"}},
	{name: "hubsync_peer_reported_lag_seconds", labels: []string{"channel", "peer"}},
	{name: "hubsync_peer_last_seen_timestamp", labels: []string{"peer"}},
	{name: "hubsync_commit_ticket_waiters"},
}

func TestMetrics_PeerReportedLagParsesTelemetry(t *testing.T) {
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	f := emptyFakeQuerier()
	f.setRows(sqlPeerReportedLag,
		[]any{"telemetry:store2", `{"at":"2026-12-16T10:00:00Z","lag":{"trading":{"pending_txns":4,"oldest_age_s":950},"stocktake":{"pending_txns":0,"oldest_age_s":0}}}`},
		[]any{"telemetry:bad", `{not json`},
		[]any{"telemetry:partial", `{"lag":{"trading":{"pending_txns":2}}}`},
		[]any{"telemetry:negative", `{"lag":{"trading":{"pending_txns":1,"oldest_age_s":-5}}}`},
		[]any{"other:store4", `{"lag":{"trading":{"oldest_age_s":99}}}`},
		[]any{"telemetry:", `{"lag":{"trading":{"oldest_age_s":77}}}`},
		[]any{"telemetry:store1", `{"lag":{"trading":{"oldest_age_s":12,"pending_txns":1}}}`},
	)
	log, _ := testLogger()
	c := NewHubCollector(f, clk, log)

	mfs := gatherFamilies(t, c)
	mf, ok := mfs["hubsync_peer_reported_lag_seconds"]
	if !ok {
		t.Fatal("hubsync_peer_reported_lag_seconds missing")
	}
	got := map[string]float64{}
	for _, m := range mf.GetMetric() {
		l := labelsOf(m)
		got[l["peer"]+"/"+l["channel"]] = m.GetGauge().GetValue()
	}
	want := map[string]float64{
		"store1/trading":   12,
		"store2/trading":   950,
		"store2/stocktake": 0,
	}
	if len(got) != len(want) {
		t.Fatalf("reported lag series = %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("reported lag %s = %v, want %v", k, got[k], v)
		}
	}
}

func TestMetrics_PeerReportedLagQueryFailureOmitsFamily(t *testing.T) {
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	f := emptyFakeQuerier()
	f.mu.Lock()
	f.queryFns[sqlPeerReportedLag] = func(context.Context, ...any) (pgx.Rows, error) {
		return nil, errors.New("db unavailable")
	}
	f.mu.Unlock()
	log, buf := testLogger()
	c := NewHubCollector(f, clk, log)

	mfs := gatherFamilies(t, c)
	if _, ok := mfs["hubsync_peer_reported_lag_seconds"]; ok {
		t.Fatal("failed family hubsync_peer_reported_lag_seconds was emitted")
	}
	if !strings.Contains(buf.String(), "hubsync_peer_reported_lag_seconds") {
		t.Fatalf("failure log does not name metric: %s", buf.String())
	}
}

func TestMetrics_NamesAndLabelsMatchSpec(t *testing.T) {
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	f := emptyFakeQuerier()
	f.setScalar(sqlOutboxRelTuples, int64(0))
	f.setRows(sqlOutboxRowsExact, []any{"trading", int64(3)})
	f.setScalar(sqlOutboxPartitions, int64(4))
	f.setScalar(sqlDefaultPartitionRows, int64(0))
	f.setRows(sqlPeerLag, []any{"store1", "trading", float64(12.5)})
	f.setRows(sqlPeerBacklog, []any{"store1", "trading", int64(3)})
	f.setRows(sqlPeerReportedLag, []any{
		"telemetry:store1",
		`{"lag":{"trading":{"pending_txns":1,"oldest_age_s":12}}}`,
	})
	f.setRows(sqlPeerLastSeen, []any{"store1", float64(1765879200)})
	f.setScalar(sqlCommitTicketWaiters, int64(2))
	log, _ := testLogger()
	c := NewHubCollector(f, clk, log)

	mfs := gatherFamilies(t, c)
	if len(mfs) != len(specHubMetrics) {
		names := make([]string, 0, len(mfs))
		for name := range mfs {
			names = append(names, name)
		}
		sort.Strings(names)
		t.Fatalf("families = %v, want %d golden families", names, len(specHubMetrics))
	}
	for _, want := range specHubMetrics {
		mf, ok := mfs[want.name]
		if !ok {
			t.Fatalf("metric family %s missing from gather", want.name)
		}
		if got := mf.GetType().String(); got != "GAUGE" {
			t.Errorf("%s type = %s, want GAUGE", want.name, got)
		}
		ms := mf.GetMetric()
		if len(ms) == 0 {
			t.Fatalf("%s has no samples", want.name)
		}
		var gotLabels []string
		for _, l := range ms[0].GetLabel() {
			gotLabels = append(gotLabels, l.GetName())
		}
		sort.Strings(gotLabels)
		wantLabels := append([]string(nil), want.labels...)
		sort.Strings(wantLabels)
		if strings.Join(gotLabels, ",") != strings.Join(wantLabels, ",") {
			t.Errorf("%s labels = %v, want %v", want.name, gotLabels, wantLabels)
		}
	}
}
