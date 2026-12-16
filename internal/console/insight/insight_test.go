package insight

import (
	"context"
	"io"
	"log/slog"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
)

type fakeFleet struct {
	mu     sync.Mutex
	snap   dto.FleetSnapshot
	rows   []dto.SpokeRow
	err    error
	calls  int
	onCall func(n int) (dto.FleetSnapshot, []dto.SpokeRow, error)
}

func (f *fakeFleet) Fleet(ctx context.Context) (dto.FleetSnapshot, []dto.SpokeRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.onCall != nil {
		return f.onCall(f.calls)
	}
	return f.snap, f.rows, f.err
}

func snapshotFrom(at time.Time, cfg int64, rows []dto.SpokeRow) dto.FleetSnapshot {
	s := dto.FleetSnapshot{At: at, ConfigVersion: cfg}
	for _, r := range rows {
		s.Spokes = append(s.Spokes, dto.SpokeSample{
			ID:                r.ID,
			Zone:              r.Zone,
			State:             r.State,
			LagSeconds:        r.LagSeconds,
			LagSendSeconds:    nil,
			LagReceiveSeconds: r.LagSeconds,
			WaitingToHub:      r.WaitingToHub,
			WaitingToSpoke:    r.WaitingToSpoke,
		})
	}
	return s
}

func discardLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestD027_Insight_OverviewWaitingToHubMixed(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: now}
	known := int64(10)
	rows := []dto.SpokeRow{
		{ID: "store1", State: dto.StateInSync, LagSeconds: 1, WaitingToHub: &known, WaitingToSpoke: 5},
		{ID: "store2", State: dto.StateInSync, LagSeconds: 1, WaitingToHub: nil, WaitingToSpoke: 20},
	}
	ins := New(Options{
		Fleet: &fakeFleet{snap: snapshotFrom(now, 1, rows), rows: rows},
		Clock: clk, Log: discardLog(), LagTarget: 30 * time.Second,
	})
	ov, err := ins.Overview(context.Background(), dto.Range1h)
	if err != nil {
		t.Fatalf("Overview: %v", err)
	}
	if ov.Tiles.ChangesWaiting != 35 {
		t.Errorf("ChangesWaiting = %d, want 5 + 10 + 20 = 35", ov.Tiles.ChangesWaiting)
	}
	if ov.Tiles.ShareToHub != nil {
		t.Errorf("ShareToHub = %v, want nil when a spoke lacks to-hub backlog", *ov.Tiles.ShareToHub)
	}

	zero := int64(0)
	rows2 := []dto.SpokeRow{
		{ID: "store1", State: dto.StateInSync, LagSeconds: 1, WaitingToHub: &known, WaitingToSpoke: 5},
		{ID: "store2", State: dto.StateInSync, LagSeconds: 1, WaitingToHub: &zero, WaitingToSpoke: 20},
	}
	ins2 := New(Options{
		Fleet: &fakeFleet{snap: snapshotFrom(now, 1, rows2), rows: rows2},
		Clock: clk, Log: discardLog(), LagTarget: 30 * time.Second,
	})
	ov2, err := ins2.Overview(context.Background(), dto.Range1h)
	if err != nil {
		t.Fatalf("Overview all known: %v", err)
	}
	if ov2.Tiles.ShareToHub == nil || math.Abs(*ov2.Tiles.ShareToHub-10.0/35.0) > 1e-9 {
		t.Errorf("ShareToHub = %v, want 10/35", ov2.Tiles.ShareToHub)
	}
}

func TestInsight_BannerSentences(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: now}

	mkRows := func() []dto.SpokeRow {
		rows := make([]dto.SpokeRow, 0, 500)
		for i := 0; i < 3; i++ {
			rows = append(rows, dto.SpokeRow{ID: "fail" + string(rune('a'+i)), State: dto.StateFailing, LagSeconds: 5})
		}
		rows = append(rows, dto.SpokeRow{ID: "blocked1", State: dto.StateBlocked, LagSeconds: 5})
		for i := 0; i < 2; i++ {
			rows = append(rows, dto.SpokeRow{ID: "schema" + string(rune('a'+i)), State: dto.StateSchemaBehind, LagSeconds: 1})
		}
		for i := 0; i < 17; i++ {
			rows = append(rows, dto.SpokeRow{ID: "behind" + string(rune('a'+i)), State: dto.StateBehind, LagSeconds: float64(60 + i)})
		}
		for i := 0; i < 477; i++ {
			rows = append(rows, dto.SpokeRow{ID: "sync" + string(rune('0'+i%10)), State: dto.StateInSync, LagSeconds: 1})
		}
		for i := range rows {
			zero := int64(0)
			rows[i].WaitingToHub = &zero
		}
		hubWaiting := int64(30)
		rows[0].WaitingToHub = &hubWaiting
		rows[0].WaitingToSpoke = 70
		return rows
	}
	rows := mkRows()
	rows[0].ID = "faila"
	rows[1].ID = "failb"
	rows[2].ID = "failc"
	rows[3].ID = "blocked1"
	rows[4].ID = "schemaa"
	rows[5].ID = "schemab"
	// Make IDs unique for the synthetic rows.
	for i := range rows {
		switch {
		case i < 6:
		default:
			rows[i].ID = rows[i].ID + "-" + string(rune('0'+i%10)) + string(rune('a'+i/10))
		}
	}
	fleet := &fakeFleet{snap: snapshotFrom(now, 1, rows), rows: rows}
	ins := New(Options{Fleet: fleet, Clock: clk, Log: discardLog(), LagTarget: 30 * time.Second})
	ov, err := ins.Overview(context.Background(), dto.Range1h)
	if err != nil {
		t.Fatalf("Overview: %v", err)
	}
	if ov.Banner.Level != "error" {
		t.Errorf("banner level = %q, want error", ov.Banner.Level)
	}
	wantTitle := "6 spokes need you: 4 can't apply changes, 2 are missing a schema migration."
	if ov.Banner.Title != wantTitle {
		t.Errorf("banner title = %q, want %q", ov.Banner.Title, wantTitle)
	}
	wantDetail := "17 are behind the 30s target; the other 477 are in sync."
	if ov.Banner.Detail != wantDetail {
		t.Errorf("banner detail = %q, want %q", ov.Banner.Detail, wantDetail)
	}
	if ov.Banner.Failing != 3 || ov.Banner.Behind != 17 || ov.Banner.Disconnected != 0 || ov.Banner.InSync != 477 {
		t.Errorf("banner counts = %+v", ov.Banner)
	}
	if ov.Tiles.Failing != 3 || ov.Tiles.Behind != 17 {
		t.Errorf("tiles counts = failing %d behind %d", ov.Tiles.Failing, ov.Tiles.Behind)
	}
	if ov.Tiles.LagTargetSeconds != 30 {
		t.Errorf("lag target = %v, want 30", ov.Tiles.LagTargetSeconds)
	}
	if ov.Tiles.ChangesWaiting != 100 {
		t.Errorf("changes waiting = %d, want 100", ov.Tiles.ChangesWaiting)
	}
	if ov.Tiles.ShareToHub == nil || math.Abs(*ov.Tiles.ShareToHub-0.3) > 1e-9 {
		t.Errorf("share to hub = %v, want 0.3", ov.Tiles.ShareToHub)
	}
	if len(ov.FurthestBehind) != 5 {
		t.Errorf("furthest behind len = %d, want 5", len(ov.FurthestBehind))
	}
	if !strings.HasPrefix(ov.Tiles.WorstBehindSpoke, "behind") {
		t.Errorf("worst behind spoke = %q", ov.Tiles.WorstBehindSpoke)
	}
	if ov.Tiles.WorstBehindSecond < 70 {
		t.Errorf("worst behind seconds = %v, want >= 70", ov.Tiles.WorstBehindSecond)
	}
	if len(ov.Topology) != 500 {
		t.Errorf("topology len = %d, want 500", len(ov.Topology))
	}
	if len(ov.TopologyCounts) != 5 {
		t.Errorf("topology counts len = %d, want 5", len(ov.TopologyCounts))
	}
	var topoTotal int
	for _, b := range ov.TopologyCounts {
		topoTotal += b.Count
	}
	if topoTotal != 500 {
		t.Errorf("topology counts total = %d, want 500", topoTotal)
	}
	if ov.Tiles.LagMedianSeconds == nil || ov.Tiles.LagP99Seconds == nil {
		t.Errorf("lag median/p99 should be measured from the fleet snapshot")
	}

	// All in sync.
	syncRows := []dto.SpokeRow{
		{ID: "store1", State: dto.StateInSync, LagSeconds: 2},
		{ID: "store2", State: dto.StateInSync, LagSeconds: 3},
	}
	ins2 := New(Options{
		Fleet: &fakeFleet{snap: snapshotFrom(now, 1, syncRows), rows: syncRows},
		Clock: clk, Log: discardLog(), LagTarget: 30 * time.Second,
	})
	ov2, err := ins2.Overview(context.Background(), dto.Range1h)
	if err != nil {
		t.Fatalf("Overview all sync: %v", err)
	}
	if ov2.Banner.Level != "ok" || ov2.Banner.Title != "No spokes need you" {
		t.Errorf("all-sync banner = level %q title %q", ov2.Banner.Level, ov2.Banner.Title)
	}
	if ov2.Banner.Detail != "0 are behind the 30s target; the other 2 are in sync." {
		t.Errorf("all-sync detail = %q", ov2.Banner.Detail)
	}

	// Behind only: warning, singular grammar.
	behindRows := []dto.SpokeRow{
		{ID: "store1", State: dto.StateBehind, LagSeconds: 100},
		{ID: "store2", State: dto.StateInSync, LagSeconds: 1},
	}
	ins3 := New(Options{
		Fleet: &fakeFleet{snap: snapshotFrom(now, 1, behindRows), rows: behindRows},
		Clock: clk, Log: discardLog(), LagTarget: 30 * time.Second,
	})
	ov3, err := ins3.Overview(context.Background(), dto.Range1h)
	if err != nil {
		t.Fatalf("Overview behind: %v", err)
	}
	if ov3.Banner.Level != "warn" || ov3.Banner.Title != "No spokes need you" {
		t.Errorf("behind banner = level %q title %q", ov3.Banner.Level, ov3.Banner.Title)
	}
	if ov3.Banner.Detail != "1 is behind the 30s target; the other 1 is in sync." {
		t.Errorf("behind detail = %q", ov3.Banner.Detail)
	}
}

func TestMemory_DownsampleRanges(t *testing.T) {
	base := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
	m := NewMemory()
	spoke := func(lag float64, state string) dto.FleetSnapshot {
		send := lag
		return dto.FleetSnapshot{
			At:            base, // replaced below
			ConfigVersion: 1,
			Spokes: []dto.SpokeSample{{
				ID:                "store1",
				State:             state,
				LagSeconds:        lag,
				LagSendSeconds:    &send,
				LagReceiveSeconds: 4,
			}},
		}
	}
	record := func(at time.Time, lag float64, state string) {
		s := spoke(lag, state)
		s.At = at
		m.Record(s)
	}
	record(base, 10, dto.StateFailing)
	record(base.Add(15*time.Second), 20, dto.StateInSync)
	record(base.Add(30*time.Second), 30, dto.StateBehind)
	record(base.Add(45*time.Second), 40, dto.StateInSync)
	for at := base.Add(60 * time.Second); !at.After(base.Add(6*time.Hour + 45*time.Second)); at = at.Add(15 * time.Second) {
		record(at, 100, dto.StateInSync)
	}

	if got := m.Since(); !got.Equal(base) {
		t.Errorf("Since = %v, want %v", got, base)
	}

	// 7d uses 1-minute buckets averaged over the four 15 s samples.
	median, p99 := m.Lag(dto.Range7d)
	if len(median) == 0 || len(p99) == 0 {
		t.Fatal("empty coarse lag series")
	}
	if median[0].T != base.Unix() {
		t.Errorf("first coarse sample T = %d, want %d", median[0].T, base.Unix())
	}
	if math.Abs(median[0].V-25) > 1e-9 {
		t.Errorf("first coarse median = %v, want 25", median[0].V)
	}
	if math.Abs(p99[0].V-25) > 1e-9 {
		t.Errorf("first coarse p99 = %v, want 25", p99[0].V)
	}

	failing, behind := m.Counts(dto.Range7d)
	if len(failing) == 0 || len(behind) == 0 {
		t.Fatal("empty coarse counts")
	}
	if failing[0].V != 1 || behind[0].V != 1 {
		t.Errorf("first coarse counts failing=%v behind=%v, want 1/1", failing[0].V, behind[0].V)
	}

	total, send, recv := m.SpokeLag("store1", dto.Range7d)
	if len(total) == 0 || len(send) == 0 || len(recv) == 0 {
		t.Fatal("empty coarse spoke lag")
	}
	if math.Abs(send[0].V-25) > 1e-4 || math.Abs(recv[0].V-4) > 1e-4 || math.Abs(total[0].V-25) > 1e-4 {
		t.Errorf("first coarse spoke lag total=%v send=%v recv=%v, want 25/25/4", total[0].V, send[0].V, recv[0].V)
	}

	// 6h uses 15 s buckets for the recent window; the first minute is older than 6h.
	fineMedian, _ := m.Lag(dto.Range6h)
	if len(fineMedian) == 0 {
		t.Fatal("empty fine lag series")
	}
	if fineMedian[0].T <= base.Unix() {
		t.Errorf("fine series starts at %d, want later than %d", fineMedian[0].T, base.Unix())
	}
	if got := fineMedian[len(fineMedian)-1].T; got != base.Add(6*time.Hour+45*time.Second).Unix() {
		t.Errorf("fine series ends at %d, want %d", got, base.Add(6*time.Hour+45*time.Second).Unix())
	}
	step := fineMedian[1].T - fineMedian[0].T
	if step != 15 {
		t.Errorf("fine step = %d s, want 15", step)
	}
	coarseStep := median[1].T - median[0].T
	if coarseStep != 60 {
		t.Errorf("coarse step = %d s, want 60", coarseStep)
	}
}

func TestMemory_NilSendSkipped(t *testing.T) {
	base := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
	m := NewMemory()
	send := 12.0
	m.Record(dto.FleetSnapshot{
		At:            base,
		ConfigVersion: 1,
		Spokes: []dto.SpokeSample{{
			ID:                "store1",
			State:             dto.StateInSync,
			LagSeconds:        5,
			LagSendSeconds:    nil,
			LagReceiveSeconds: 5,
		}},
	})
	m.Record(dto.FleetSnapshot{
		At:            base.Add(15 * time.Second),
		ConfigVersion: 1,
		Spokes: []dto.SpokeSample{{
			ID:                "store1",
			State:             dto.StateInSync,
			LagSeconds:        12,
			LagSendSeconds:    &send,
			LagReceiveSeconds: 4,
		}},
	})
	total, sendSeries, recvSeries := m.SpokeLag("store1", dto.Range1h)
	if len(recvSeries) != 2 || len(total) != 2 {
		t.Fatalf("recv=%d total=%d, want 2 each", len(recvSeries), len(total))
	}
	if len(sendSeries) != 1 || sendSeries[0].V != 12 || sendSeries[0].T != base.Add(15*time.Second).Unix() {
		t.Errorf("send series = %+v, want only the non-nil sample at %d", sendSeries, base.Add(15*time.Second).Unix())
	}
	if total[0].V != 5 {
		t.Errorf("first total = %v, want receive-only 5 (no zero-fill for nil send)", total[0].V)
	}
	if total[1].V != 12 {
		t.Errorf("second total = %v, want max(12,4)=12", total[1].V)
	}
}

func TestMemory_Annotations(t *testing.T) {
	base := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
	m := NewMemory()
	rec := func(at time.Time, cfg int64, state string) {
		m.Record(dto.FleetSnapshot{
			At:            at,
			ConfigVersion: cfg,
			Spokes:        []dto.SpokeSample{{ID: "store1", State: state}},
		})
	}
	rec(base, 1, dto.StateInSync)
	rec(base.Add(15*time.Second), 2, dto.StateFailing)
	rec(base.Add(30*time.Second), 2, dto.StateFailing)
	rec(base.Add(45*time.Second), 3, dto.StateInSync)
	rec(base.Add(60*time.Second), 3, dto.StateFailing)

	ann := m.Annotations(dto.Range7d)
	if len(ann) != 4 {
		t.Fatalf("annotations len = %d, want 4: %+v", len(ann), ann)
	}
	type key struct {
		t           int64
		label, kind string
	}
	got := map[key]bool{}
	for _, a := range ann {
		got[key{a.T, a.Label, a.Kind}] = true
	}
	want := []key{
		{base.Add(15 * time.Second).Unix(), "config v2", "config"},
		{base.Add(15 * time.Second).Unix(), "store1 failing", "failing"},
		{base.Add(45 * time.Second).Unix(), "config v3", "config"},
		{base.Add(60 * time.Second).Unix(), "store1 failing", "failing"},
	}
	for _, w := range want {
		if !got[w] {
			t.Errorf("missing annotation %+v, got %+v", w, ann)
		}
	}

	rec(base.Add(2*time.Hour), 4, dto.StateInSync)
	recent := m.Annotations(dto.Range1h)
	if len(recent) != 1 || recent[0].Label != "config v4" {
		t.Errorf("recent annotations = %+v, want only config v4", recent)
	}
}

func TestMemory_SizeBound500Spokes(t *testing.T) {
	base := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
	m := NewMemory()
	spokes := make([]dto.SpokeSample, 0, 500)
	for i := 0; i < 500; i++ {
		lag := float64(i)
		spokes = append(spokes, dto.SpokeSample{
			ID:                "store" + string(rune('0'+i%10)) + "-" + string(rune('a'+i/10%26)) + "-" + string(rune('a'+i/260)),
			Zone:              "west",
			State:             dto.StateInSync,
			LagSeconds:        lag,
			LagSendSeconds:    &lag,
			LagReceiveSeconds: lag,
		})
	}
	m.Record(dto.FleetSnapshot{At: base, ConfigVersion: 1, Spokes: spokes})
	if got := len(m.spokes); got != 500 {
		t.Fatalf("tracked spokes = %d, want 500", got)
	}
	bytes := m.EstimatedBytes()
	if bytes >= 60<<20 {
		t.Fatalf("estimated memory at 500 spokes = %d bytes (%.1f MiB), want < 60 MiB", bytes, float64(bytes)/(1<<20))
	}
	if bytes == 0 {
		t.Fatal("estimated memory = 0")
	}
	// A 501st spoke is not tracked, keeping the bound.
	spokes2 := append(spokes[:1:1], dto.SpokeSample{ID: "extra-spoke", State: dto.StateInSync})
	m.Record(dto.FleetSnapshot{At: base.Add(15 * time.Second), ConfigVersion: 1, Spokes: spokes2})
	if got := len(m.spokes); got != 500 {
		t.Fatalf("tracked spokes after extra = %d, want 500", got)
	}
}

func TestInsight_Performance_NilSources(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: now}
	rows := []dto.SpokeRow{{ID: "store1", State: dto.StateInSync, LagSeconds: 1}}
	fleet := &fakeFleet{snap: snapshotFrom(now, 1, rows), rows: rows}
	ins := New(Options{
		Fleet:     fleet,
		Clock:     clk,
		Log:       discardLog(),
		Config:    SettingsInput{ApplyWorkers: 16, MaxOutboxAge: 7 * 24 * time.Hour, OnRowError: "block"},
		LagTarget: 30 * time.Second,
	})
	perf, err := ins.Performance(context.Background(), dto.Range24h)
	if err != nil {
		t.Fatalf("Performance: %v", err)
	}
	if !perf.GeneratedAt.Equal(now) || perf.Range != dto.Range24h {
		t.Errorf("header = %v %q", perf.GeneratedAt, perf.Range)
	}
	if perf.Latency.Complete {
		t.Error("Latency.Complete = true without any measured stage")
	}
	if len(perf.Latency.P50) != 0 || len(perf.Latency.P99) != 0 {
		t.Errorf("latency stages = %+v, want none", perf.Latency)
	}
	if perf.Latency.Insight == "" {
		t.Error("Latency.Insight empty")
	}
	if perf.ApplyTimes.Batches != 0 || len(perf.ApplyTimes.Buckets) != 7 {
		t.Errorf("ApplyTimes = %+v", perf.ApplyTimes)
	}
	if perf.ApplyTimes.FastPathShare != nil {
		t.Errorf("FastPathShare = %v, want nil", *perf.ApplyTimes.FastPathShare)
	}
	if perf.ApplyTimes.FastPathNote == "" {
		t.Error("FastPathNote empty")
	}
	if perf.DB.Source != "database unavailable" {
		t.Errorf("DB source = %q", perf.DB.Source)
	}
	if perf.DB.CacheHit != nil || perf.DB.CommitQueueP99 != nil || perf.DB.LockWaitsPerMin != nil {
		t.Errorf("DB pressure should be null without a pool: %+v", perf.DB)
	}
	if len(perf.DB.Statements) != 0 {
		t.Errorf("Statements = %+v, want empty", perf.DB.Statements)
	}
	if perf.Capture.MeanMs != nil {
		t.Errorf("Capture should be null: %+v", perf.Capture)
	}
	if len(perf.Network) != 0 {
		t.Errorf("Network = %+v, want empty", perf.Network)
	}
	if len(perf.ChangesByHour.Columns) != 24 {
		t.Errorf("changes_by_hour columns = %d, want 24", len(perf.ChangesByHour.Columns))
	}
	if perf.ChangesByHour.Insight == "" || perf.Conflicts.Insight == "" {
		t.Error("heat insight sentences must be non-empty")
	}
	if perf.DB.Source == "" {
		t.Error("DB source empty")
	}
	foundRetention := false
	for _, c := range perf.Capacity {
		if c.Key == "disk" {
			t.Errorf("disk capacity item present without disk metrics: %+v", c)
		}
		if c.Key == "retention" {
			foundRetention = true
		}
	}
	if !foundRetention {
		t.Errorf("retention capacity item missing: %+v", perf.Capacity)
	}
}

func TestInsight_Performance_Metrics(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: now}
	reg := prometheus.NewRegistry()

	hist := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "hubsync_push_duration_seconds",
		Help:    "test",
		Buckets: prometheus.DefBuckets,
	}, []string{"channel"})
	if err := reg.Register(hist); err != nil {
		t.Fatal(err)
	}
	for _, v := range []float64{0.004, 0.02, 0.075, 0.2, 0.75, 2.0, 7.0} {
		hist.WithLabelValues("trading").Observe(v)
	}
	paths := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "hubsync_apply_path_total", Help: "test"}, []string{"path"})
	reg.MustRegister(paths)
	paths.WithLabelValues("fast").Add(3)
	paths.WithLabelValues("sequential").Add(1)
	paths.WithLabelValues("fallback").Add(1)

	pushBatches := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "hubsync_push_batches_total", Help: "test"}, []string{"channel", "result"})
	reg.MustRegister(pushBatches)
	pushBatches.WithLabelValues("trading", "duplicate").Add(4)

	conflicts := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "hubsync_conflicts_total", Help: "test"}, []string{"table", "decision"})
	reg.MustRegister(conflicts)
	conflicts.WithLabelValues("public.customer", "incoming_won").Add(5)

	workers := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "hubsync_apply_workers_in_use", Help: "test"}, []string{"channel"})
	reg.MustRegister(workers)
	workers.WithLabelValues("trading").Set(3)
	workers.WithLabelValues("catalog").Set(2)

	rows := []dto.SpokeRow{{ID: "store1", State: dto.StateInSync, LagSeconds: 1}}
	fleet := &fakeFleet{snap: snapshotFrom(now, 1, rows), rows: rows}
	ins := New(Options{
		Gatherer:  reg,
		Fleet:     fleet,
		Clock:     clk,
		Log:       discardLog(),
		Config:    SettingsInput{ApplyWorkers: 16, MaxOutboxAge: 7 * 24 * time.Hour},
		LagTarget: 30 * time.Second,
	})
	perf, err := ins.Performance(context.Background(), dto.Range24h)
	if err != nil {
		t.Fatalf("Performance: %v", err)
	}
	if perf.Latency.Complete {
		t.Error("Latency.Complete should stay false; only apply is measured")
	}
	if len(perf.Latency.P50) != 1 || perf.Latency.P50[0].Key != "apply" {
		t.Fatalf("latency p50 = %+v, want one apply stage", perf.Latency.P50)
	}
	if perf.Latency.P50[0].Seconds <= 0 || perf.Latency.P99[0].Seconds < perf.Latency.P50[0].Seconds {
		t.Errorf("latency p50=%v p99=%v", perf.Latency.P50[0].Seconds, perf.Latency.P99[0].Seconds)
	}
	if math.Abs(perf.Latency.P50Total-perf.Latency.P50[0].Seconds) > 1e-12 {
		t.Errorf("P50Total = %v, want %v", perf.Latency.P50Total, perf.Latency.P50[0].Seconds)
	}
	if perf.ApplyTimes.Batches != 7 {
		t.Errorf("ApplyTimes.Batches = %d, want 7", perf.ApplyTimes.Batches)
	}
	if len(perf.ApplyTimes.Buckets) != 7 {
		t.Fatalf("ApplyTimes buckets = %+v", perf.ApplyTimes.Buckets)
	}
	for _, b := range perf.ApplyTimes.Buckets {
		if b.Count != 1 {
			t.Errorf("bucket %s count = %d, want 1", b.Label, b.Count)
		}
	}
	if perf.ApplyTimes.FastPathShare == nil || math.Abs(*perf.ApplyTimes.FastPathShare-0.6) > 1e-9 {
		t.Errorf("fast path share = %v, want 0.6", perf.ApplyTimes.FastPathShare)
	}
	if !strings.Contains(perf.ApplyTimes.FastPathNote, "3 of 5") {
		t.Errorf("fast path note = %q", perf.ApplyTimes.FastPathNote)
	}

	ov, err := ins.Overview(context.Background(), dto.Range1h)
	if err != nil {
		t.Fatalf("Overview: %v", err)
	}
	if ov.Rates.DuplicateBatches != 4 {
		t.Errorf("DuplicateBatches = %d, want 4", ov.Rates.DuplicateBatches)
	}
	if ov.Rates.ConflictsResolved != 5 {
		t.Errorf("ConflictsResolved = %d, want 5", ov.Rates.ConflictsResolved)
	}
	if ov.Hub.ApplyWorkersBusy != 5 {
		t.Errorf("ApplyWorkersBusy = %d, want 5", ov.Hub.ApplyWorkersBusy)
	}
	if ov.Hub.ApplyWorkersTotal != 16 {
		t.Errorf("ApplyWorkersTotal = %d, want 16", ov.Hub.ApplyWorkersTotal)
	}
}

func TestInsight_SettingsBuildHealth(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	build := dto.Build{Version: "1.2.3", Commit: "abc", ConfigVersion: 9, SchemaVersion: 3, Environment: "prod"}
	ins := New(Options{
		Clock: &clock.Fake{T: now},
		Log:   discardLog(),
		Build: build,
		Config: SettingsInput{
			Listen:        ":8443",
			ConsoleListen: "127.0.0.1:9090",
			TLS:           true,
			ApplyWorkers:  8,
			OnRowError:    "dead_letter",
			MaxOutboxAge:  168 * time.Hour,
			TokenGrace:    24 * time.Hour,
			SecurityIssues: func(ctx context.Context) []dto.SecurityIssue {
				return []dto.SecurityIssue{{Severity: "warning", Code: "c", Text: "t"}}
			},
		},
		LagTarget: 45 * time.Second,
	})
	gotBuild, err := ins.Build(context.Background())
	if err != nil || gotBuild != build {
		t.Fatalf("Build = %+v, %v; want %+v", gotBuild, err, build)
	}
	sv, err := ins.Settings(context.Background())
	if err != nil {
		t.Fatalf("Settings: %v", err)
	}
	if sv.Build != build || sv.Listen != ":8443" || sv.ConsoleListen != "127.0.0.1:9090" || !sv.TLS ||
		sv.ApplyWorkers != 8 || sv.OnRowError != "dead_letter" ||
		sv.MaxOutboxAgeSeconds != 168*3600 || sv.TokenGraceSeconds != 24*3600 || sv.LagTargetSeconds != 45 {
		t.Errorf("Settings = %+v", sv)
	}
	if len(sv.Security) != 1 || sv.Security[0].Code != "c" {
		t.Errorf("Settings.Security = %+v", sv.Security)
	}
	h := ins.Health(context.Background())
	if h.Hub != "degraded" || h.Database != "down" {
		t.Errorf("Health(nil pool) = %+v, want degraded/down", h)
	}
}

func TestInsight_SamplerRecordsAndAnnotates(t *testing.T) {
	base := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: base}
	ff := &fakeFleet{}
	ff.onCall = func(n int) (dto.FleetSnapshot, []dto.SpokeRow, error) {
		at := base.Add(time.Duration(n-1) * 15 * time.Second)
		state := dto.StateInSync
		if n >= 2 {
			state = dto.StateFailing
		}
		rows := []dto.SpokeRow{{ID: "store1", State: state, LagSeconds: float64(n)}}
		return snapshotFrom(at, int64(n), rows), rows, nil
	}
	hist := NewMemory()
	ins := New(Options{Fleet: ff, History: hist, Clock: clk, Log: discardLog()})
	ins.sampleInterval = time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		ins.Run(ctx)
		close(done)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		ann := hist.Annotations(dto.Range1h)
		hasConfig := false
		hasFailing := false
		for _, a := range ann {
			if a.Kind == "config" && a.Label == "config v2" {
				hasConfig = true
			}
			if a.Kind == "failing" && a.Label == "store1 failing" {
				hasFailing = true
			}
		}
		if hasConfig && hasFailing {
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not stop after cancel")
	}
	if got := hist.Since(); !got.Equal(base) {
		t.Errorf("Since = %v, want %v", got, base)
	}
	ann := hist.Annotations(dto.Range1h)
	hasConfig, hasFailing := false, false
	for _, a := range ann {
		if a.Kind == "config" && a.Label == "config v2" {
			hasConfig = true
		}
		if a.Kind == "failing" && a.Label == "store1 failing" {
			hasFailing = true
		}
	}
	if !hasConfig || !hasFailing {
		t.Errorf("annotations = %+v, want config v2 and store1 failing", ann)
	}
}
