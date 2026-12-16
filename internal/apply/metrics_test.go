package apply

import (
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"hubsync/internal/wire"
)

func specCounter(t *testing.T, reg *prometheus.Registry, name string, want map[string]string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if labelsMatch(m, want) {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func labelsMatch(m *dto.Metric, want map[string]string) bool {
	got := map[string]string{}
	for _, l := range m.GetLabel() {
		got[l.GetName()] = l.GetValue()
	}
	if len(got) != len(want) {
		return false
	}
	for k, v := range want {
		if got[k] != v {
			return false
		}
	}
	return true
}

func histogramCount(t *testing.T, reg *prometheus.Registry, name, channel string) uint64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if labelsMatch(m, map[string]string{"channel": channel}) {
				return m.GetHistogram().GetSampleCount()
			}
		}
	}
	return 0
}

// TestObsSpecMetrics_BatchOutcomes: hubsync_batches_total{direction="applied"}
// increments once per final outcome (applied, duplicate, failed) and not for
// retried or held errors; the duration histogram observes every call.
func TestObsSpecMetrics_BatchOutcomes(t *testing.T) {
	cases := []struct {
		name       string
		res        Result
		err        error
		wantResult string // "" = no batches_total increment
	}{
		{name: "applied", res: Applied, wantResult: "applied"},
		{name: "duplicate", res: Duplicate, wantResult: "duplicate"},
		{name: "apply_failed", err: fmt.Errorf("apply: %w", wire.ErrApplyFailed), wantResult: "failed"},
		{name: "bad_batch", err: fmt.Errorf("apply: %w", wire.ErrBadBatch), wantResult: "failed"},
		{name: "unavailable is retried, not failed", err: fmt.Errorf("apply: %w", wire.ErrUnavailable)},
		{name: "schema_mismatch is held, not failed", err: fmt.Errorf("apply: %w", wire.ErrSchemaMismatch)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			m, err := newSpecMetrics(reg)
			if err != nil {
				t.Fatalf("newSpecMetrics: %v", err)
			}
			m.finish("trading", tc.res, tc.err, 5*time.Millisecond)
			for _, result := range []string{"applied", "duplicate", "failed"} {
				want := 0.0
				if result == tc.wantResult {
					want = 1
				}
				got := specCounter(t, reg, "hubsync_batches_total",
					map[string]string{"channel": "trading", "direction": "applied", "result": result})
				if got != want {
					t.Errorf("result=%s = %v, want %v", result, got, want)
				}
			}
			if n := histogramCount(t, reg, "hubsync_apply_duration_seconds", "trading"); n != 1 {
				t.Errorf("duration observations = %d, want 1", n)
			}
		})
	}
}

func TestObsSpecMetrics_NilIsNoop(t *testing.T) {
	var m *specMetrics
	m.finish("trading", Applied, nil, time.Second)
	a := &Applier{}
	a.recordRows("trading", map[string]int64{"app.t": 1}, nil)
}

func TestObsSpecMetrics_RowsByPathAndChannel(t *testing.T) {
	reg := prometheus.NewRegistry()
	a, err := New(Options{Pool: &pgxpool.Pool{}, Registry: reg})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	a.tables["app.fast"] = &tableMeta{channel: "catalog"}
	tally := newConflictTally()
	tally.markSequential("app.seq")
	a.recordRows("trading", map[string]int64{"app.fast": 3, "app.seq": 2, "app.unknown": 1}, tally)

	for _, c := range []struct {
		labels map[string]string
		want   float64
	}{
		{map[string]string{"channel": "catalog", "table": "app.fast", "path": "fast"}, 3},
		{map[string]string{"channel": "trading", "table": "app.seq", "path": "sequential"}, 2},
		{map[string]string{"channel": "trading", "table": "app.unknown", "path": "fast"}, 1},
	} {
		if got := specCounter(t, reg, "hubsync_rows_applied_total", c.labels); got != c.want {
			t.Errorf("%v = %v, want %v", c.labels, got, c.want)
		}
	}
}

func TestObsSpecMetrics_ChannelLabelBounded(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := newSpecMetrics(reg)
	if err != nil {
		t.Fatalf("newSpecMetrics: %v", err)
	}
	for i := 0; i < maxChannelLabels+50; i++ {
		m.finish(fmt.Sprintf("ch%d", i), Applied, nil, time.Millisecond)
	}
	mfs, _ := reg.Gather()
	series := 0
	for _, mf := range mfs {
		if mf.GetName() == "hubsync_apply_duration_seconds" {
			series = len(mf.GetMetric())
		}
	}
	if series != maxChannelLabels+1 { // the cap plus "other"
		t.Fatalf("duration series = %d, want %d", series, maxChannelLabels+1)
	}
}

func TestObsSpecMetrics_DecoderCopySourceCounts(t *testing.T) {
	s := &decoderCopySource{}
	for _, tbl := range []string{"a", "a", "b", "a", "b", "b", "b"} {
		s.countRow(tbl)
	}
	got := s.counts()
	if got["a"] != 3 || got["b"] != 4 || len(got) != 2 {
		t.Fatalf("counts = %v, want a=3 b=4", got)
	}
}

func TestObsSpecMetrics_RegistryConflict(t *testing.T) {
	reg := prometheus.NewRegistry()
	if err := reg.Register(prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hubsync_batches_total", Help: "conflicting",
	}, []string{"channel", "direction", "result"})); err != nil {
		t.Fatal(err)
	}
	if _, err := New(Options{Pool: &pgxpool.Pool{}, Registry: reg}); err == nil {
		t.Fatal("New with conflicting hubsync_batches_total type succeeded, want error")
	}
}

// BenchmarkObsSpecMetrics_PerRow is the added cost per staged row (one table
// compare plus an increment) and BenchmarkObsSpecMetrics_PerBatch the added
// cost per Apply call with 3 tables. Compare with BenchmarkApply_100kRows.
func BenchmarkObsSpecMetrics_PerRow(b *testing.B) {
	s := &decoderCopySource{}
	for i := 0; i < b.N; i++ {
		s.countRow("app.perf")
	}
}

func BenchmarkObsSpecMetrics_PerBatch(b *testing.B) {
	reg := prometheus.NewRegistry()
	a, err := New(Options{Pool: &pgxpool.Pool{}, Registry: reg})
	if err != nil {
		b.Fatal(err)
	}
	counts := map[string]int64{"app.a": 100000, "app.b": 10, "app.c": 1}
	tally := newConflictTally()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		a.recordRows("trading", counts, tally)
		a.spec.finish("trading", Applied, nil, time.Millisecond)
	}
}
