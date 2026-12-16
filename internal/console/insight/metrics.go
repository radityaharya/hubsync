package insight

import (
	"fmt"
	"math"
	"sort"

	clientmodel "github.com/prometheus/client_model/go"

	"hubsync/internal/console/dto"
)

func (i *Insight) gather() map[string]*clientmodel.MetricFamily {
	out := map[string]*clientmodel.MetricFamily{}
	if i.gatherer == nil {
		return out
	}
	families, err := i.gatherer.Gather()
	if err != nil {
		i.log.Warn("console: insight gather metrics failed", "error", err)
	}
	for _, mf := range families {
		if mf == nil || mf.GetName() == "" {
			continue
		}
		out[mf.GetName()] = mf
	}
	return out
}

func metricHasLabels(m *clientmodel.Metric, want map[string]string) bool {
	if len(want) == 0 {
		return true
	}
	have := make(map[string]string, len(m.GetLabel()))
	for _, lp := range m.GetLabel() {
		have[lp.GetName()] = lp.GetValue()
	}
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}

func sumCounter(fams map[string]*clientmodel.MetricFamily, name string, labels map[string]string) float64 {
	mf := fams[name]
	if mf == nil {
		return 0
	}
	var total float64
	for _, m := range mf.GetMetric() {
		if !metricHasLabels(m, labels) {
			continue
		}
		total += m.GetCounter().GetValue()
	}
	return total
}

func sumGauge(fams map[string]*clientmodel.MetricFamily, name string, labels map[string]string) float64 {
	mf := fams[name]
	if mf == nil {
		return 0
	}
	var total float64
	for _, m := range mf.GetMetric() {
		if !metricHasLabels(m, labels) {
			continue
		}
		total += m.GetGauge().GetValue()
	}
	return total
}

type histData struct {
	count  uint64
	sum    float64
	bounds []float64 // sorted finite upper bounds
	counts []uint64  // cumulative count at bounds
}

func (h histData) cumulativeAt(bound float64) uint64 {
	var out uint64
	for i, b := range h.bounds {
		if b <= bound {
			out = h.counts[i]
		} else {
			break
		}
	}
	return out
}

func (h histData) quantile(q float64) float64 {
	if h.count == 0 || q <= 0 {
		return 0
	}
	if q > 1 {
		q = 1
	}
	rank := q * float64(h.count)
	prevBound := 0.0
	var prevCount uint64
	for i, ub := range h.bounds {
		c := h.counts[i]
		if float64(c) >= rank {
			lower := 0.0
			if i > 0 {
				lower = prevBound
			}
			bucketCount := c - prevCount
			if bucketCount == 0 {
				return ub
			}
			frac := (rank - float64(prevCount)) / float64(bucketCount)
			if frac < 0 {
				frac = 0
			}
			if frac > 1 {
				frac = 1
			}
			return lower + (ub-lower)*frac
		}
		prevBound = ub
		prevCount = c
	}
	if len(h.bounds) > 0 {
		return h.bounds[len(h.bounds)-1]
	}
	return 0
}

// histogram aggregates every label set of a histogram family into one
// distribution (for example push duration across all channels).
func histogram(fams map[string]*clientmodel.MetricFamily, name string) histData {
	mf := fams[name]
	if mf == nil {
		return histData{}
	}
	var h histData
	byBound := map[float64]uint64{}
	for _, m := range mf.GetMetric() {
		hm := m.GetHistogram()
		if hm == nil {
			continue
		}
		h.count += hm.GetSampleCount()
		h.sum += hm.GetSampleSum()
		for _, b := range hm.GetBucket() {
			ub := b.GetUpperBound()
			if math.IsInf(ub, 1) || math.IsNaN(ub) {
				continue
			}
			byBound[ub] += b.GetCumulativeCount()
		}
	}
	if len(byBound) == 0 {
		return h
	}
	h.bounds = make([]float64, 0, len(byBound))
	for ub := range byBound {
		h.bounds = append(h.bounds, ub)
	}
	sort.Float64s(h.bounds)
	h.counts = make([]uint64, len(h.bounds))
	for i, ub := range h.bounds {
		h.counts[i] = byBound[ub]
	}
	return h
}

func safeInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v) //nolint:gosec // clamped to MaxInt64 above
}

func safeInt(v uint64) int {
	if v > uint64(math.MaxInt) {
		return math.MaxInt
	}
	return int(v) //nolint:gosec // clamped to MaxInt above
}

func formatMillis(seconds float64) string {
	ms := seconds * 1000
	if ms >= 100 {
		return fmt.Sprintf("%.0f ms", ms)
	}
	return fmt.Sprintf("%.1f ms", ms)
}

func buildLatency(fams map[string]*clientmodel.MetricFamily) dto.Latency {
	h := histogram(fams, "hubsync_push_duration_seconds")
	l := dto.Latency{
		P50:      []dto.Stage{},
		P99:      []dto.Stage{},
		Complete: false,
	}
	if h.count == 0 {
		l.Insight = "The hub has no apply duration histogram yet; no latency stage is measured."
		return l
	}
	p50 := h.quantile(0.50)
	p99 := h.quantile(0.99)
	l.P50 = append(l.P50, dto.Stage{Key: "apply", Label: "Hub apply", Seconds: p50})
	l.P99 = append(l.P99, dto.Stage{Key: "apply", Label: "Hub apply", Seconds: p99})
	l.P50Total = p50
	l.P99Total = p99
	l.Insight = "Only hub apply is measured (p50 " + formatMillis(p50) + ", p99 " + formatMillis(p99) +
		"); capture, batching, network, hub queue and delivery are not timed by the hub."
	return l
}

func buildApplyTimes(fams map[string]*clientmodel.MetricFamily) dto.ApplyTimes {
	h := histogram(fams, "hubsync_push_duration_seconds")
	out := dto.ApplyTimes{
		Batches: safeInt64(h.count),
		Buckets: []dto.Bucket{
			{Label: "<10ms", Count: safeInt(h.cumulativeAt(0.01))},
			{Label: "10-50ms", Count: safeInt(h.cumulativeAt(0.05) - h.cumulativeAt(0.01))},
			{Label: "50-100ms", Count: safeInt(h.cumulativeAt(0.1) - h.cumulativeAt(0.05))},
			{Label: "0.1-0.5s", Count: safeInt(h.cumulativeAt(0.5) - h.cumulativeAt(0.1))},
			{Label: "0.5-1s", Count: safeInt(h.cumulativeAt(1) - h.cumulativeAt(0.5))},
			{Label: "1-5s", Count: safeInt(h.cumulativeAt(5) - h.cumulativeAt(1))},
			{Label: ">5s", Count: safeInt(h.count - h.cumulativeAt(5))},
		},
	}
	fast := uint64(math.Round(sumCounter(fams, "hubsync_apply_path_total", map[string]string{"path": "fast"})))
	seq := uint64(math.Round(sumCounter(fams, "hubsync_apply_path_total", map[string]string{"path": "sequential"})))
	fallback := uint64(math.Round(sumCounter(fams, "hubsync_apply_path_total", map[string]string{"path": "fallback"})))
	totalPath := fast + seq + fallback
	if totalPath > 0 {
		share := float64(fast) / float64(totalPath)
		out.FastPathShare = &share
		out.FastPathNote = fmt.Sprintf("%d of %d applied batches used the fast path (%.0f%%).",
			fast, totalPath, share*100)
	} else {
		out.FastPathNote = "The hub has no apply path counters yet."
	}
	return out
}
