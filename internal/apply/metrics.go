package apply

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/wire"
)

// maxChannelLabels caps the distinct header-supplied channel names that can
// become a label value. Configured channels are few; anything beyond the cap
// is folded into "other" so a misbehaving peer cannot grow the series set.
const maxChannelLabels = 64

// applyDurationBuckets cover 1 ms to 60 s (spec section 10 histogram).
var applyDurationBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}

// Directions of hubsync_batches_total (spec section 10 names the label but not
// its values; see docs/runbooks/alerts.md for the definitions). Never sum the
// counter across directions: one batch is counted once per direction.
const (
	// DirectionSent counts batches this node transmitted and the peer
	// answered finally (agent push; hub pull served and acked by the agent).
	DirectionSent = "sent"
	// DirectionReceived counts batches this node received over the wire
	// (hub push handler, agent pull loop) by their final outcome.
	DirectionReceived = "received"
	// DirectionApplied counts Applier.Apply calls by their database outcome.
	DirectionApplied = "applied"
)

// Results of hubsync_batches_total.
const (
	ResultApplied   = "applied"
	ResultDuplicate = "duplicate"
	ResultFailed    = "failed"
)

// RegisterBatchesTotal registers (or returns the already registered)
// hubsync_batches_total{channel,direction,result}. The hub, the agent and the
// Applier share one definition so their registrations are identical.
func RegisterBatchesTotal(reg *prometheus.Registry) (*prometheus.CounterVec, error) {
	return registerOrExisting(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hubsync_batches_total",
		Help: "Batches by channel, direction (sent, received, applied) and final result (applied, duplicate, failed). Retried, held or empty batches are not counted. Do not sum across direction.",
	}, []string{"channel", "direction", "result"}), "batches")
}

// specMetrics holds the spec section 10 apply metrics:
// hubsync_rows_applied_total{channel,table,path} and
// hubsync_apply_duration_seconds{channel}. All methods are additive
// bookkeeping: they never return errors and never touch the database.
type specMetrics struct {
	batches  *prometheus.CounterVec
	rows     *prometheus.CounterVec
	skipped  *prometheus.CounterVec
	rejected *prometheus.CounterVec
	duration *prometheus.HistogramVec

	mu       sync.Mutex
	channels map[string]struct{}
}

func registerOrExisting[T prometheus.Collector](reg *prometheus.Registry, c T, what string) (T, error) {
	if err := reg.Register(c); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			if existing, ok := are.ExistingCollector.(T); ok {
				return existing, nil
			}
		}
		var zero T
		return zero, fmt.Errorf("apply: register %s metric: %w", what, err)
	}
	return c, nil
}

func newSpecMetrics(reg *prometheus.Registry) (*specMetrics, error) {
	if reg == nil {
		return nil, nil
	}
	batches, err := RegisterBatchesTotal(reg)
	if err != nil {
		return nil, err
	}
	rows, err := registerOrExisting(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hubsync_rows_applied_total",
		Help: "Rows applied by channel, table and apply path (fast or sequential; the fallback path counts as sequential). Rows of dead-lettered batches are not counted.",
	}, []string{"channel", "table", "path"}), "rows applied")
	if err != nil {
		return nil, err
	}
	skipped, err := registerOrExisting(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hubsync_rows_skipped_total",
		Help: "Rows of a pushed batch the hub skipped, by channel, table and reason. no_route: the table has no enabled route from the pushing node's group to hub. Skipped rows are neither applied nor relayed, and the batch is still acknowledged.",
	}, []string{"channel", "table", "reason"}), "rows skipped")
	if err != nil {
		return nil, err
	}
	rejected, err := registerOrExisting(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hubsync_rows_rejected_total",
		Help: "Rows of a pushed batch rejected by hub-side validation, by channel and reason. origin_mismatch: row origin is not the authenticated node; owner_violation: owner_key value is not the pushing node's owner_id. The whole batch is rejected.",
	}, []string{"channel", "reason"}), "rows rejected")
	if err != nil {
		return nil, err
	}
	dur, err := registerOrExisting(reg, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "hubsync_apply_duration_seconds",
		Help:    "Time to apply one batch, by channel.",
		Buckets: applyDurationBuckets,
	}, []string{"channel"}), "apply duration")
	if err != nil {
		return nil, err
	}
	return &specMetrics{batches: batches, rows: rows, skipped: skipped, rejected: rejected, duration: dur, channels: make(map[string]struct{})}, nil
}

// channel bounds a header-supplied channel name for use as a label value.
func (m *specMetrics) channel(ch string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.channels[ch]; ok {
		return ch
	}
	if len(m.channels) >= maxChannelLabels {
		return "other"
	}
	m.channels[ch] = struct{}{}
	return ch
}

// recordRows adds the per-table row counts of one committed batch. Tables
// applied by the sequential path (forced, per-table, or whole-batch fallback)
// are labelled sequential, everything else fast.
func (a *Applier) recordRows(headerChannel string, counts map[string]int64, tally *conflictTally) {
	m := a.spec
	if m == nil || len(counts) == 0 {
		return
	}
	for table, n := range counts {
		ch := ""
		a.mu.RLock()
		if meta := a.tables[table]; meta != nil {
			ch = meta.channel
		}
		a.mu.RUnlock()
		if ch == "" {
			ch = headerChannel
		}
		path := "fast"
		if tally.isSequential(table) {
			path = "sequential"
		}
		m.rows.WithLabelValues(m.channel(ch), table, path).Add(float64(n))
	}
}

// finish records the outcome of one Apply call: the applied-direction batch
// counter and the duration histogram. res is "" for an error return; err is
// the classified error. Non-final failures (unavailable, schema_mismatch) are
// not counted as failed because the batch is retried or held.
func (m *specMetrics) finish(channel string, res Result, err error, d time.Duration) {
	if m == nil {
		return
	}
	ch := m.channel(channel)
	result := ""
	switch {
	case err == nil && res == Duplicate:
		result = ResultDuplicate
	case err == nil:
		result = ResultApplied
	case IsFinalFailure(err):
		result = ResultFailed
	}
	if result != "" {
		m.batches.WithLabelValues(ch, DirectionApplied, result).Inc()
	}
	if d < 0 {
		d = 0
	}
	m.duration.WithLabelValues(ch).Observe(d.Seconds())
}

// IsFinalFailure reports whether err is a permanent batch failure
// (apply_failed or bad_batch) as opposed to a retried or held condition.
func IsFinalFailure(err error) bool {
	return errors.Is(err, wire.ErrApplyFailed) || errors.Is(err, wire.ErrBadBatch)
}
