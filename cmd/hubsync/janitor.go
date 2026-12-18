package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
	"hubsync/internal/janitor"
)

// janitorInterval is the spec section 10 janitor period ("Every 5 minutes on
// every node"). It is not configurable in the spec's config section.
const janitorInterval = 5 * time.Minute

const reasonTooRecent = "too_recent"

// janitorRunner is the subset of *janitor.Janitor the process loop uses.
type janitorRunner interface {
	RunOnce(ctx context.Context) (janitor.Result, error)
	PartitionCount(ctx context.Context) (int, error)
	DefaultPartitionRows(ctx context.Context) (int64, error)
}

type janitorMetrics struct {
	partitions    prometheus.Gauge
	defaultRows   prometheus.Gauge
	blockedReason *prometheus.GaugeVec
}

type janitorLoop struct {
	runner   janitorRunner
	interval time.Duration
	sleeper  clock.Sleeper
	logger   *slog.Logger
	metrics  *janitorMetrics
}

// Run calls RunOnce, logs its result, refreshes the janitor gauges and sleeps
// interval until ctx is cancelled. RunOnce and metric refresh errors are
// logged and never stop the loop; the loop returns nil on context cancel.
func (l *janitorLoop) Run(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		res, err := l.runner.RunOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			l.logger.Error("janitor: pass failed", "error", err)
		} else {
			logJanitorResult(l.logger, res)
			l.setPurgeBlockedReasons(res.Retained)
		}
		l.refreshMetrics(ctx)
		if err := l.sleeper.Sleep(ctx, l.interval); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("janitor: sleep: %w", err)
		}
	}
}

func (l *janitorLoop) refreshMetrics(ctx context.Context) {
	if l.metrics == nil {
		return
	}
	if n, err := l.runner.PartitionCount(ctx); err != nil {
		if ctx.Err() == nil {
			l.logger.Warn("janitor: refresh outbox partition count failed", "error", err)
		}
	} else if l.metrics.partitions != nil {
		l.metrics.partitions.Set(float64(n))
	}
	if n, err := l.runner.DefaultPartitionRows(ctx); err != nil {
		if ctx.Err() == nil {
			l.logger.Warn("janitor: refresh default partition rows failed", "error", err)
		}
	} else if l.metrics.defaultRows != nil {
		l.metrics.defaultRows.Set(float64(n))
	}
}

// setPurgeBlockedReasons publishes the current retained-day blockers as
// hubsync_purge_blocked_reason{reason}=1, normalized to the base reason so
// unacked:<channel>:<peer> becomes reason="unacked". too_recent is normal
// partition retention, not a blocked drop.
func (l *janitorLoop) setPurgeBlockedReasons(retained map[string]string) {
	if l.metrics == nil || l.metrics.blockedReason == nil {
		return
	}
	l.metrics.blockedReason.Reset()
	seen := make(map[string]bool)
	for _, reason := range retained {
		if reason == reasonTooRecent {
			continue
		}
		base := reason
		if i := strings.IndexByte(base, ':'); i >= 0 {
			base = base[:i]
		}
		if base == "" || seen[base] {
			continue
		}
		seen[base] = true
		l.metrics.blockedReason.WithLabelValues(base).Set(1)
	}
}

func logJanitorResult(logger *slog.Logger, res janitor.Result) {
	var cleaned int64
	for _, n := range res.Cleaned {
		cleaned += n
	}
	logger.Info("janitor: pass complete",
		"created_days", len(res.Created),
		"repaired_days", len(res.Repaired),
		"dropped_days", len(res.Dropped),
		"retained_days", len(res.Retained),
		"cleaned_rows", cleaned,
		"offline_nodes", len(res.OfflineNodes),
		"failed_steps", len(res.Failed),
	)
	days := make([]string, 0, len(res.Retained))
	for day := range res.Retained {
		days = append(days, day)
	}
	sort.Strings(days)
	for _, day := range days {
		reason := res.Retained[day]
		if reason == reasonTooRecent {
			continue
		}
		logger.Warn("janitor: partition retained", "day", day, "reason", reason)
	}
}

func registerGauge(reg prometheus.Registerer, g prometheus.Gauge) (prometheus.Gauge, error) {
	if err := reg.Register(g); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			if existing, ok := are.ExistingCollector.(prometheus.Gauge); ok {
				return existing, nil
			}
			// A custom collector (hub metrics.HubCollector) already exports this
			// metric; skip our duplicate gauge and keep collecting the rest.
			return nil, nil
		}
		if strings.Contains(err.Error(), "already exists with the same fully-qualified name") {
			// Custom collectors advertise descriptors without the same collector
			// ID check, so registry.Register reports this duplicate descriptor as
			// a plain error. The existing collector already exports the metric.
			return nil, nil
		}
		return nil, fmt.Errorf("janitor: register metric: %w", err)
	}
	return g, nil
}

func registerJanitorMetrics(reg prometheus.Registerer) (*janitorMetrics, error) {
	if reg == nil {
		return nil, errors.New("janitor: registry required")
	}
	partitions, err := registerGauge(reg, prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "hubsync_outbox_partitions",
		Help: "Number of attached daily outbox partitions.",
	}))
	if err != nil {
		return nil, fmt.Errorf("janitor: register hubsync_outbox_partitions: %w", err)
	}
	defaultRows, err := registerGauge(reg, prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "hubsync_default_partition_rows",
		Help: "Rows in the DEFAULT partitions of hs_txn and hs_outbox; must be 0.",
	}))
	if err != nil {
		return nil, fmt.Errorf("janitor: register hubsync_default_partition_rows: %w", err)
	}
	blockedReason := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hubsync_purge_blocked_reason",
		Help: "Purge-blocked reason currently retaining partitions; 1 while blocked.",
	}, []string{"reason"})
	if err := reg.Register(blockedReason); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			existing, ok := are.ExistingCollector.(*prometheus.GaugeVec)
			if !ok {
				return nil, fmt.Errorf("janitor: register hubsync_purge_blocked_reason: %w", err)
			}
			blockedReason = existing
		} else {
			return nil, fmt.Errorf("janitor: register hubsync_purge_blocked_reason: %w", err)
		}
	}
	return &janitorMetrics{partitions: partitions, defaultRows: defaultRows, blockedReason: blockedReason}, nil
}

// startJanitorLoop registers the janitor gauges on reg (tolerating an
// existing collector of the same name) and starts the loop tied to parent.
// The returned stop function cancels the loop and blocks until its goroutine
// has returned.
func startJanitorLoop(parent context.Context, newRunner func() (janitorRunner, error), interval time.Duration, sleeper clock.Sleeper, logger *slog.Logger, reg prometheus.Registerer) (func(), error) {
	if logger == nil {
		logger = slog.Default()
	}
	runner, err := newRunner()
	if err != nil {
		return nil, err
	}
	// A nil registry means the process already exports these gauges through
	// another collector (the hub's metrics.HubCollector), so the janitor must
	// not register its own: the same fully-qualified names with a different
	// help string make registration fail and the process refuse to start.
	var metrics *janitorMetrics
	if reg != nil {
		var err error
		metrics, err = registerJanitorMetrics(reg)
		if err != nil {
			return nil, err
		}
	}
	if interval <= 0 {
		interval = janitorInterval
	}
	if sleeper == nil {
		sleeper = clock.RealSleeper{}
	}
	loop := &janitorLoop{
		runner:   runner,
		interval: interval,
		sleeper:  sleeper,
		logger:   logger,
		metrics:  metrics,
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := loop.Run(ctx); err != nil {
			logger.Error("janitor: loop stopped", "error", err)
		}
	}()
	return func() {
		cancel()
		<-done
	}, nil
}

// processJanitorOptions builds the janitor options for a process. localGroup
// is passed explicitly by the hub ("hub") and agent ("store") callers so purge
// semantics never depend on the hs_node lookup in production.
func processJanitorOptions(pool *pgxpool.Pool, localGroup string, maxOutboxAge time.Duration, logger *slog.Logger) janitor.Options {
	return janitor.Options{
		Pool:         pool,
		Clock:        clock.Real{},
		Logger:       logger,
		Interval:     janitorInterval,
		MaxOutboxAge: maxOutboxAge,
		LocalGroup:   localGroup,
	}
}

// startJanitor builds the janitor for this process and starts its loop tied to
// parent. maxOutboxAge zero selects the janitor default (agent processes).
func startJanitor(parent context.Context, pool *pgxpool.Pool, localGroup string, maxOutboxAge time.Duration, logger *slog.Logger, reg prometheus.Registerer) (func(), error) {
	return startJanitorLoop(parent, func() (janitorRunner, error) {
		j, err := janitor.New(processJanitorOptions(pool, localGroup, maxOutboxAge, logger))
		if err != nil {
			return nil, fmt.Errorf("janitor: %w", err)
		}
		return j, nil
	}, janitorInterval, clock.RealSleeper{}, logger, reg)
}
