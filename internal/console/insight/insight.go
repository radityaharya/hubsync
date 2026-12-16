// Package insight implements the hub-side read views of the console that are
// not backed by a single store query (Overview, Performance, Settings, Build,
// Health) and keeps the in-memory History time series.
package insight

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
)

// FleetSource supplies the current fleet sample and rows. It is implemented by
// internal/console/store.
type FleetSource interface {
	Fleet(ctx context.Context) (dto.FleetSnapshot, []dto.SpokeRow, error)
}

// SettingsInput carries the hub configuration values SettingsView shows.
type SettingsInput struct {
	Listen         string
	ConsoleListen  string
	TLS            bool
	ApplyWorkers   int
	OnRowError     string
	MaxOutboxAge   time.Duration
	TokenGrace     time.Duration
	SecurityIssues func(ctx context.Context) []dto.SecurityIssue
}

// Options configures an Insight.
type Options struct {
	Pool              *pgxpool.Pool
	Gatherer          prometheus.Gatherer
	Fleet             FleetSource
	History           *Memory // nil = a new in-memory history
	Clock             clock.Clock
	Config            SettingsInput
	Build             dto.Build
	LagTarget         time.Duration
	DisconnectedAfter time.Duration // default 60s; telemetry older than 3x is stale
	Log               *slog.Logger
}

const (
	defaultLagTarget         = 30 * time.Second
	defaultDisconnectedAfter = 60 * time.Second
	defaultSampleStep        = 15 * time.Second
)

// Insight implements the hub-side part of dto.Reader and owns the in-memory
// History and its sampler. It has no mutable package-level state.
type Insight struct {
	pool              *pgxpool.Pool
	gatherer          prometheus.Gatherer
	fleet             FleetSource
	history           *Memory
	clk               clock.Clock
	cfg               SettingsInput
	build             dto.Build
	lagTarget         time.Duration
	disconnectedAfter time.Duration
	log               *slog.Logger
	sampleInterval    time.Duration
}

// New builds an Insight. Nil Clock uses clock.Real, nil Log uses
// slog.Default, nil History creates a fresh Memory and a zero LagTarget
// defaults to 30 s.
func New(o Options) *Insight {
	clk := o.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	log := o.Log
	if log == nil {
		log = slog.Default()
	}
	hist := o.History
	if hist == nil {
		hist = NewMemory()
	}
	lag := o.LagTarget
	if lag <= 0 {
		lag = defaultLagTarget
	}
	disconnected := o.DisconnectedAfter
	if disconnected <= 0 {
		disconnected = defaultDisconnectedAfter
	}
	return &Insight{
		pool:              o.Pool,
		gatherer:          o.Gatherer,
		fleet:             o.Fleet,
		history:           hist,
		clk:               clk,
		cfg:               o.Config,
		build:             o.Build,
		lagTarget:         lag,
		disconnectedAfter: disconnected,
		log:               log,
		sampleInterval:    defaultSampleStep,
	}
}

func (i *Insight) now() time.Time { return i.clk.Now().UTC() }

func rangeDuration(r dto.Range) (time.Duration, error) {
	switch r {
	case dto.Range1h, "":
		return time.Hour, nil
	case dto.Range6h:
		return 6 * time.Hour, nil
	case dto.Range24h:
		return 24 * time.Hour, nil
	case dto.Range7d:
		return 7 * 24 * time.Hour, nil
	default:
		return 0, fmt.Errorf("%w: unknown range %q", dto.ErrInvalid, r)
	}
}

// Settings returns the read-only hub settings view.
func (i *Insight) Settings(ctx context.Context) (dto.SettingsView, error) {
	v := dto.SettingsView{
		Build:               i.build,
		Listen:              i.cfg.Listen,
		ConsoleListen:       i.cfg.ConsoleListen,
		TLS:                 i.cfg.TLS,
		ApplyWorkers:        i.cfg.ApplyWorkers,
		OnRowError:          i.cfg.OnRowError,
		MaxOutboxAgeSeconds: i.cfg.MaxOutboxAge.Seconds(),
		TokenGraceSeconds:   i.cfg.TokenGrace.Seconds(),
		LagTargetSeconds:    i.lagTarget.Seconds(),
		Security:            []dto.SecurityIssue{},
	}
	if i.cfg.SecurityIssues != nil {
		if issues := i.cfg.SecurityIssues(ctx); issues != nil {
			v.Security = issues
		}
	}
	return v, nil
}

// Build returns the running hub build identity.
func (i *Insight) Build(ctx context.Context) (dto.Build, error) {
	return i.build, nil
}

// Health reports hub and database health.
func (i *Insight) Health(ctx context.Context) dto.Health {
	if i.pool == nil {
		return dto.Health{Hub: "degraded", Database: "down"}
	}
	if err := i.pool.Ping(ctx); err != nil {
		i.log.Warn("console: insight health check failed", "error", err)
		return dto.Health{Hub: "degraded", Database: "down"}
	}
	return dto.Health{Hub: "ok", Database: "ok"}
}

// Run samples the fleet every 15 s (or the configured interval) into History
// until ctx ends. Sampling errors are logged and the next tick retries.
func (i *Insight) Run(ctx context.Context) {
	if i.fleet == nil {
		return
	}
	interval := i.sampleInterval
	if interval <= 0 {
		interval = defaultSampleStep
	}
	i.sample(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			i.sample(ctx)
		}
	}
}

func (i *Insight) sample(ctx context.Context) {
	snap, _, err := i.fleet.Fleet(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		i.log.Warn("console: insight sample failed", "error", err)
		return
	}
	if snap.At.IsZero() {
		snap.At = i.now()
	}
	i.history.Record(snap)
}
