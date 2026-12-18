package hub

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/wire"
)

// Database request classes over the shared hub pgxpool. The pool is sized in
// cmd/hubsync/hub.go so the sum of the class limits plus background headroom
// fits inside max_conns. Each class gets its own non-blocking semaphore, so a
// saturated apply class cannot take the connections reserved for auth/hello or
// pull/ack. Background work (janitor, metrics collector, console sampler)
// relies on the extra headroom.
type dbClass string

const (
	classApply   dbClass = "apply"
	classPull    dbClass = "pull"
	classControl dbClass = "control"
	classAdmin   dbClass = "admin"
)

var allDBClasses = []dbClass{classApply, classPull, classControl, classAdmin}

const dbClassBusyRetry = time.Second

type classLimiter struct {
	name string
	sem  chan struct{}
	// inUse is mirrored into the gauge on every change. limit is fixed.
	inUse atomic.Int64
	gauge *prometheus.GaugeVec
}

type dbPools struct {
	limits    map[dbClass]*classLimiter
	saturated *prometheus.CounterVec
}

func registerCounterVec(reg *prometheus.Registry, cv *prometheus.CounterVec) (*prometheus.CounterVec, error) {
	if err := reg.Register(cv); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			existing, ok := are.ExistingCollector.(*prometheus.CounterVec)
			if !ok {
				return nil, err
			}
			return existing, nil
		}
		return nil, err
	}
	return cv, nil
}

func registerGaugeVec(reg *prometheus.Registry, gv *prometheus.GaugeVec) (*prometheus.GaugeVec, error) {
	if err := reg.Register(gv); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			existing, ok := are.ExistingCollector.(*prometheus.GaugeVec)
			if !ok {
				return nil, err
			}
			return existing, nil
		}
		return nil, err
	}
	return gv, nil
}

func newDBPools(apply, pull, control, admin int, reg *prometheus.Registry) (*dbPools, error) {
	inUse := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hubsync_db_pool_in_use",
		Help: "Hub database request slots currently held, by request class.",
	}, []string{"class"})
	limit := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hubsync_db_pool_limit",
		Help: "Hub database request slot limit, by request class.",
	}, []string{"class"})
	saturated := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hubsync_db_pool_saturated_total",
		Help: "Hub requests rejected because their database request class was full.",
	}, []string{"class"})
	if reg != nil {
		var err error
		if inUse, err = registerGaugeVec(reg, inUse); err != nil {
			return nil, fmt.Errorf("hub: register db pool in_use metric: %w", err)
		}
		if limit, err = registerGaugeVec(reg, limit); err != nil {
			return nil, fmt.Errorf("hub: register db pool limit metric: %w", err)
		}
		if saturated, err = registerCounterVec(reg, saturated); err != nil {
			return nil, fmt.Errorf("hub: register db pool saturated metric: %w", err)
		}
	}
	p := &dbPools{
		limits:    make(map[dbClass]*classLimiter, len(allDBClasses)),
		saturated: saturated,
	}
	sizes := map[dbClass]int{
		classApply:   apply,
		classPull:    pull,
		classControl: control,
		classAdmin:   admin,
	}
	for _, c := range allDBClasses {
		n := sizes[c]
		if n < 1 {
			n = 1
		}
		l := &classLimiter{
			name:  string(c),
			sem:   make(chan struct{}, n),
			gauge: inUse,
		}
		if inUse != nil {
			inUse.WithLabelValues(string(c)).Set(0)
			limit.WithLabelValues(string(c)).Set(float64(n))
		}
		if saturated != nil {
			saturated.WithLabelValues(string(c)).Add(0)
		}
		p.limits[c] = l
	}
	return p, nil
}

// tryAcquire takes one slot of class c without waiting. On success the
// returned release function is safe to call more than once.
func (p *dbPools) tryAcquire(c dbClass) (release func(), ok bool) {
	return p.tryAcquireClass(c, true)
}

// tryAcquireBestEffort takes one slot of class c without waiting and without
// counting a miss as request saturation (for best-effort telemetry writes).
func (p *dbPools) tryAcquireBestEffort(c dbClass) (release func(), ok bool) {
	return p.tryAcquireClass(c, false)
}

func (p *dbPools) tryAcquireClass(c dbClass, countSaturation bool) (release func(), ok bool) {
	if p == nil {
		return func() {}, true
	}
	l := p.limits[c]
	if l == nil {
		return func() {}, true
	}
	select {
	case l.sem <- struct{}{}:
		l.inUse.Add(1)
		if l.gauge != nil {
			l.gauge.WithLabelValues(l.name).Inc()
		}
		var once sync.Once
		return func() {
			once.Do(func() {
				<-l.sem
				l.inUse.Add(-1)
				if l.gauge != nil {
					l.gauge.WithLabelValues(l.name).Dec()
				}
			})
		}, true
	default:
		if countSaturation && p.saturated != nil {
			p.saturated.WithLabelValues(l.name).Inc()
		}
		return nil, false
	}
}

func (p *dbPools) inUse(c dbClass) int64 {
	if p == nil {
		return 0
	}
	if l := p.limits[c]; l != nil {
		return l.inUse.Load()
	}
	return 0
}

// limitedLookup wraps a NodeLookup so authentication lookups take a control
// class slot instead of competing with apply workers.
type limitedLookup struct {
	inner NodeLookup
	pools *dbPools
}

func newLimitedLookup(inner NodeLookup, pools *dbPools) NodeLookup {
	if inner == nil {
		return nil
	}
	if _, already := inner.(*limitedLookup); already {
		return inner
	}
	return &limitedLookup{inner: inner, pools: pools}
}

// controlLookup wraps s.lookup for the control (auth/hello/config) database
// request class without changing the concrete lookup stored on Server.
func (s *Server) controlLookup() NodeLookup {
	if s == nil || s.lookup == nil {
		return nil
	}
	return newLimitedLookup(s.lookup, s.pools)
}

func (l *limitedLookup) TokenHash(ctx context.Context, nodeID string) ([]byte, string, error) {
	rel, ok := l.pools.tryAcquire(classControl)
	if !ok {
		return nil, "", wire.Errorf(wire.ErrChannelBusy, dbClassBusyRetry, "hub busy")
	}
	defer rel()
	return l.inner.TokenHash(ctx, nodeID)
}

func (l *limitedLookup) PreviousTokenHash(ctx context.Context, nodeID string) ([]byte, time.Time, bool, error) {
	pl, ok := l.inner.(PreviousTokenLookup)
	if !ok {
		return nil, time.Time{}, false, nil
	}
	rel, acquired := l.pools.tryAcquire(classControl)
	if !acquired {
		return nil, time.Time{}, false, wire.Errorf(wire.ErrChannelBusy, dbClassBusyRetry, "hub busy")
	}
	defer rel()
	return pl.PreviousTokenHash(ctx, nodeID)
}

// RecordTokenUse forwards to the wrapped lookup when it records token use, so
// the control-class wrapper does not hide last-used tracking. It checks any
// in-memory throttle before acquiring a control slot and uses best-effort
// acquisition so skipped telemetry never inflates hubsync_db_pool_saturated_total.
func (l *limitedLookup) RecordTokenUse(ctx context.Context, nodeID string, at time.Time) {
	rec, ok := l.inner.(TokenUsageRecorder)
	if !ok {
		return
	}
	if p, ok := l.inner.(*PoolNodeLookup); ok && !p.dueForRecord(nodeID, at) {
		return
	}
	rel, acquired := l.pools.tryAcquireBestEffort(classControl)
	if !acquired {
		return
	}
	defer rel()
	rec.RecordTokenUse(ctx, nodeID, at)
}

// AdminGuard wraps an admin/console handler so it uses the admin request class
// and cannot hold more than the configured admin pool connections.
func (s *Server) AdminGuard(next http.Handler) http.Handler {
	if next == nil {
		return nil
	}
	if s == nil || s.pools == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rel, ok := s.pools.tryAcquire(classAdmin)
		if !ok {
			wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, dbClassBusyRetry, "admin busy"))
			return
		}
		defer rel()
		next.ServeHTTP(w, r)
	})
}
