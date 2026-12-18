package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"hubsync/internal/clock"
	"hubsync/internal/logging"
	"hubsync/internal/outbox"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

var agentMetaSQL = sqlfs.Must("agent_meta.sql")

const (
	defaultPollInterval = 5 * time.Second
	backoffMin          = time.Second
	backoffMax          = 5 * time.Minute
	unauthorizedWait    = 5 * time.Minute
	nodeBlockedWait     = 5 * time.Minute
	maxHelloResponse    = 1 << 20
)

// Options configures an Agent.
type Options struct {
	NodeID       string
	HubURL       string // base, e.g. https://lb:8443
	Token        string
	HTTPClient   *http.Client // caller builds (TLS, timeouts); see NewHTTPClient
	Pool         *pgxpool.Pool
	Clock        clock.Clock
	Sleeper      clock.Sleeper
	Rand         clock.Rand
	Logger       *slog.Logger
	Version      string
	PollInterval time.Duration
	Registry     *prometheus.Registry

	Outbox  outbox.Cutter     // default: outbox.New from Pool
	Capture captureReconciler // default: admin.NewCaptureInstaller(Pool) when Pool is set
	Applier BatchApplier      // default: apply.New from Pool when Pool is set
	// MaxParallelChannels bounds concurrent in-flight channel batches and is
	// also the number of persistent per-channel workers that can push at once
	// (default 2). Each worker holds one slot for one batch. With 1, channels
	// share a single slot, so a slow batch on one channel delays the others.
	MaxParallelChannels int    // default 2
	MaxAttempts         int    // failed push attempts before a batch blocks; default 10
	Compression         string // default "zstd"
	DataDir             string // optional Postgres data dir for disk telemetry
}

// metaQuerier is the subset of *pgxpool.Pool used to read hs_meta.
type metaQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// Agent runs the spoke hello loop.
type Agent struct {
	nodeID       string
	baseURL      string
	token        string
	client       *http.Client
	meta         metaQuerier
	clock        clock.Clock
	sleeper      clock.Sleeper
	logger       *slog.Logger
	version      string
	pollInterval time.Duration
	registry     *prometheus.Registry
	backoff      *Backoff
	rand         clock.Rand
	ready        atomic.Bool
	push         *pushState
	pull         *pullState
	config       *configState
	telemetry    *telemetryState

	// causeLogged is the time of the last WARN per distinct hello failure
	// cause; touched only by the Run goroutine.
	causeLogged map[string]time.Time

	mu       sync.RWMutex
	lastResp wire.HelloResponse
	lastAt   time.Time
	hasLast  bool

	workersMu sync.Mutex
	workers   map[string]*channelWorker
}

// fallbackRand uses math/rand/v2 when no Rand is injected.
type fallbackRand struct{}

func (fallbackRand) Int64N(n int64) int64 { return rand.Int64N(n) } //nolint:gosec // backoff jitter, not security-sensitive

// New validates o and builds an Agent.
func New(o Options) (*Agent, error) {
	if o.NodeID == "" {
		return nil, errors.New("agent: node_id required")
	}
	if o.HubURL == "" {
		return nil, errors.New("agent: hub_url required")
	}
	u, err := url.Parse(o.HubURL)
	if err != nil {
		return nil, fmt.Errorf("agent: parse hub_url: %w", err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("agent: hub_url %q must be an http(s) URL", o.HubURL)
	}
	if o.HTTPClient == nil {
		return nil, errors.New("agent: HTTPClient required")
	}

	clk := o.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	sl := o.Sleeper
	if sl == nil {
		sl = clock.RealSleeper{}
	}
	r := o.Rand
	if r == nil {
		r = fallbackRand{}
	}
	log := o.Logger
	if log == nil {
		log = slog.Default()
	}
	reg := o.Registry
	if reg == nil {
		reg = prometheus.NewRegistry()
	}
	poll := o.PollInterval
	if poll <= 0 {
		poll = defaultPollInterval
	}
	push, err := buildPushState(o, clk, r, reg)
	if err != nil {
		return nil, err
	}
	cfgState, err := newConfigState(o, reg)
	if err != nil {
		return nil, err
	}
	pullState, err := buildPullState(o, log, clk, reg)
	if err != nil {
		return nil, err
	}

	a := &Agent{
		nodeID:       o.NodeID,
		baseURL:      strings.TrimRight(o.HubURL, "/"),
		token:        o.Token,
		client:       o.HTTPClient,
		clock:        clk,
		sleeper:      sl,
		logger:       log,
		version:      o.Version,
		pollInterval: poll,
		registry:     reg,
		backoff:      NewBackoff(backoffMin, backoffMax, r),
		rand:         r,
		push:         push,
		pull:         pullState,
		config:       cfgState,
		telemetry:    newTelemetryState(o, clk, log),
	}
	if o.Pool != nil {
		a.meta = o.Pool
	}
	a.instrumentCalls()
	return a, nil
}

// metaVersions reads schema_version and config_version from hs_meta. With a
// nil pool both are 0.
func (a *Agent) metaVersions(ctx context.Context) (schemaVersion, configVersion int64, err error) {
	if a.meta == nil {
		return 0, 0, nil
	}
	rows, err := a.meta.Query(ctx, agentMetaSQL)
	if err != nil {
		return 0, 0, fmt.Errorf("agent: query hs_meta: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return 0, 0, fmt.Errorf("agent: scan hs_meta: %w", err)
		}
		n, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("agent: parse hs_meta %s: %w", key, err)
		}
		switch key {
		case "schema_version":
			schemaVersion = n
		case "config_version":
			configVersion = n
		}
	}
	if err := rows.Err(); err != nil {
		return 0, 0, fmt.Errorf("agent: read hs_meta: %w", err)
	}
	return schemaVersion, configVersion, nil
}

// Hello performs one POST /v1/hello call. A non-2xx response is returned as
// the error from wire.DecodeError.
func (a *Agent) Hello(ctx context.Context) (*wire.HelloResponse, error) {
	schemaVersion, configVersion, err := a.metaVersions(ctx)
	if err != nil {
		return nil, err
	}
	lag, tel := a.collectHelloTelemetry(ctx)
	body := wire.HelloRequest{
		NodeID:        a.nodeID,
		AgentVersion:  a.version,
		SchemaVersion: schemaVersion,
		ConfigVersion: configVersion,
		Clock:         a.clock.Now().UTC(),
		Lag:           lag,
		Telemetry:     tel,
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("agent: encode hello: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.baseURL+"/v1/hello", bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("agent: build hello request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+a.token)
	req.Header.Set("X-Node-Id", a.nodeID)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "hubsync/"+a.version)

	start := a.clock.Now()
	resp, err := a.client.Do(req)
	if err != nil {
		a.recordHubFailure(err)
		return nil, fmt.Errorf("agent: hello: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		derr := helloRejectedErrorFor(wire.DecodeError(resp))
		a.recordHubFailure(derr)
		return nil, derr
	}

	var out wire.HelloResponse
	dec := json.NewDecoder(io.LimitReader(resp.Body, maxHelloResponse))
	if err := dec.Decode(&out); err != nil {
		a.recordHubFailure(err)
		return nil, fmt.Errorf("agent: decode hello response: %w", err)
	}
	a.observeHelloRTT(a.clock.Now().Sub(start))

	at := a.clock.Now().UTC()
	a.mu.Lock()
	a.lastResp = out
	a.lastAt = at
	a.hasLast = true
	a.mu.Unlock()
	a.ready.Store(true)

	a.logger.Debug("hello ok",
		logging.KeyNodeID, a.nodeID,
		"config_version", out.ConfigVersion,
		"node_status", out.NodeStatus,
	)
	return &out, nil
}

// Run loops until ctx is done and returns nil. An active hello keeps one
// persistent worker per enabled channel running; any non-active status or a
// failed hello (including 401/403) stops all workers until a later active
// hello.
func (a *Agent) Run(ctx context.Context) error {
	defer a.stopWorkers()
	for {
		if ctx.Err() != nil {
			return nil
		}
		resp, err := a.Hello(ctx)
		var wait time.Duration
		if err == nil {
			a.backoff.Reset()
			loading := needsLoad(resp)
			if loading {
				a.stopWorkers()
			}
			if a.shouldSyncConfig(ctx, resp) {
				if syncErr := a.SyncConfig(ctx); syncErr != nil && ctx.Err() == nil {
					a.logger.Warn("config sync failed",
						logging.KeyNodeID, a.nodeID,
						"error", syncErr,
					)
				}
			}
			if loading {
				loadOpts := loadOptions{
					skipOutboxDrain: hasDirective(resp, directiveSkipOutboxDrain),
				}
				if loadErr := a.load(ctx, loadOpts); loadErr != nil && ctx.Err() == nil {
					attrs := []any{
						logging.KeyNodeID, a.nodeID,
						"error", loadErr,
					}
					if isLoadLockTimeout(loadErr) {
						attrs = append(attrs, "retryable", true, "reason", "lock_timeout")
					}
					a.logger.Warn("load failed", attrs...)
					wait = a.loadRetryWait(loadErr)
				} else {
					wait = 0
				}
			} else if resp != nil && resp.NodeStatus == "active" {
				a.syncWorkers(ctx)
				wait = a.pollInterval
			} else {
				a.stopWorkers()
				wait = a.pollInterval
			}
		} else {
			a.stopWorkers()
			if ctx.Err() != nil {
				return nil
			}
			wait = a.errorWait(err)
		}
		if err := a.sleeper.Sleep(ctx, wait); err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}
			return err
		}
	}
}

// errorWait applies the error-specific waits. Overrides do not advance the
// backoff; everything else uses Backoff.Next.
func (a *Agent) errorWait(err error) time.Duration {
	switch {
	case errors.Is(err, wire.ErrUnauthorized):
		a.logger.Error("hello unauthorized",
			logging.KeyNodeID, a.nodeID,
			"error", err,
		)
		return unauthorizedWait
	case errors.Is(err, wire.ErrNodeBlocked):
		a.logger.Error("hello node blocked",
			logging.KeyNodeID, a.nodeID,
			"error", err,
		)
		return nodeBlockedWait
	}
	var we *wire.Error
	if errors.As(err, &we) && we.RetryAfter > 0 {
		wait := a.jitterRetryAfter(we.RetryAfter)
		a.logger.Warn("hello failed, waiting retry_after",
			logging.KeyNodeID, a.nodeID,
			"wait", wait,
			"error", err,
		)
		return wait
	}
	wait := a.backoff.Next()
	if errors.Is(err, ErrHubRejectedHello) && !a.allowCauseLog("hello_body_rejected") {
		a.logger.Debug("hello failed, same cause as the last warning",
			logging.KeyNodeID, a.nodeID,
			"wait", wait,
			"error", err,
		)
		return wait
	}
	a.logger.Warn("hello failed",
		logging.KeyNodeID, a.nodeID,
		"wait", wait,
		"error", err,
	)
	return wait
}

// jitterRetryAfter honours the hub's Retry-After lower bound and adds up to
// 25% (capped at 30s) positive jitter so a fleet receiving the same 429 does
// not reconnect in lockstep.
func (a *Agent) jitterRetryAfter(base time.Duration) time.Duration {
	if base <= 0 || a.rand == nil {
		return base
	}
	extra := base / 4
	if extra > 30*time.Second {
		extra = 30 * time.Second
	}
	if extra <= 0 {
		return base
	}
	return base + time.Duration(a.rand.Int64N(int64(extra)+1))
}

// LastHello returns the last successful hello response, its time, and whether
// a successful hello has happened.
func (a *Agent) LastHello() (wire.HelloResponse, time.Time, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if !a.hasLast {
		return wire.HelloResponse{}, time.Time{}, false
	}
	return a.lastResp, a.lastAt, true
}

// AdminHandler serves /healthz, /readyz and /metrics.
func (a *Agent) AdminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = io.WriteString(w, "ok")
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if !a.ready.Load() {
			wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "not ready"))
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = io.WriteString(w, "ok")
	})
	mux.Handle("/metrics", promhttp.HandlerFor(a.registry, promhttp.HandlerOpts{}))
	return mux
}
