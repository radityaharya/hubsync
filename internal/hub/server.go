package hub

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/load"
	"hubsync/internal/metrics"
	"hubsync/internal/outbox"
	"hubsync/internal/route"
	"hubsync/internal/wire"
)

const (
	maxHeaderBytes = 64 << 10

	defaultMaxCompressedBody     = 256 << 20
	defaultMaxDecompressionRatio = 500
	defaultPushMinBytesPerSec    = 4096
	defaultPushMaxDuration       = 30 * time.Minute
	defaultPullMinBytesPerSec    = 4096
	defaultPullMaxDuration       = 30 * time.Minute
	defaultPullPoolSize          = 8
	defaultHelloPoolSize         = 8
	defaultAdminPoolSize         = 2
	defaultChannelBacklogLimit   = 2_000_000
	// channelBacklogCacheTTL bounds how often one store's channel backlog is
	// read from PostgreSQL. A rejected store retries after 30 s, so a short
	// cache never delays its recovery and keeps the push path off the database.
	channelBacklogCacheTTL = 5 * time.Second
	channelBacklogRetry    = 30 * time.Second
)

// Options configures a hub Server.
type Options struct {
	NodeID                string
	Pool                  *pgxpool.Pool
	Clock                 clock.Clock
	Logger                *slog.Logger
	Version               string
	Registry              *prometheus.Registry       // non-nil; caller creates; never the global default
	ApplyWorkers          int                        // max concurrent applies; default 16
	ChannelBacklogLimit   int64                      // one store's unacked hub-outbox rows on a channel before that store's push gets 429 channel_busy; default 2,000,000
	Applier               *apply.Applier             // optional; built from Pool/Clock/Logger when nil
	Channels              map[string]ChannelSettings // optional channel settings override for tests; nil loads hs_channel
	Router                pullRouter                 // optional; built from Pool when nil (tests)
	Outbox                outbox.Cutter              // optional; built from Pool/Router when nil (tests)
	MaxConcurrentLoads    int                        // default 2
	LoadTTL               time.Duration              // default 30 min
	NewLoadID             func() (string, error)     // optional; default load.NewRandomID
	MaxAttempts           int                        // max failed attempts before a batch blocks; default 10
	AdminExtra            http.Handler               // optional; mounted on the admin listener at /console/* with GET / -> /console/
	MaxUncompressedBody   int64                      // decompressed push body cap; default 1 GiB
	MaxCompressedBody     int64                      // compressed push body cap; default 256 MiB
	MaxDecompressionRatio *int                       // decompressed:compressed ratio guard; nil default 500, pointer to 0 disables
	PushMinBytesPerSec    int64                      // minimum push upload rate; default 4096
	PushMaxDuration       time.Duration              // maximum push request duration; default 30m
	PullMinBytesPerSec    int64                      // minimum pull download rate; default 4096
	PullMaxDuration       time.Duration              // maximum pull request duration; default 30m
	Compression           string                     // preferred response encoding for /pull and /load; default zstd
	SpoolDir              string                     // push spool directory; empty = os.TempDir()
	PullPoolSize          int                        // pull/ack/load DB request slots; default 8
	HelloPoolSize         int                        // hello/config/auth DB request slots; default 8
	AdminPoolSize         int                        // console/admin DB request slots; default 2
	// LWWMaxFutureSkew rejects LWW rows stamped further ahead than this;
	// nil selects the 5m default, a pointer to 0 disables the guard.
	LWWMaxFutureSkew  *time.Duration
	RequireClientCert bool // require a verified client cert bound to the node id (hub.tls_client_ca_file)
}

type channelBacklogKey struct {
	nodeID  string
	channel string
}

type channelBacklogEntry struct {
	rows    int64
	expires time.Time
}

// Server is the hub HTTP server.
type Server struct {
	nodeID            string
	pool              *pgxpool.Pool
	clock             clock.Clock
	log               *slog.Logger
	version           string
	registry          *prometheus.Registry
	lookup            NodeLookup
	clockSkew         *prometheus.GaugeVec
	handler           http.Handler
	admin             http.Handler
	adminExtra        http.Handler
	requireClientCert bool
	compression       wire.Encoding

	applier               batchApplier
	admission             *Admission
	channelBacklogLimit   int64
	channelBacklog        func(ctx context.Context, nodeID, channel string) (int64, error)
	channelBacklogMu      sync.Mutex
	channelBacklogCache   map[channelBacklogKey]channelBacklogEntry
	maxPushBody           int64
	maxCompressedBody     int64
	maxDecompressionRatio int
	pushMinBytesPerSec    int64
	pushMaxDuration       time.Duration
	pullMinBytesPerSec    int64
	pullMaxDuration       time.Duration
	spoolDir              string
	streamAborted         *prometheus.CounterVec
	pools                 *dbPools
	authLimiter           *authLimiter
	pushBatches           *prometheus.CounterVec
	batches               *prometheus.CounterVec // spec hubsync_batches_total
	pushDuration          *prometheus.HistogramVec
	loads                 *load.Registry

	router            pullRouter
	pullOutbox        outbox.Cutter
	ackOwner          ackOwnerLookup
	schemaVersionFunc func(context.Context) (int64, error)
	pullMu            sync.Mutex
	pullActive        map[pullKey]struct{}
	maxAttempts       int
	pullBatches       *prometheus.CounterVec
	pullWarnMu        sync.Mutex
	pullWarnAt        map[pullKey]time.Time

	agentVersionMu sync.Mutex
	agentVersions  map[string]string

	// shutdownGrace overrides the default 10 s graceful shutdown period in Run.
	shutdownGrace time.Duration
}

// New builds a hub server. It does not connect to the database beyond using
// the supplied pool.
func New(o Options) (*Server, error) {
	if o.NodeID == "" {
		return nil, errors.New("hub: node_id required")
	}
	if o.Pool == nil {
		return nil, errors.New("hub: pool required")
	}
	if o.Registry == nil {
		return nil, errors.New("hub: registry required")
	}
	clk := o.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	log := o.Logger
	if log == nil {
		log = slog.Default()
	}
	comp := o.Compression
	if comp == "" {
		comp = string(wire.EncZstd)
	}
	compression, err := wire.ParseEncoding(comp)
	if err != nil {
		return nil, fmt.Errorf("hub: compression: %w", err)
	}
	s := &Server{
		nodeID:            o.NodeID,
		pool:              o.Pool,
		clock:             clk,
		log:               log,
		version:           o.Version,
		registry:          o.Registry,
		adminExtra:        o.AdminExtra,
		requireClientCert: o.RequireClientCert,
		compression:       compression,
	}
	workers := o.ApplyWorkers
	if workers <= 0 {
		workers = defaultApplyWorkers
	}
	pullPool := o.PullPoolSize
	if pullPool <= 0 {
		pullPool = defaultPullPoolSize
	}
	helloPool := o.HelloPoolSize
	if helloPool <= 0 {
		helloPool = defaultHelloPoolSize
	}
	adminPool := o.AdminPoolSize
	if adminPool <= 0 {
		adminPool = defaultAdminPoolSize
	}
	pools, err := newDBPools(workers, pullPool, helloPool, adminPool, o.Registry)
	if err != nil {
		return nil, err
	}
	s.pools = pools
	s.lookup = NewPoolNodeLookup(o.Pool)
	s.authLimiter = newAuthLimiter(clk)
	ap := o.Applier
	if ap == nil {
		maxFutureSkew, err := resolveLWWMaxFutureSkew(o.LWWMaxFutureSkew)
		if err != nil {
			return nil, err
		}
		built, err := apply.New(apply.Options{
			Pool: o.Pool, Logger: log, Clock: clk, Relay: true, EnforceRoutes: true,
			Registry: o.Registry, MaxFutureSkew: maxFutureSkew,
		})
		if err != nil {
			return nil, fmt.Errorf("hub: applier: %w", err)
		}
		ap = built
	} else if _, err := resolveLWWMaxFutureSkew(o.LWWMaxFutureSkew); err != nil {
		return nil, err
	}
	s.applier = ap
	var loader ChannelSettingsLoader
	if o.Channels != nil {
		loader = staticChannelSettingsLoader{settings: o.Channels}
	} else {
		loader = pgChannelSettingsLoader{pool: o.Pool}
	}
	admission, err := NewAdmission(AdmissionOptions{
		Workers:  workers,
		Clock:    clk,
		Logger:   log,
		Loader:   loader,
		Registry: o.Registry,
	})
	if err != nil {
		return nil, err
	}
	s.admission = admission
	s.maxPushBody = o.MaxUncompressedBody
	if s.maxPushBody <= 0 {
		s.maxPushBody = wire.MaxUncompressedBody
	}
	s.maxCompressedBody = o.MaxCompressedBody
	if s.maxCompressedBody <= 0 {
		s.maxCompressedBody = defaultMaxCompressedBody
	}
	switch {
	case o.MaxDecompressionRatio == nil:
		s.maxDecompressionRatio = defaultMaxDecompressionRatio
	case *o.MaxDecompressionRatio < 0:
		return nil, errors.New("hub: max_decompression_ratio must not be negative")
	default:
		s.maxDecompressionRatio = *o.MaxDecompressionRatio
	}
	s.channelBacklogLimit = o.ChannelBacklogLimit
	if s.channelBacklogLimit <= 0 {
		s.channelBacklogLimit = defaultChannelBacklogLimit
	}
	s.channelBacklog = s.queryChannelBacklog
	s.channelBacklogCache = make(map[channelBacklogKey]channelBacklogEntry)
	s.pushMinBytesPerSec = o.PushMinBytesPerSec
	if s.pushMinBytesPerSec <= 0 {
		s.pushMinBytesPerSec = defaultPushMinBytesPerSec
	}
	s.pushMaxDuration = o.PushMaxDuration
	if s.pushMaxDuration <= 0 {
		s.pushMaxDuration = defaultPushMaxDuration
	}
	s.pullMinBytesPerSec = o.PullMinBytesPerSec
	if s.pullMinBytesPerSec <= 0 {
		s.pullMinBytesPerSec = defaultPullMinBytesPerSec
	}
	s.pullMaxDuration = o.PullMaxDuration
	if s.pullMaxDuration <= 0 {
		s.pullMaxDuration = defaultPullMaxDuration
	}
	s.spoolDir = o.SpoolDir
	if s.spoolDir != "" {
		if err := os.MkdirAll(s.spoolDir, 0o700); err != nil {
			return nil, fmt.Errorf("hub: spool dir: %w", err)
		}
	}

	s.maxAttempts = o.MaxAttempts
	if s.maxAttempts <= 0 {
		s.maxAttempts = defaultMaxAttempts
	}
	router := o.Router
	if router == nil {
		router = route.NewRouter(o.Pool)
	}
	s.router = router
	oc := o.Outbox
	if oc == nil {
		oc = outbox.New(outbox.Options{
			Pool:        o.Pool,
			Clock:       clk,
			Routing:     router.Predicate,
			MaxAttempts: s.maxAttempts,
		})
	}
	s.pullOutbox = oc
	s.ackOwner = sqlAckOwner{pool: o.Pool}
	s.pullActive = make(map[pullKey]struct{})
	s.pullWarnAt = make(map[pullKey]time.Time)
	s.agentVersions = make(map[string]string)
	s.loads = load.NewRegistry(load.RegistryOptions{
		Clock:         clk,
		TTL:           o.LoadTTL,
		MaxConcurrent: o.MaxConcurrentLoads,
		NewID:         o.NewLoadID,
	})
	if err := s.registerMetrics(); err != nil {
		return nil, err
	}
	if err := s.registry.Register(metrics.NewHubCollector(o.Pool, clk, log)); err != nil {
		var are prometheus.AlreadyRegisteredError
		if !errors.As(err, &are) {
			return nil, fmt.Errorf("hub: register metrics collector: %w", err)
		}
	}
	s.handler = s.buildHandler()
	s.admin = s.buildAdminHandler()
	return s, nil
}

func (s *Server) registerMetrics() error {
	clockSkew := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hubsync_clock_skew_seconds",
		Help: "Peer clock minus hub clock in seconds, reported by /v1/hello.",
	}, []string{"peer"})
	if err := s.registry.Register(clockSkew); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			existing, ok := are.ExistingCollector.(*prometheus.GaugeVec)
			if !ok {
				return fmt.Errorf("hub: register clock_skew metric: %w", err)
			}
			clockSkew = existing
		} else {
			return fmt.Errorf("hub: register clock_skew metric: %w", err)
		}
	}
	s.clockSkew = clockSkew

	batches := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hubsync_push_batches_total",
		Help: "Deprecated: use hubsync_batches_total{direction=\"received\"}. Pushed batches handled by the hub, by channel and result.",
	}, []string{"channel", "result"})
	if err := s.registry.Register(batches); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			existing, ok := are.ExistingCollector.(*prometheus.CounterVec)
			if !ok {
				return fmt.Errorf("hub: register push_batches metric: %w", err)
			}
			batches = existing
		} else {
			return fmt.Errorf("hub: register push_batches metric: %w", err)
		}
	}
	s.pushBatches = batches

	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "hubsync_push_duration_seconds",
		Help:    "Deprecated: use hubsync_apply_duration_seconds. Time spent applying one pushed batch, by channel.",
		Buckets: prometheus.DefBuckets,
	}, []string{"channel"})
	if err := s.registry.Register(duration); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			existing, ok := are.ExistingCollector.(*prometheus.HistogramVec)
			if !ok {
				return fmt.Errorf("hub: register push_duration metric: %w", err)
			}
			duration = existing
		} else {
			return fmt.Errorf("hub: register push_duration metric: %w", err)
		}
	}
	s.pushDuration = duration

	streamAborted := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hubsync_stream_aborted_total",
		Help: "Push/pull/load streams aborted by the hub stream deadline watchdog, by direction and reason.",
	}, []string{"direction", "reason"})
	if err := s.registry.Register(streamAborted); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			existing, ok := are.ExistingCollector.(*prometheus.CounterVec)
			if !ok {
				return fmt.Errorf("hub: register stream_aborted metric: %w", err)
			}
			streamAborted = existing
		} else {
			return fmt.Errorf("hub: register stream_aborted metric: %w", err)
		}
	}
	s.streamAborted = streamAborted

	pullBatches := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hubsync_pull_batches_total",
		Help: "Deprecated: use hubsync_batches_total{direction=\"sent\"}. Pulled batches handled by the hub, by channel and result.",
	}, []string{"channel", "result"})
	if err := s.registry.Register(pullBatches); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			existing, ok := are.ExistingCollector.(*prometheus.CounterVec)
			if !ok {
				return fmt.Errorf("hub: register pull_batches metric: %w", err)
			}
			pullBatches = existing
		} else {
			return fmt.Errorf("hub: register pull_batches metric: %w", err)
		}
	}
	s.pullBatches = pullBatches

	specBatches, err := apply.RegisterBatchesTotal(s.registry)
	if err != nil {
		return fmt.Errorf("hub: %w", err)
	}
	s.batches = specBatches

	for _, c := range []prometheus.Collector{
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	} {
		if err := s.registry.Register(c); err != nil {
			var are prometheus.AlreadyRegisteredError
			if !errors.As(err, &are) {
				return fmt.Errorf("hub: register collector: %w", err)
			}
		}
	}
	return nil
}

// Handler returns the public HTTP handler: /v1/*, /healthz, /readyz.
func (s *Server) Handler() http.Handler { return s.handler }

// AdminHandler returns the admin HTTP handler: /metrics, /healthz, /readyz.
func (s *Server) AdminHandler() http.Handler { return s.admin }

func (s *Server) buildHandler() http.Handler {
	r := chi.NewRouter()
	r.NotFound(func(w http.ResponseWriter, _ *http.Request) {
		wire.WriteError(w, wire.Errorf(wire.ErrNotFound, 0, "not found"))
	})
	r.Get("/healthz", s.handleHealthz)
	r.Get("/readyz", s.handleReadyz)
	r.Route("/v1", func(r chi.Router) {
		lookup := s.controlLookup()
		r.Use(authMiddleware(lookup, s.log, s.clock, s.authLimiter, !s.requireClientCert))
		if s.requireClientCert {
			r.Use(RequireNodeClientCert(s.log))
			r.Use(recordTokenUseMiddleware(lookup, s.clock))
		}
		r.Post("/hello", s.handleHello)
		r.Get("/config", s.handleConfig)
		r.Post("/push", s.handlePush)
		s.registerPullRoutes(r)
		s.registerLoadRoutes(r)
	})
	return r
}

func (s *Server) buildAdminHandler() http.Handler {
	r := chi.NewRouter()
	r.Get("/healthz", s.handleHealthz)
	r.Get("/readyz", s.handleReadyz)
	r.Method(http.MethodGet, "/metrics", promhttp.HandlerFor(s.registry, promhttp.HandlerOpts{}))
	mountAdminExtra(r, s.AdminGuard(s.adminExtra))
	return r
}

func (s *Server) recordStreamAbort(direction, reason string) {
	if s == nil || s.streamAborted == nil {
		return
	}
	if reason == "" {
		reason = abortReasonError
	}
	s.streamAborted.WithLabelValues(direction, reason).Inc()
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if s.pool == nil {
		wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "unavailable"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.pool.Ping(ctx); err != nil {
		s.log.Warn("readyz database ping failed", "error", err)
		wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "unavailable"))
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// Run serves the public and admin listeners until ctx is done, then shuts
// both down with a grace period (10 seconds by default; open connections are
// force-closed when it expires). A nil tlsConf serves public plaintext; the
// admin listener is always plaintext.
func (s *Server) Run(ctx context.Context, public, admin net.Listener, tlsConf *tls.Config) error {
	if public == nil || admin == nil {
		return errors.New("hub: public and admin listeners are required")
	}
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	if s.loads != nil {
		var janitorWG sync.WaitGroup
		janitorWG.Add(1)
		go func() {
			defer janitorWG.Done()
			s.loads.Run(runCtx)
		}()
		defer func() {
			cancelRun()
			janitorWG.Wait()
			relCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			s.loads.Shutdown(relCtx)
		}()
	}
	pubSrv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    maxHeaderBytes,
		TLSConfig:         tlsConfigFor(tlsConf),
	}
	admSrv := &http.Server{
		Handler:           s.AdminHandler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    maxHeaderBytes,
	}

	type serveResult struct {
		name string
		err  error
	}
	results := make(chan serveResult, 2)
	var wg sync.WaitGroup
	serve := func(name string, srv *http.Server, ln net.Listener, useTLS bool) {
		defer wg.Done()
		var err error
		if useTLS {
			err = srv.ServeTLS(ln, "", "")
		} else {
			err = srv.Serve(ln)
		}
		results <- serveResult{name: name, err: err}
	}
	wg.Add(2)
	go serve("public", pubSrv, public, pubSrv.TLSConfig != nil)
	go serve("admin", admSrv, admin, false)

	var firstErr error
	pending := 2
	select {
	case <-ctx.Done():
	case res := <-results:
		pending--
		if res.err != nil && !errors.Is(res.err, http.ErrServerClosed) {
			firstErr = fmt.Errorf("hub: serve %s: %w", res.name, res.err)
		}
	}

	grace := s.shutdownGrace
	if grace <= 0 {
		grace = 10 * time.Second
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	pubErr := pubSrv.Shutdown(shutdownCtx)
	admErr := admSrv.Shutdown(shutdownCtx)
	if errors.Is(pubErr, context.DeadlineExceeded) || errors.Is(admErr, context.DeadlineExceeded) {
		_ = pubSrv.Close()
		_ = admSrv.Close()
	}
	if pubErr != nil && firstErr == nil {
		firstErr = fmt.Errorf("hub: shutdown public: %w", pubErr)
	}
	if admErr != nil && firstErr == nil {
		firstErr = fmt.Errorf("hub: shutdown admin: %w", admErr)
	}
	for i := 0; i < pending; i++ {
		res := <-results
		if res.err != nil && !errors.Is(res.err, http.ErrServerClosed) && firstErr == nil {
			firstErr = fmt.Errorf("hub: serve %s: %w", res.name, res.err)
		}
	}
	wg.Wait()
	return firstErr
}

func tlsConfigFor(c *tls.Config) *tls.Config {
	if c == nil {
		return nil
	}
	cc := c.Clone()
	if cc.MinVersion < tls.VersionTLS12 {
		cc.MinVersion = tls.VersionTLS12
	}
	return cc
}
