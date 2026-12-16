package hub

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"hubsync/internal/clock"
	"hubsync/internal/wire"
)

// Options configures a hub Server.
type Options struct {
	NodeID   string
	Pool     *pgxpool.Pool
	Clock    clock.Clock
	Logger   *slog.Logger
	Version  string
	Registry *prometheus.Registry // non-nil; caller creates; never the global default
}

// Server is the hub HTTP server.
type Server struct {
	nodeID       string
	pool         *pgxpool.Pool
	clock        clock.Clock
	log          *slog.Logger
	version      string
	registry     *prometheus.Registry
	lookup       NodeLookup
	peerLastSeen *prometheus.GaugeVec
	handler      http.Handler
	admin        http.Handler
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
	s := &Server{
		nodeID:   o.NodeID,
		pool:     o.Pool,
		clock:    clk,
		log:      log,
		version:  o.Version,
		registry: o.Registry,
	}
	s.lookup = NewPoolNodeLookup(o.Pool)
	if err := s.registerMetrics(); err != nil {
		return nil, err
	}
	s.handler = s.buildHandler()
	s.admin = s.buildAdminHandler()
	return s, nil
}

func (s *Server) registerMetrics() error {
	gauge := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hubsync_peer_last_seen_timestamp",
		Help: "Unix timestamp of the last successful /hello from a peer.",
	}, []string{"peer"})
	if err := s.registry.Register(gauge); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			existing, ok := are.ExistingCollector.(*prometheus.GaugeVec)
			if !ok {
				return fmt.Errorf("hub: register peer_last_seen metric: %w", err)
			}
			gauge = existing
		} else {
			return fmt.Errorf("hub: register peer_last_seen metric: %w", err)
		}
	}
	s.peerLastSeen = gauge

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
		r.Use(Auth(s.lookup, s.log))
		r.Post("/hello", s.handleHello)
	})
	return r
}

func (s *Server) buildAdminHandler() http.Handler {
	r := chi.NewRouter()
	r.Get("/healthz", s.handleHealthz)
	r.Get("/readyz", s.handleReadyz)
	r.Method(http.MethodGet, "/metrics", promhttp.HandlerFor(s.registry, promhttp.HandlerOpts{}))
	return r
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
// both down with a 10 second grace period. A nil tlsConf serves plaintext.
func (s *Server) Run(ctx context.Context, public, admin net.Listener, tlsConf *tls.Config) error {
	if public == nil || admin == nil {
		return errors.New("hub: public and admin listeners are required")
	}
	pubSrv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		TLSConfig:         tlsConfigFor(tlsConf),
	}
	admSrv := &http.Server{
		Handler:           s.AdminHandler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		TLSConfig:         tlsConfigFor(tlsConf),
	}

	type serveResult struct {
		name string
		err  error
	}
	results := make(chan serveResult, 2)
	var wg sync.WaitGroup
	serve := func(name string, srv *http.Server, ln net.Listener) {
		defer wg.Done()
		var err error
		if srv.TLSConfig != nil {
			err = srv.ServeTLS(ln, "", "")
		} else {
			err = srv.Serve(ln)
		}
		results <- serveResult{name: name, err: err}
	}
	wg.Add(2)
	go serve("public", pubSrv, public)
	go serve("admin", admSrv, admin)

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

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := pubSrv.Shutdown(shutdownCtx); err != nil && firstErr == nil {
		firstErr = fmt.Errorf("hub: shutdown public: %w", err)
	}
	if err := admSrv.Shutdown(shutdownCtx); err != nil && firstErr == nil {
		firstErr = fmt.Errorf("hub: shutdown admin: %w", err)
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
