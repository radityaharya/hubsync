package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/config"
	"hubsync/internal/console"
	"hubsync/internal/console/auth"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/insight"
	"hubsync/internal/console/ops"
	"hubsync/internal/console/store"
	sqlfs "hubsync/sql"
)

const (
	consoleReadHeaderTimeout = 10 * time.Second
	consoleIdleTimeout       = 120 * time.Second
	consoleMaxHeaderBytes    = 64 << 10
	consoleShutdownGrace     = 5 * time.Second
)

var consoleMetaSQL = sqlfs.Must("console_store_meta.sql")

// consoleRuntime is a built console handler plus the stop function that ends
// its insight sampler and waits for it to return.
type consoleRuntime struct {
	handler http.Handler
	stop    func()
}

func newConsoleHandler(reader dto.Reader, writer dto.Writer, authenticator dto.Authenticator, logger *slog.Logger, clk clock.Clock) http.Handler {
	return console.New(console.Deps{
		Reader: reader,
		Writer: writer,
		Auth:   authenticator,
		Log:    logger,
		Clock:  clk,
	}, console.Options{})
}

// consoleReader composes the two dto.Reader halves (insight and store) with
// the Config and live Build versions. Build.ConfigVersion and
// Build.SchemaVersion come from hs_meta on every call so they reflect config
// applies without a restart.
type consoleReader struct {
	insight *insight.Insight
	store   *store.Store
	ops     *ops.Ops
	pool    *pgxpool.Pool
}

var _ dto.Reader = (*consoleReader)(nil)

func (r *consoleReader) Overview(ctx context.Context, rng dto.Range) (dto.Overview, error) {
	return r.insight.Overview(ctx, rng)
}

func (r *consoleReader) Performance(ctx context.Context, rng dto.Range) (dto.Performance, error) {
	return r.insight.Performance(ctx, rng)
}

func (r *consoleReader) Spokes(ctx context.Context, q dto.SpokeQuery) (dto.SpokesPage, error) {
	return r.store.Spokes(ctx, q)
}

func (r *consoleReader) SpokeDetail(ctx context.Context, id string) (dto.SpokeDetail, error) {
	return r.store.SpokeDetail(ctx, id)
}

func (r *consoleReader) Errors(ctx context.Context) (dto.ErrorsPage, error) {
	return r.store.Errors(ctx)
}

func (r *consoleReader) Conflicts(ctx context.Context, q dto.ConflictQuery) (dto.ConflictsPage, error) {
	return r.store.Conflicts(ctx, q)
}

func (r *consoleReader) Config(ctx context.Context) (dto.ConfigState, error) {
	return r.ops.Config(ctx)
}

func (r *consoleReader) Settings(ctx context.Context) (dto.SettingsView, error) {
	v, err := r.insight.Settings(ctx)
	if err != nil {
		return dto.SettingsView{}, err
	}
	b, err := r.Build(ctx)
	if err != nil {
		return dto.SettingsView{}, err
	}
	v.Build = b
	return v, nil
}

func (r *consoleReader) Build(ctx context.Context) (dto.Build, error) {
	b, err := r.insight.Build(ctx)
	if err != nil {
		return dto.Build{}, err
	}
	if r.pool == nil {
		return b, nil
	}
	rows, err := r.pool.Query(ctx, consoleMetaSQL)
	if err != nil {
		return dto.Build{}, fmt.Errorf("console: read build versions: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return dto.Build{}, fmt.Errorf("console: scan build version: %w", err)
		}
		switch key {
		case "config_version":
			v, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
			if err != nil {
				return dto.Build{}, fmt.Errorf("console: invalid config_version: %w", err)
			}
			b.ConfigVersion = v
		case "schema_version":
			v, err := strconv.Atoi(strings.TrimSpace(value))
			if err != nil {
				return dto.Build{}, fmt.Errorf("console: invalid schema_version: %w", err)
			}
			b.SchemaVersion = v
		}
	}
	if err := rows.Err(); err != nil {
		return dto.Build{}, fmt.Errorf("console: read build versions: %w", err)
	}
	return b, nil
}

func (r *consoleReader) Health(ctx context.Context) dto.Health {
	return r.insight.Health(ctx)
}

// buildConsole constructs the console collaborator graph, ensures the stored
// credentials exist, logs the generated first-run credentials once when this
// process created them, and starts the insight sampler.
func buildConsole(ctx context.Context, cfg *config.Config, pool *pgxpool.Pool, reg *prometheus.Registry, logger *slog.Logger, clk clock.Clock, tlsEnabled bool) (*consoleRuntime, error) {
	cons := cfg.Hub.Console
	a, err := auth.New(pool, auth.Options{
		Clock:          clk,
		Log:            logger,
		TrustedProxies: cons.TrustedProxies,
	})
	if err != nil {
		return nil, fmt.Errorf("hub: console: auth: %w", err)
	}
	hist := insight.NewMemory()
	st := store.New(pool, store.Options{
		Clock:      clk,
		LagTarget:  cons.LagTarget,
		TokenGrace: cfg.Hub.TokenGrace,
		History:    hist,
		Log:        logger,
	})
	consoleListen := cons.Listen
	if consoleListen == "" {
		consoleListen = cfg.Hub.AdminListen
	}
	ins := insight.New(insight.Options{
		Pool:     pool,
		Gatherer: reg,
		Fleet:    st,
		History:  hist,
		Clock:    clk,
		Config: insight.SettingsInput{
			Listen:        cfg.Hub.Listen,
			ConsoleListen: consoleListen,
			TLS:           tlsEnabled,
			ApplyWorkers:  cfg.Hub.ApplyWorkers,
			OnRowError:    cfg.Hub.OnRowError,
			MaxOutboxAge:  cfg.Hub.MaxOutboxAge,
			TokenGrace:    cfg.Hub.TokenGrace,
			SecurityIssues: func(ctx context.Context) []dto.SecurityIssue {
				return consoleSecurityIssues(ctx, pool, cfg, logger)
			},
		},
		Build: dto.Build{
			Version:     version,
			Commit:      commit,
			Environment: cons.Environment,
		},
		LagTarget: cons.LagTarget,
		Log:       logger,
	})
	op := ops.New(pool, ops.Options{
		Clock:        clk,
		Log:          logger,
		PublicURL:    cons.PublicURL,
		TokenGrace:   cfg.Hub.TokenGrace,
		ApplyWorkers: cfg.Hub.ApplyWorkers,
		MaxOutboxAge: cfg.Hub.MaxOutboxAge,
	})
	reader := &consoleReader{insight: ins, store: st, ops: op, pool: pool}
	handler := newConsoleHandler(reader, op, a, logger, clk)

	created, err := a.EnsureCredentials(ctx)
	if err != nil {
		return nil, fmt.Errorf("hub: console: ensure credentials: %w", err)
	}
	if created.Created {
		auth.LogInitial(logger, os.Stderr, created)
	}

	runCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ins.Run(runCtx)
	}()
	var stopOnce sync.Once
	return &consoleRuntime{
		handler: handler,
		stop: func() {
			stopOnce.Do(func() {
				cancel()
				wg.Wait()
			})
		},
	}, nil
}

func consoleSecurityIssues(ctx context.Context, pool *pgxpool.Pool, cfg *config.Config, log *slog.Logger) []dto.SecurityIssue {
	out := make([]dto.SecurityIssue, 0)
	dbIssues, err := admin.CheckSecurity(ctx, pool)
	if err != nil {
		log.Warn("console: security check failed", "error", err)
	} else {
		for _, issue := range dbIssues {
			out = append(out, dto.SecurityIssue{
				Severity: "warning",
				Code:     issue.Kind,
				Text:     issue.String(),
			})
		}
	}
	for _, issue := range admin.CheckConfigSecurity(cfg) {
		out = append(out, dto.SecurityIssue{
			Severity: "warning",
			Code:     issue.Kind,
			Text:     issue.String(),
		})
	}
	return out
}

// startConsoleListener serves the console on its own address. TLS follows the
// hub TLS configuration when present; otherwise it serves plain HTTP and logs
// the warning that credentials travel in clear unless behind a TLS proxy.
func startConsoleListener(ctx context.Context, listen string, handler http.Handler, tlsConf *tls.Config, logger *slog.Logger) (func() error, error) {
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", listen, err)
	}
	useTLS := tlsConf != nil
	if !useTLS {
		logger.Warn("console: serving plaintext HTTP; credentials travel in clear unless behind a TLS proxy", "listen", listen)
	}
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: consoleReadHeaderTimeout,
		IdleTimeout:       consoleIdleTimeout,
		MaxHeaderBytes:    consoleMaxHeaderBytes,
	}
	if useTLS {
		cc := tlsConf.Clone()
		if cc.MinVersion < tls.VersionTLS12 {
			cc.MinVersion = tls.VersionTLS12
		}
		srv.TLSConfig = cc
	}
	done := make(chan struct{})
	var serveErr error
	go func() {
		defer close(done)
		if useTLS {
			serveErr = srv.ServeTLS(ln, "", "")
		} else {
			serveErr = srv.Serve(ln)
		}
	}()
	ctxDone := make(chan struct{})
	go func() { //nolint:gosec // G118: shutdown context is detached from the canceled listener context by design
		defer close(ctxDone)
		select {
		case <-ctx.Done():
			sctx, cancel := context.WithTimeout(context.Background(), consoleShutdownGrace)
			_ = srv.Shutdown(sctx)
			cancel()
		case <-done:
		}
	}()
	var stopOnce sync.Once
	var stopErr error
	stop := func() error {
		stopOnce.Do(func() {
			sctx, cancel := context.WithTimeout(context.Background(), consoleShutdownGrace)
			_ = srv.Shutdown(sctx)
			cancel()
			<-done
			<-ctxDone
			_ = ln.Close()
			if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
				stopErr = fmt.Errorf("serve %s: %w", listen, serveErr)
			}
		})
		return stopErr
	}
	return stop, nil
}
