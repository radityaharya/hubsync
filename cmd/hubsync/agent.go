package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/cobra"

	"hubsync/internal/agent"
	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/config"
	"hubsync/internal/db"
	"hubsync/internal/logging"
)

type agentListeners struct {
	admin net.Listener
	// started is an optional test hook invoked with the agent before Run.
	started func(*agent.Agent)
}

func newAgentCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "agent",
		Short: "Run the spoke agent",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("agent: %w", err)
			}
			logger, err := logging.New(cmd.ErrOrStderr(), cfg.Log.Level, cfg.Log.Format)
			if err != nil {
				return fmt.Errorf("agent: %w", err)
			}
			slog.SetDefault(logger)

			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()
			// SIGHUP re-reads agent.tls_ca_file and never stops the agent
			// (D-037 item 5).
			hup := make(chan os.Signal, 1)
			signal.Notify(hup, syscall.SIGHUP)
			defer signal.Stop(hup)
			return serveAgent(ctx, cfg, logger, nil, hup)
		},
	}
}

func agentOptions(
	cfg *config.Config,
	client *http.Client,
	pool *pgxpool.Pool,
	logger *slog.Logger,
	reg *prometheus.Registry,
) agent.Options {
	return agent.Options{
		NodeID:              cfg.NodeID,
		HubURL:              cfg.Agent.HubURL,
		Token:               cfg.Agent.Token,
		HTTPClient:          client,
		Pool:                pool,
		Clock:               clock.Real{},
		Sleeper:             clock.RealSleeper{},
		Logger:              logger,
		Version:             version,
		PollInterval:        cfg.Agent.PollInterval,
		MaxParallelChannels: cfg.Agent.MaxParallelChannels,
		MaxAttempts:         cfg.Agent.MaxAttempts,
		Compression:         cfg.Compression,
		Registry:            reg,
		DataDir:             cfg.Agent.DataDir,
	}
}

// agentRowErrorHook returns the apply OnRowError hook for a spoke. Spokes never
// read hs_meta on_row_error (D-029): the mode comes only from the agent's own
// config, block by default.
func agentRowErrorHook(mode string) func(context.Context, pgx.Tx) (string, error) {
	if mode == "" {
		mode = config.Default().Agent.OnRowError
	}
	return func(context.Context, pgx.Tx) (string, error) { return mode, nil }
}

// agentApplier builds the spoke applier for hub-to-spoke batches with the
// agent's own on_row_error mode.
func agentApplier(
	cfg *config.Config,
	pool *pgxpool.Pool,
	logger *slog.Logger,
	reg *prometheus.Registry,
) (*apply.Applier, error) {
	ap, err := apply.New(apply.Options{
		Pool:       pool,
		Logger:     logger,
		Clock:      clock.Real{},
		Registry:   reg,
		OnRowError: agentRowErrorHook(cfg.Agent.OnRowError),
	})
	if err != nil {
		return nil, fmt.Errorf("agent: applier: %w", err)
	}
	return ap, nil
}

// runAgent opens the database, ensures the agent's own hs_node row, starts the
// admin listener, and runs the hello loop until ctx is done. When ls is nil
// the admin listener is bound from cfg.Agent.AdminListen.
func runAgent(ctx context.Context, cfg *config.Config, logger *slog.Logger, ls *agentListeners) error {
	return serveAgent(ctx, cfg, logger, ls, nil)
}

// serveAgent is runAgent plus the SIGHUP channel (nil in tests that do not
// send one): each value re-reads agent.tls_ca_file and the mTLS client
// certificate files.
func serveAgent(ctx context.Context, cfg *config.Config, logger *slog.Logger, ls *agentListeners, hup <-chan os.Signal) error {
	if cfg == nil {
		return errors.New("agent: nil config")
	}
	if cfg.Role != config.RoleAgent {
		return fmt.Errorf("agent: config role is %q, want %q", cfg.Role, config.RoleAgent)
	}
	if logger == nil {
		logger = slog.Default()
	}

	pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{Logger: logger})
	if err != nil {
		return fmt.Errorf("agent: open database: %w", err)
	}
	defer pool.Close()

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		return fmt.Errorf("agent: %w", err)
	}
	if _, err := pool.Exec(ctx, insertNodeSQL, cfg.NodeID, "store", nil, "active"); err != nil {
		return fmt.Errorf("agent: ensure self node row: %w", err)
	}

	client, caReload, err := agent.NewHTTPClientReloadableWithClientCert(
		cfg.Agent.TLSCAFile, cfg.Agent.TLSClientCertFile, cfg.Agent.TLSClientKeyFile, logger)
	if err != nil {
		return err
	}
	if hup != nil {
		go caReload.ReloadOnSignal(ctx, hup)
	}
	reg := prometheus.NewRegistry()
	opts := agentOptions(cfg, client, pool, logger, reg)
	if opts.Applier, err = agentApplier(cfg, pool, logger, reg); err != nil {
		return err
	}
	a, err := agent.New(opts)
	if err != nil {
		return err
	}

	if ls == nil {
		ls = &agentListeners{}
	}
	adminLn := ls.admin
	if adminLn == nil {
		adminLn, err = net.Listen("tcp", cfg.Agent.AdminListen)
		if err != nil {
			return fmt.Errorf("agent: listen admin %s: %w", cfg.Agent.AdminListen, err)
		}
	}
	defer func() { _ = adminLn.Close() }()

	if ls.started != nil {
		ls.started(a)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	janStop, err := startJanitor(runCtx, pool, "store", 0, logger, reg)
	if err != nil {
		return fmt.Errorf("agent: %w", err)
	}
	defer janStop()

	admSrv := &http.Server{
		Handler:           a.AdminHandler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	serveErrCh := make(chan error, 1)
	go func() {
		err := admSrv.Serve(adminLn)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErrCh <- fmt.Errorf("agent: serve admin: %w", err)
			cancel()
			return
		}
		serveErrCh <- nil
	}()

	runErr := a.Run(runCtx)

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	_ = admSrv.Shutdown(shutdownCtx)
	serveErr := <-serveErrCh

	if runErr != nil {
		return runErr
	}
	return serveErr
}
