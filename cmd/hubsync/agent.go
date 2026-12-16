package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/cobra"

	"hubsync/internal/agent"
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
			return runAgent(ctx, cfg, logger, nil)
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
		NodeID:       cfg.NodeID,
		HubURL:       cfg.Agent.HubURL,
		Token:        cfg.Agent.Token,
		HTTPClient:   client,
		Pool:         pool,
		Clock:        clock.Real{},
		Sleeper:      clock.RealSleeper{},
		Logger:       logger,
		Version:      version,
		PollInterval: cfg.Agent.PollInterval,
		Registry:     reg,
		DataDir:      cfg.Agent.DataDir,
	}
}

// runAgent opens the database, ensures the agent's own hs_node row, starts the
// admin listener, and runs the hello loop until ctx is done. When ls is nil
// the admin listener is bound from cfg.Agent.AdminListen.
func runAgent(ctx context.Context, cfg *config.Config, logger *slog.Logger, ls *agentListeners) error {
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

	client, err := agent.NewHTTPClient(cfg.Agent.TLSCAFile)
	if err != nil {
		return err
	}
	reg := prometheus.NewRegistry()
	a, err := agent.New(agentOptions(cfg, client, pool, logger, reg))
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
