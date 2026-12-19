package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/cobra"

	"hubsync/internal/clock"
	"hubsync/internal/config"
	"hubsync/internal/db"
	"hubsync/internal/hub"
	"hubsync/internal/logging"
	sqlfs "hubsync/sql"
)

var insertNodeSQL = sqlfs.Must("admin_insert_node.sql")

type hubListeners struct {
	public net.Listener
	admin  net.Listener
}

func newHubCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "hub",
		Short: "Run the hub HTTP server",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("hub: %w", err)
			}
			logger, err := logging.New(cmd.ErrOrStderr(), cfg.Log.Level, cfg.Log.Format)
			if err != nil {
				return fmt.Errorf("hub: %w", err)
			}
			slog.SetDefault(logger)

			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()
			// SIGHUP reloads the TLS certificate and never stops the hub
			// (D-037 item 5). It is registered before startup so an early
			// SIGHUP is held, not fatal.
			hup := make(chan os.Signal, 1)
			signal.Notify(hup, syscall.SIGHUP)
			defer signal.Stop(hup)
			return serveHub(ctx, cfg, logger, nil, hup)
		},
	}
}

func loadConfig(cmd *cobra.Command) (*config.Config, error) {
	path := adminConfigPath(cmd)
	cfg, err := config.Load(path, os.Environ())
	if err != nil {
		return nil, fmt.Errorf("load config %s: %w", path, err)
	}
	return cfg, nil
}

// enforceConsoleExposure refuses to start when the console would be served
// over plaintext HTTP on a non-loopback listener without an explicit
// hub.console.allow_plaintext_remote: true override. With the override it
// logs a loud WARN because console credentials and new node tokens travel in
// clear.
func enforceConsoleExposure(cfg *config.Config, logger *slog.Logger) error {
	listen, risky := cfg.ConsolePlaintextRemote()
	if !risky {
		return nil
	}
	if !cfg.Hub.Console.AllowPlaintextRemote {
		return fmt.Errorf("hub: console: refusing to serve plaintext HTTP on non-loopback listener %q; bind hub.admin_listen or hub.console.listen to loopback, configure hub.tls_cert_file/hub.tls_key_file for a separate console listener, or explicitly set hub.console.allow_plaintext_remote: true", listen)
	}
	logger.Warn("hub: console: serving plaintext HTTP on a non-loopback listener; credentials and node tokens travel in clear",
		"listen", listen, "override", "hub.console.allow_plaintext_remote")
	return nil
}

// buildTLSConfig returns the hub's server tls.Config, the reloader behind its
// GetCertificate and the optional client CA reloader for mTLS. All are nil
// when the hub serves plaintext.
func buildTLSConfig(certFile, keyFile, clientCAFile string, insecurePlaintext bool, logger *slog.Logger) (*tls.Config, *hub.CertReloader, *hub.ClientCAReloader, error) {
	if certFile == "" && keyFile == "" {
		if clientCAFile != "" {
			return nil, nil, nil, errors.New("hub: tls_client_ca_file requires tls_cert_file and tls_key_file")
		}
		if insecurePlaintext {
			return nil, nil, nil, nil
		}
		return nil, nil, nil, errors.New("hub: tls_cert_file and tls_key_file are required unless insecure_plaintext is set")
	}
	if certFile == "" || keyFile == "" {
		return nil, nil, nil, errors.New("hub: tls_cert_file and tls_key_file must both be set")
	}
	rl, err := hub.NewCertReloader(certFile, keyFile, logger)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("hub: load TLS key pair: %w", err)
	}
	var ca *hub.ClientCAReloader
	if clientCAFile != "" {
		ca, err = hub.NewClientCAReloader(clientCAFile, logger)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("hub: load TLS client CA: %w", err)
		}
	}
	return rl.ConfigWithClientCA(ca), rl, ca, nil
}

// applyOnRowError writes hub.on_row_error to hs_meta on_row_error (D-029), the
// key apply and the admin commands read. It logs at INFO only when the stored
// value changed. A programmatic config with the value unset means block (a
// loaded config is always validated and defaulted).
func applyOnRowError(ctx context.Context, q hub.RowQuerier, cfg *config.Config, logger *slog.Logger) error {
	mode := cfg.Hub.OnRowError
	if mode == "" {
		mode = config.Default().Hub.OnRowError
	}
	old, changed, err := hub.SetOnRowError(ctx, q, mode)
	if err != nil {
		return err
	}
	if changed {
		logger.Info("hub: on_row_error set", "node_id", cfg.NodeID, "old", old, "new", mode)
	}
	return nil
}

// runHub opens the database, ensures the hub's own hs_node row, and serves the
// public and admin listeners until ctx is done. When ls is nil the listeners
// are bound from cfg.Hub.Listen and cfg.Hub.AdminListen.
func runHub(ctx context.Context, cfg *config.Config, logger *slog.Logger, ls *hubListeners) error {
	return serveHub(ctx, cfg, logger, ls, nil)
}

// hubOptionsFromConfig maps the hub section of the process config onto
// hub.Options. Pool, Clock, Logger, Registry and AdminExtra are filled by the
// caller because serveHub and tests construct them differently.
func hubOptionsFromConfig(cfg *config.Config) hub.Options {
	lwwMaxFutureSkew := cfg.Hub.LWWMaxFutureSkew
	maxDecompressionRatio := cfg.Hub.MaxDecompressionRatio
	return hub.Options{
		NodeID:                cfg.NodeID,
		Version:               version,
		ApplyWorkers:          cfg.Hub.ApplyWorkers,
		ChannelBacklogLimit:   cfg.Hub.ChannelBacklogLimit,
		MaxConcurrentLoads:    cfg.Hub.MaxConcurrentLoads,
		LoadTTL:               cfg.Hub.LoadTTL,
		MaxUncompressedBody:   cfg.Hub.MaxUncompressedBody,
		MaxCompressedBody:     cfg.Hub.MaxCompressedBody,
		MaxDecompressionRatio: &maxDecompressionRatio,
		PushMinBytesPerSec:    cfg.Hub.PushMinBytesPerSec,
		PushMaxDuration:       cfg.Hub.PushMaxDuration,
		PullMinBytesPerSec:    cfg.Hub.PullMinBytesPerSec,
		PullMaxDuration:       cfg.Hub.PullMaxDuration,
		Compression:           cfg.Compression,
		SpoolDir:              cfg.Hub.SpoolDir,
		PullPoolSize:          cfg.Hub.PullPoolSize,
		HelloPoolSize:         cfg.Hub.HelloPoolSize,
		AdminPoolSize:         cfg.Hub.AdminPoolSize,
		LWWMaxFutureSkew:      &lwwMaxFutureSkew,
		RequireClientCert:     cfg.Hub.TLSClientCAFile != "",
	}
}

// serveHub is runHub plus the SIGHUP channel (nil in tests that do not send
// one): each value reloads the TLS certificate.
func serveHub(ctx context.Context, cfg *config.Config, logger *slog.Logger, ls *hubListeners, hup <-chan os.Signal) error {
	if cfg == nil {
		return errors.New("hub: nil config")
	}
	if cfg.Role != config.RoleHub {
		return fmt.Errorf("hub: config role is %q, want %q", cfg.Role, config.RoleHub)
	}
	if logger == nil {
		logger = slog.Default()
	}
	if err := enforceConsoleExposure(cfg, logger); err != nil {
		return err
	}
	tlsConf, certs, clientCA, err := buildTLSConfig(cfg.Hub.TLSCertFile, cfg.Hub.TLSKeyFile, cfg.Hub.TLSClientCAFile, cfg.Hub.InsecurePlaintext, logger)
	if err != nil {
		return err
	}
	if hup != nil {
		go func() {
			if certs == nil && clientCA == nil {
				for {
					select {
					case <-ctx.Done():
						return
					case <-hup:
						logger.Info("hub: SIGHUP received; the hub serves plaintext, there is no TLS certificate to reload")
					}
				}
			}
			for {
				select {
				case <-ctx.Done():
					return
				case <-hup:
					if certs != nil {
						logger.Info("hub: SIGHUP received, reloading the TLS certificate")
						_ = certs.Reload()
					}
					if clientCA != nil {
						logger.Info("hub: SIGHUP received, reloading the TLS client CA")
						_ = clientCA.Reload()
					}
				}
			}
		}()
	}

	maxConns := cfg.Hub.DBPoolConns()
	if maxConns < 1 || maxConns > math.MaxInt32 {
		return fmt.Errorf("hub: database pool size %d out of range (apply_workers %d)", maxConns, cfg.Hub.ApplyWorkers)
	}
	pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{
		MaxConns: int32(maxConns),
		Logger:   logger,
	})
	if err != nil {
		return fmt.Errorf("hub: open database: %w", err)
	}
	defer pool.Close()

	if err := db.Migrate(ctx, pool, "up"); err != nil {
		return fmt.Errorf("hub: %w", err)
	}
	if _, err := pool.Exec(ctx, insertNodeSQL, "hub", "hub", nil, "active"); err != nil {
		return fmt.Errorf("hub: ensure self node row: %w", err)
	}
	if bumped, err := hub.FenceFailover(ctx, pool); err != nil {
		return err
	} else if bumped {
		logger.Warn("hub: database is on a new WAL timeline (standby promoted); send cursors moved to a new epoch so spokes accept re-cut ranges")
	}
	if err := applyOnRowError(ctx, pool, cfg, logger); err != nil {
		return err
	}

	reg := prometheus.NewRegistry()
	clk := clock.Real{}
	tlsEnabled := tlsConf != nil
	var adminExtra http.Handler
	var consoleRT *consoleRuntime
	if cfg.Hub.Console.Enabled {
		consoleRT, err = buildConsole(ctx, cfg, pool, reg, logger, clk, tlsEnabled)
		if err != nil {
			return err
		}
		defer consoleRT.stop()
		if cfg.Hub.Console.Listen == "" {
			adminExtra = consoleRT.handler
		}
	}
	opts := hubOptionsFromConfig(cfg)
	opts.Pool = pool
	opts.Clock = clk
	opts.Logger = logger
	opts.Registry = reg
	opts.AdminExtra = adminExtra
	srv, err := hub.New(opts)
	if err != nil {
		return err
	}

	if ls == nil {
		pub, err := net.Listen("tcp", cfg.Hub.Listen)
		if err != nil {
			return fmt.Errorf("hub: listen %s: %w", cfg.Hub.Listen, err)
		}
		adm, err := net.Listen("tcp", cfg.Hub.AdminListen)
		if err != nil {
			_ = pub.Close()
			return fmt.Errorf("hub: listen admin %s: %w", cfg.Hub.AdminListen, err)
		}
		ls = &hubListeners{public: pub, admin: adm}
	}
	if ls.public == nil || ls.admin == nil {
		return errors.New("hub: public and admin listeners are required")
	}
	defer func() { _ = ls.public.Close() }()
	defer func() { _ = ls.admin.Close() }()

	janStop, err := startJanitor(ctx, pool, "hub", cfg.Hub.MaxOutboxAge, logger, reg)
	if err != nil {
		return fmt.Errorf("hub: %w", err)
	}
	defer janStop()

	var consoleStop func() error
	if consoleRT != nil && cfg.Hub.Console.Listen != "" {
		// mTLS (hub.tls_client_ca_file) is for agent node endpoints on the
		// public listener; the operator console listener keeps server TLS
		// without requiring agent client certificates.
		consoleTLS := tlsConf
		if certs != nil {
			consoleTLS = certs.Config()
		}
		stop, err := startConsoleListener(ctx, cfg.Hub.Console.Listen, srv.AdminGuard(consoleRT.handler), consoleTLS, logger)
		if err != nil {
			return fmt.Errorf("hub: console: %w", err)
		}
		consoleStop = stop
	}
	runErr := srv.Run(ctx, ls.public, ls.admin, tlsConf)
	if consoleStop != nil {
		if err := consoleStop(); err != nil && runErr == nil {
			runErr = fmt.Errorf("hub: console: %w", err)
		}
	}
	return runErr
}
