package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/config"
	"hubsync/internal/db"
)

const minStatusWatch = 500 * time.Millisecond

type statusFlags struct {
	json  bool
	watch time.Duration
}

// statusDeps are the seams of runStatus: the database read, TTY detection and
// the pause between redraws.
type statusDeps struct {
	fetch func(context.Context, *config.Config) (admin.StatusReport, error)
	isTTY func() bool
	sleep func(context.Context, time.Duration) error
}

func realStatusDeps() statusDeps {
	return statusDeps{
		fetch: fetchStatus,
		isTTY: stdoutIsTTY,
		sleep: clock.RealSleeper{}.Sleep,
	}
}

func stdoutIsTTY() bool {
	fi, err := os.Stdout.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

func fetchStatus(ctx context.Context, cfg *config.Config) (admin.StatusReport, error) {
	pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{MaxConns: 2, WithoutStage: true})
	if err != nil {
		return admin.StatusReport{}, fmt.Errorf("status: open database: %w", err)
	}
	defer pool.Close()
	return admin.Status(ctx, pool, admin.StatusOptions{
		Clock:      clock.Real{},
		LagTarget:  cfg.Hub.Console.LagTarget,
		CLIVersion: version,
	})
}

func newStatusCmd() *cobra.Command {
	var f statusFlags
	cmd := &cobra.Command{
		Use:   "status",
		Short: "One-screen fleet status read from the hub database",
		Long: `Show the hub and every spoke on one screen without the web console: hub
schema and config version, a table of spokes (state, lag, rows waiting in each
direction, last seen, agent version, last error) and totals. It reads the hub
database named by the hub config, so it works while the hub process is down.

Spoke states are the ones the web console shows (failing, schema behind,
blocked, disabled, needs load, loading, disconnected, slow link, behind,
in sync); both use the same code. The hub binary version is not stored in the
database, so the version printed is that of this hubsync binary.

--watch DURATION redraws the screen on that interval until interrupted. When
standard output is not a terminal, --watch prints one snapshot and exits.

--json writes one JSON object on one line; its keys are stable. format_version
is 1 and changes only when a key is removed or changes meaning; new keys may be
added. Keys: format_version, generated_at (RFC 3339 UTC), hub {cli_version,
schema_version, config_version}, spokes [ {id, zone, state, state_detail,
lag_seconds, waiting_to_spoke, waiting_to_hub (null: not reported), last_seen
(null: never), last_seen_seconds, agent_version, schema_version, last_error} ]
sorted worst state first, totals {spokes, by_state, waiting_to_spoke,
waiting_to_hub, max_lag_seconds}, health (healthy, degraded or critical) and
exit_code. Row values never appear; last_error has key values replaced by (?).

Exit codes: 0 healthy, 1 any spoke behind or disconnected, 2 any spoke failing or blocked.
Disabled spokes are deliberate and count as healthy. Needs load, loading, slow
link and schema behind count as behind.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("status: %w", err)
			}
			ctx := cmd.Context()
			if ctx == nil {
				ctx = context.Background()
			}
			// Ctrl-C ends --watch normally, with the last report's exit code.
			ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
			defer stop()
			code, err := runStatus(ctx, cfg, f, cmd.OutOrStdout(), realStatusDeps())
			if err != nil {
				return err
			}
			if code != 0 {
				os.Exit(code)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&f.json, "json", false, "write the report as one JSON object (stable keys, see --help)")
	cmd.Flags().DurationVar(&f.watch, "watch", 0, "redraw every DURATION (for example 2s) until interrupted; one snapshot without a terminal")
	return cmd
}

// runStatus prints the report and returns the exit code of the last one.
func runStatus(ctx context.Context, cfg *config.Config, f statusFlags, out io.Writer, deps statusDeps) (int, error) {
	if cfg.Role != config.RoleHub {
		return 0, fmt.Errorf("status: config role is %q, want %q", cfg.Role, config.RoleHub)
	}
	if f.watch != 0 && f.watch < minStatusWatch {
		return 0, initHint(fmt.Sprintf("--watch %s is too fast: the minimum is %s", f.watch, minStatusWatch),
			"use --watch 2s, or leave it out for a single snapshot")
	}
	watching := f.watch > 0 && !f.json && deps.isTTY != nil && deps.isTTY()
	if !watching {
		rep, err := deps.fetch(ctx, cfg)
		if err != nil {
			return 0, err
		}
		if err := writeStatus(out, rep, f.json); err != nil {
			return 0, err
		}
		return rep.Code(), nil
	}

	last := 0
	for {
		rep, err := deps.fetch(ctx, cfg)
		if err != nil {
			if ctx.Err() != nil {
				return last, nil
			}
			return last, err
		}
		last = rep.Code()
		if _, err := io.WriteString(out, "\x1b[H\x1b[2J"); err != nil {
			return last, fmt.Errorf("status: write screen: %w", err)
		}
		if err := writeStatus(out, rep, false); err != nil {
			return last, err
		}
		if _, err := fmt.Fprintf(out, "refreshing every %s, Ctrl-C to stop\n", f.watch); err != nil {
			return last, fmt.Errorf("status: write screen: %w", err)
		}
		if err := deps.sleep(ctx, f.watch); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return last, nil
			}
			return last, err
		}
	}
}

func writeStatus(out io.Writer, rep admin.StatusReport, asJSON bool) error {
	if asJSON {
		b, err := json.Marshal(rep)
		if err != nil {
			return fmt.Errorf("status: encode json: %w", err)
		}
		if _, err := fmt.Fprintf(out, "%s\n", b); err != nil {
			return fmt.Errorf("status: write report: %w", err)
		}
		return nil
	}
	return rep.WriteText(out)
}
