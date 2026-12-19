package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"time"

	"github.com/spf13/cobra"

	"hubsync/internal/admin"
	"hubsync/internal/db"
)

func newAdminRewindCmd() *cobra.Command {
	var node, to string
	var local bool
	cmd := &cobra.Command{
		Use:   "rewind",
		Short: "Move a cursor back so recent transactions are re-sent",
		Long: "Rewind a sync cursor so transactions started at or after --to are cut and sent again.\n\n" +
			"Exactly one of --node and --local is required; they are mutually exclusive.\n\n" +
			"--node N --to TS runs against the hub's database (database_url in the config) and " +
			"moves spoke N's send cursor on the hub back so the hub re-sends its changes to N.\n\n" +
			"--local --to TS runs against the command's own database, a spoke's database, and " +
			"moves that spoke's push cursor (hs_cursor peer 'hub') back so the spoke re-pushes " +
			"its changes to the hub.\n\n" +
			"Both modes cover only outbox data still retained. If the rewind would reach into " +
			"purged outbox partitions the cursor is placed at the oldest retained transaction, " +
			"a truncation warning is printed and the command exits 0; run admin backfill for " +
			"the older rows.\n\n" +
			"The rewind point uses hs_txn.started_at: for each channel the smallest commit_no " +
			"of a transaction with started_at >= --to sets the cursor acked_no to commit_no - 1 " +
			"when that is lower than the current acked_no, and all batches for that channel " +
			"from commit_no onward are deleted. Channels with no such transactions are " +
			"untouched. --to must be an RFC3339 timestamp (for example 2026-12-16T02:00:00Z) and " +
			"cannot be in the future. For --node the node status is unchanged.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := validateRewindFlags(node, local); err != nil {
				_, _ = fmt.Fprintln(cmd.ErrOrStderr(), fmt.Errorf("admin rewind: %w", err))
				os.Exit(2)
			}
			toTime, err := parseRewindTime(to)
			if err != nil {
				_, _ = fmt.Fprintln(cmd.ErrOrStderr(), fmt.Errorf("admin rewind: %w", err))
				os.Exit(2)
			}
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("admin rewind: %w", err)
			}
			ctx := cmd.Context()
			pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{})
			if err != nil {
				return fmt.Errorf("admin rewind: open database: %w", err)
			}
			defer pool.Close()

			var res admin.RewindResult
			if local {
				res, err = admin.RewindLocal(ctx, pool, toTime, currentOperator())
			} else {
				res, err = admin.Rewind(ctx, pool, node, toTime, currentOperator())
			}
			if err != nil {
				if rewindExitCode(err) == 2 {
					_, _ = fmt.Fprintln(cmd.ErrOrStderr(), fmt.Errorf("admin rewind: %w", err))
					os.Exit(2)
				}
				return fmt.Errorf("admin rewind: %w", err)
			}
			if err := writeRewindResult(cmd.OutOrStdout(), res); err != nil {
				return err
			}
			return writeRewindWarnings(cmd.ErrOrStderr(), res)
		},
	}
	cmd.Flags().StringVar(&node, "node", "", "spoke node id to rewind on the hub database")
	cmd.Flags().BoolVar(&local, "local", false, "rewind this spoke's own push cursor (run against the spoke database)")
	cmd.Flags().StringVar(&to, "to", "", "rewind target timestamp in RFC3339 (for example 2026-12-16T02:00:00Z)")
	return cmd
}

func validateRewindFlags(node string, local bool) error {
	switch {
	case local && node != "":
		return errors.New("--node and --local are mutually exclusive")
	case !local && node == "":
		return errors.New("one of --node or --local is required")
	default:
		return nil
	}
}

func parseRewindTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, errors.New("--to is required")
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("--to must be RFC3339 (for example 2026-12-16T02:00:00Z): %w", err)
	}
	return t.UTC(), nil
}

func writeRewindResult(w io.Writer, res admin.RewindResult) error {
	channels := make([]string, 0, len(res.Channels))
	for channel := range res.Channels {
		channels = append(channels, channel)
	}
	sort.Strings(channels)
	for _, channel := range channels {
		rc := res.Channels[channel]
		if _, err := fmt.Fprintf(w, "channel %s: acked_no %d -> %d\n", channel, rc.From, rc.To); err != nil {
			return fmt.Errorf("admin rewind: write output: %w", err)
		}
	}
	if _, err := fmt.Fprintf(w, "%d batches reset\n", res.BatchesReset); err != nil {
		return fmt.Errorf("admin rewind: write output: %w", err)
	}
	return nil
}

func writeRewindWarnings(w io.Writer, res admin.RewindResult) error {
	if !res.Truncated {
		return nil
	}
	channels := append([]string(nil), res.TruncatedChannels...)
	if len(channels) == 0 {
		for ch := range res.Channels {
			channels = append(channels, ch)
		}
	}
	sort.Strings(channels)
	for _, channel := range channels {
		var msg string
		if _, moved := res.Channels[channel]; moved {
			msg = fmt.Sprintf(
				"warning: channel %s: some rows to re-send were already purged; "+
					"the cursor was placed at the oldest retained transaction. "+
					"Run `hubsync admin backfill --table T` for the older rows.\n", channel)
		} else {
			msg = fmt.Sprintf(
				"warning: channel %s: outbox history for --to was already purged; "+
					"the cursor was left unchanged because no retained transaction exists. "+
					"Run `hubsync admin backfill --table T` for the older rows.\n", channel)
		}
		if _, err := io.WriteString(w, msg); err != nil {
			return fmt.Errorf("admin rewind: write warning: %w", err)
		}
	}
	return nil
}

func rewindExitCode(err error) int {
	switch {
	case err == nil:
		return 0
	case errors.Is(err, admin.ErrRewindForward),
		errors.Is(err, admin.ErrNodeNotFound),
		errors.Is(err, admin.ErrNotSpoke):
		return 2
	default:
		return 1
	}
}

func currentOperator() string {
	if user := os.Getenv("USER"); user != "" {
		return user
	}
	if user := os.Getenv("LOGNAME"); user != "" {
		return user
	}
	return "unknown"
}
