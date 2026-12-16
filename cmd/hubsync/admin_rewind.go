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
	cmd := &cobra.Command{
		Use:   "rewind",
		Short: "Move a spoke's cursor back on the hub so recent transactions are re-sent",
		Long: "Move a spoke's cursor back on the hub so transactions started at or after --to are re-cut and re-sent.\n\n" +
			"The rewind point uses hs_txn.started_at: for each channel the smallest commit_no " +
			"of a transaction with started_at >= --to sets the cursor acked_no to commit_no - 1 " +
			"when that is lower than the current acked_no, and all batches for that peer and " +
			"channel with to_no >= commit_no are deleted. Channels with no such transactions are " +
			"untouched. --to must be an RFC3339 timestamp (for example 2026-12-16T02:00:00Z) and " +
			"cannot be in the future. The node status is unchanged.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if node == "" {
				_, _ = fmt.Fprintln(cmd.ErrOrStderr(), "admin rewind: --node is required")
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

			res, err := admin.Rewind(ctx, pool, node, toTime, currentOperator())
			if err != nil {
				if rewindExitCode(err) == 2 {
					_, _ = fmt.Fprintln(cmd.ErrOrStderr(), fmt.Errorf("admin rewind: %w", err))
					os.Exit(2)
				}
				return fmt.Errorf("admin rewind: %w", err)
			}
			return writeRewindResult(cmd.OutOrStdout(), res)
		},
	}
	cmd.Flags().StringVar(&node, "node", "", "spoke node id to rewind")
	cmd.Flags().StringVar(&to, "to", "", "rewind target timestamp in RFC3339 (for example 2026-12-16T02:00:00Z)")
	return cmd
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

func rewindExitCode(err error) int {
	switch {
	case err == nil:
		return 0
	case errors.Is(err, admin.ErrRewindForward), errors.Is(err, admin.ErrNodeNotFound):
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
