package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"

	"hubsync/internal/admin"
	"hubsync/internal/db"
	"hubsync/internal/logging"
)

func newAdminBatchCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "batch",
		Short: "Inspect and resolve failed batches",
	}
	cmd.AddCommand(
		newAdminBatchListCmd(),
		newAdminBatchRetryCmd(),
		newAdminBatchSkipCmd(),
	)
	return cmd
}

func newAdminBatchListCmd() *cobra.Command {
	var status, peer, channel string
	var limit int
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List batches, newest first",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ops, closeFn, err := openAdminBatchOpsReadOnly(cmd)
			if err != nil {
				return fmt.Errorf("admin batch list: %w", err)
			}
			defer closeFn()
			rows, err := ops.List(cmd.Context(), admin.BatchFilter{
				Status: status, Peer: peer, Channel: channel, Limit: limit,
			})
			if err != nil {
				return fmt.Errorf("admin batch list: %w", err)
			}
			return formatBatchList(cmd.OutOrStdout(), rows)
		},
	}
	cmd.Flags().StringVar(&status, "status", "", "filter by status (ready, sent, acked, failed)")
	cmd.Flags().StringVar(&peer, "peer", "", "filter by peer node id")
	cmd.Flags().StringVar(&channel, "channel", "", "filter by channel")
	cmd.Flags().IntVar(&limit, "limit", 50, "maximum rows to print")
	return cmd
}

func newAdminBatchRetryCmd() *cobra.Command {
	var byFlag string
	cmd := &cobra.Command{
		Use:   "retry BATCH_ID",
		Short: "Clear a failed batch and let the sender retry it",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := uuid.Parse(args[0])
			if err != nil {
				return fmt.Errorf("admin batch retry: invalid batch id %q: %w", args[0], err)
			}
			by := resolveBatchBy(byFlag, os.Getenv)
			ops, closeFn, err := openAdminBatchOps(cmd)
			if err != nil {
				return fmt.Errorf("admin batch retry: %w", err)
			}
			defer closeFn()
			if err := ops.Retry(cmd.Context(), id, by); err != nil {
				return fmt.Errorf("admin batch retry: %w", err)
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "batch %s set to ready for retry\n", id)
			return err
		},
	}
	cmd.Flags().StringVar(&byFlag, "by", "", "operator identity (default $USER)")
	return cmd
}

func newAdminBatchSkipCmd() *cobra.Command {
	var confirm bool
	var byFlag string
	cmd := &cobra.Command{
		Use:   "skip BATCH_ID",
		Short: "Mark a failed batch acked and advance the cursor (loses its data)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := uuid.Parse(args[0])
			if err != nil {
				return fmt.Errorf("admin batch skip: invalid batch id %q: %w", args[0], err)
			}
			if code := batchSkipExitCode(confirm); code != 0 {
				if err := writeBatchSkipPreview(cmd.OutOrStdout(), id); err != nil {
					return err
				}
				os.Exit(code)
			}
			by := resolveBatchBy(byFlag, os.Getenv)
			ops, closeFn, err := openAdminBatchOps(cmd)
			if err != nil {
				return fmt.Errorf("admin batch skip: %w", err)
			}
			defer closeFn()
			if err := ops.Skip(cmd.Context(), id, by); err != nil {
				return fmt.Errorf("admin batch skip: %w", err)
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "batch %s skipped (acked), cursor advanced\n", id)
			return err
		},
	}
	cmd.Flags().BoolVar(&confirm, "confirm", false, "confirm skipping the batch and losing its data")
	cmd.Flags().StringVar(&byFlag, "by", "", "operator identity (default $USER)")
	return cmd
}

func batchSkipExitCode(confirm bool) int {
	if confirm {
		return 0
	}
	return 2
}

func writeBatchSkipPreview(w io.Writer, id uuid.UUID) error {
	_, err := fmt.Fprintf(w, "admin batch skip %s: would mark the batch acked, advance the cursor and lose its data; re-run with --confirm\n", id)
	return err
}

func resolveBatchBy(flag string, getenv func(string) string) string {
	if flag != "" {
		return flag
	}
	if v := getenv("USER"); v != "" {
		return v
	}
	return "unknown"
}

func newAdminDeadletterCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "deadletter",
		Short: "Inspect dead-lettered transactions",
	}
	cmd.AddCommand(
		newAdminDeadletterListCmd(),
		newAdminDeadletterShowCmd(),
		newAdminDeadletterReplayCmd(),
		newAdminDeadletterDiscardCmd(),
	)
	return cmd
}

func newAdminDeadletterListCmd() *cobra.Command {
	var limit int
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List dead-lettered transactions, newest first",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ops, closeFn, err := openAdminBatchOpsReadOnly(cmd)
			if err != nil {
				return fmt.Errorf("admin deadletter list: %w", err)
			}
			defer closeFn()
			rows, err := admin.List(cmd.Context(), ops.Pool, limit)
			if err != nil {
				return fmt.Errorf("admin deadletter list: %w", err)
			}
			return formatDeadLetterList(cmd.OutOrStdout(), rows)
		},
	}
	cmd.Flags().IntVar(&limit, "limit", 50, "maximum rows to print")
	return cmd
}

func newAdminDeadletterShowCmd() *cobra.Command {
	var showRows bool
	cmd := &cobra.Command{
		Use:   "show DEAD_LETTER_ID",
		Short: "Show one dead-lettered transaction (keys and error only unless --rows)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil {
				return fmt.Errorf("admin deadletter show: invalid id %q: %w", args[0], err)
			}
			ops, closeFn, err := openAdminBatchOpsReadOnly(cmd)
			if err != nil {
				return fmt.Errorf("admin deadletter show: %w", err)
			}
			defer closeFn()
			row, err := admin.Get(cmd.Context(), ops.Pool, id)
			if err != nil {
				return fmt.Errorf("admin deadletter show: %w", err)
			}
			return formatDeadLetterShow(cmd.OutOrStdout(), cmd.ErrOrStderr(), row, showRows)
		},
	}
	cmd.Flags().BoolVar(&showRows, "rows", false, "also print the stored rows JSON (may contain business data)")
	return cmd
}

func newAdminDeadletterReplayCmd() *cobra.Command {
	var byFlag string
	cmd := &cobra.Command{
		Use:   "replay DEAD_LETTER_ID",
		Short: "Re-apply a stored dead-lettered transaction through the normal apply path",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil {
				return fmt.Errorf("admin deadletter replay: invalid id %q: %w", args[0], err)
			}
			by := resolveBatchBy(byFlag, os.Getenv)
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("admin deadletter replay: %w", err)
			}
			ops, closeFn, err := openAdminBatchOps(cmd)
			if err != nil {
				return fmt.Errorf("admin deadletter replay: %w", err)
			}
			defer closeFn()
			if err := admin.ReplayDeadLetterWithSkew(cmd.Context(), ops.Pool, id, by, ops.Clock, cfg.Hub.LWWMaxFutureSkew); err != nil {
				return fmt.Errorf("admin deadletter replay: %w", err)
			}
			auditCLI(cmd, by, "deadletter.replay", strconv.FormatInt(id, 10))
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "dead letter %d replayed\n", id)
			return err
		},
	}
	cmd.Flags().StringVar(&byFlag, "by", "", "operator identity (default $USER)")
	return cmd
}

func newAdminDeadletterDiscardCmd() *cobra.Command {
	var byFlag string
	cmd := &cobra.Command{
		Use:   "discard DEAD_LETTER_ID",
		Short: "Mark a dead-lettered transaction discarded and record who did it",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil {
				return fmt.Errorf("admin deadletter discard: invalid id %q: %w", args[0], err)
			}
			by := resolveBatchBy(byFlag, os.Getenv)
			ops, closeFn, err := openAdminBatchOps(cmd)
			if err != nil {
				return fmt.Errorf("admin deadletter discard: %w", err)
			}
			defer closeFn()
			if err := admin.DiscardDeadLetter(cmd.Context(), ops.Pool, id, by, ops.Clock); err != nil {
				return fmt.Errorf("admin deadletter discard: %w", err)
			}
			auditCLI(cmd, by, "deadletter.discard", strconv.FormatInt(id, 10))
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "dead letter %d discarded\n", id)
			return err
		},
	}
	cmd.Flags().StringVar(&byFlag, "by", "", "operator identity (default $USER)")
	return cmd
}

func openAdminBatchOps(cmd *cobra.Command) (*admin.BatchOps, func(), error) {
	return openAdminBatchOpsWithOptions(cmd, db.PoolOptions{})
}

func openAdminBatchOpsReadOnly(cmd *cobra.Command) (*admin.BatchOps, func(), error) {
	return openAdminBatchOpsWithOptions(cmd, db.PoolOptions{WithoutStage: true})
}

func openAdminBatchOpsWithOptions(cmd *cobra.Command, opts db.PoolOptions) (*admin.BatchOps, func(), error) {
	cfg, err := loadConfig(cmd)
	if err != nil {
		return nil, nil, err
	}
	logger, err := logging.New(cmd.ErrOrStderr(), cfg.Log.Level, cfg.Log.Format)
	if err != nil {
		return nil, nil, err
	}
	pool, err := db.NewPool(cmd.Context(), cfg.DatabaseURL, opts)
	if err != nil {
		return nil, nil, fmt.Errorf("open database: %w", err)
	}
	ops := admin.NewBatchOps(pool, admin.WithBatchLogger(logger))
	return ops, pool.Close, nil
}

func formatBatchList(w io.Writer, rows []admin.BatchRow) error {
	for _, b := range rows {
		acked := "-"
		if b.AckedAt != nil {
			acked = b.AckedAt.UTC().Format(time.RFC3339)
		}
		lastErr := "-"
		if b.LastError != nil && *b.LastError != "" {
			lastErr = truncateRunes(*b.LastError, 120)
		}
		if _, err := fmt.Fprintf(w, "%s %s %s %d %d %d %d %s %d %s %s %s\n",
			b.ID, b.Peer, b.Channel, b.FromNo, b.ToNo, b.TxnCount, b.RowCount,
			b.Status, b.Attempts, b.CreatedAt.UTC().Format(time.RFC3339), acked, lastErr,
		); err != nil {
			return fmt.Errorf("admin batch list: write output: %w", err)
		}
	}
	return nil
}

func formatDeadLetterList(w io.Writer, rows []admin.DeadLetterRow) error {
	for _, d := range rows {
		if err := writeDeadLetterSummary(w, d); err != nil {
			return err
		}
	}
	return nil
}

func writeDeadLetterSummary(w io.Writer, d admin.DeadLetterRow) error {
	peer := d.Peer
	if peer == "" {
		peer = "-"
	}
	channel := d.Channel
	if channel == "" {
		channel = "-"
	}
	tables := "-"
	if len(d.Tables) > 0 {
		tables = strings.Join(d.Tables, ",")
	}
	msg := "-"
	if d.Error != "" {
		msg = truncateRunes(d.Error, 120)
	}
	status := d.Status
	if status == "" {
		status = admin.DeadLetterPending
	}
	if _, err := fmt.Fprintf(w, "%d %s %s %s %s %d %d %s %s %s\n",
		d.ID, d.At.UTC().Format(time.RFC3339), d.BatchID, peer, channel,
		d.CommitNo, d.RowCount, tables, msg, status,
	); err != nil {
		return fmt.Errorf("write dead letter: %w", err)
	}
	return nil
}

type deadRowView struct {
	T  string          `json:"t"`
	Op string          `json:"op"`
	PK json.RawMessage `json:"pk"`
}

func formatDeadLetterShow(w, errW io.Writer, d admin.DeadLetterRow, showRows bool) error {
	if err := writeDeadLetterSummary(w, d); err != nil {
		return err
	}
	if showRows {
		if _, err := fmt.Fprintln(errW, "warning: rows may contain business data"); err != nil {
			return err
		}
		_, err := fmt.Fprintln(w, string(d.Rows))
		return err
	}
	var rows []deadRowView
	if err := json.Unmarshal(d.Rows, &rows); err != nil {
		return fmt.Errorf("admin deadletter show: parse rows: %w", err)
	}
	for _, r := range rows {
		if _, err := fmt.Fprintf(w, "%s %s %s\n", r.T, r.Op, string(r.PK)); err != nil {
			return fmt.Errorf("write dead letter row: %w", err)
		}
	}
	return nil
}

func truncateRunes(s string, n int) string {
	runes := []rune(s)
	if len(runes) <= n {
		return s
	}
	return string(runes[:n])
}
