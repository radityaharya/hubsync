package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"

	"github.com/spf13/cobra"

	"hubsync/internal/admin"
)

func newAdminConflictsCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "conflicts",
		Short: "Inspect and resolve LWW conflicts",
	}
	cmd.AddCommand(
		newAdminConflictsListCmd(),
		newAdminConflictsShowCmd(),
		newAdminConflictsAcceptCmd(),
	)
	return cmd
}

func newAdminConflictsListCmd() *cobra.Command {
	var limit int
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List LWW conflicts, newest first",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ops, closeFn, err := openAdminBatchOpsReadOnly(cmd)
			if err != nil {
				return fmt.Errorf("admin conflicts list: %w", err)
			}
			defer closeFn()
			rows, err := admin.ListConflicts(cmd.Context(), ops.Pool, limit)
			if err != nil {
				return fmt.Errorf("admin conflicts list: %w", err)
			}
			return formatConflictList(cmd.OutOrStdout(), rows)
		},
	}
	cmd.Flags().IntVar(&limit, "limit", 50, "maximum rows to print")
	return cmd
}

func newAdminConflictsShowCmd() *cobra.Command {
	var showRows bool
	cmd := &cobra.Command{
		Use:   "show CONFLICT_ID",
		Short: "Show one LWW conflict (versions and decision; --rows prints row JSON)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil {
				return fmt.Errorf("admin conflicts show: invalid id %q: %w", args[0], err)
			}
			ops, closeFn, err := openAdminBatchOpsReadOnly(cmd)
			if err != nil {
				return fmt.Errorf("admin conflicts show: %w", err)
			}
			defer closeFn()
			row, err := admin.GetConflict(cmd.Context(), ops.Pool, id)
			if err != nil {
				return fmt.Errorf("admin conflicts show: %w", err)
			}
			return formatConflictShow(cmd.OutOrStdout(), cmd.ErrOrStderr(), row, showRows)
		},
	}
	cmd.Flags().BoolVar(&showRows, "rows", false, "also print local_row and incoming JSON (may contain business data)")
	return cmd
}

func newAdminConflictsAcceptCmd() *cobra.Command {
	var byFlag string
	cmd := &cobra.Command{
		Use:   "accept CONFLICT_ID",
		Short: "Accept the losing incoming row by re-emitting it with a fresh version",
		Long: `Re-emit the losing incoming row of a local_won conflict with a fresh
last-write-wins version stamped by this node, so it wins everywhere, and
record the operator who accepted it.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil {
				return fmt.Errorf("admin conflicts accept: invalid id %q: %w", args[0], err)
			}
			by := resolveBatchBy(byFlag, os.Getenv)
			ops, closeFn, err := openAdminBatchOps(cmd)
			if err != nil {
				return fmt.Errorf("admin conflicts accept: %w", err)
			}
			defer closeFn()
			if err := admin.AcceptConflict(cmd.Context(), ops.Pool, id, by, ops.Clock); err != nil {
				return fmt.Errorf("admin conflicts accept: %w", err)
			}
			auditCLI(cmd, by, "conflict.accept", strconv.FormatInt(id, 10))
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "conflict %d accepted and re-emitted\n", id)
			return err
		},
	}
	cmd.Flags().StringVar(&byFlag, "by", "", "operator identity (default $USER)")
	return cmd
}

func conflictResolution(c admin.ConflictRow) string {
	if c.Resolution != nil {
		if c.ResolvedBy != nil && *c.ResolvedBy != "" {
			return *c.Resolution + " by " + *c.ResolvedBy
		}
		return *c.Resolution
	}
	return "pending"
}

func formatConflictList(w io.Writer, rows []admin.ConflictRow) error {
	if w == nil {
		w = io.Discard
	}
	for _, c := range rows {
		if _, err := fmt.Fprintf(w, "%d %s %s %s %s %s %s\n",
			c.ID, c.At.UTC().Format(time.RFC3339), c.TableName, string(c.PK),
			c.Origin, c.Decision, conflictResolution(c)); err != nil {
			return fmt.Errorf("admin conflicts list: write output: %w", err)
		}
	}
	return nil
}

func conflictVersionSummary(raw json.RawMessage) string {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return "-"
	}
	var at, by string
	if v, ok := obj["updated_at"]; ok {
		_ = json.Unmarshal(v, &at)
	}
	if v, ok := obj["updated_by"]; ok {
		_ = json.Unmarshal(v, &by)
	}
	if at == "" && by == "" {
		return "-"
	}
	return fmt.Sprintf("updated_at=%s updated_by=%s", at, by)
}

func formatConflictShow(w, errW io.Writer, c admin.ConflictRow, showRows bool) error {
	if w == nil {
		w = io.Discard
	}
	if _, err := fmt.Fprintf(w, "%d %s %s %s %s %s %s\n",
		c.ID, c.At.UTC().Format(time.RFC3339), c.TableName, string(c.PK),
		c.Origin, c.Decision, conflictResolution(c)); err != nil {
		return fmt.Errorf("admin conflicts show: write output: %w", err)
	}
	if _, err := fmt.Fprintf(w, "local:    %s\nincoming: %s\n",
		conflictVersionSummary(c.LocalRow), conflictVersionSummary(c.Incoming)); err != nil {
		return fmt.Errorf("admin conflicts show: write output: %w", err)
	}
	if !showRows {
		return nil
	}
	if errW != nil {
		if _, err := fmt.Fprintln(errW, "warning: rows may contain business data"); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(w, "local_row: %s\nincoming_row: %s\n", string(c.LocalRow), string(c.Incoming)); err != nil {
		return fmt.Errorf("admin conflicts show: write output: %w", err)
	}
	return nil
}
