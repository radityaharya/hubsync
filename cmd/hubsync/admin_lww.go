package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/spf13/cobra"

	"hubsync/internal/admin"
	"hubsync/internal/db"
)

func newAdminLWWCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "lww",
		Short: "Last-write-wins maintenance",
	}
	cmd.AddCommand(newAdminLWWPurgeTombstonesCmd())
	return cmd
}

func newAdminLWWPurgeTombstonesCmd() *cobra.Command {
	var olderThan time.Duration
	var confirm bool
	var byFlag string
	cmd := &cobra.Command{
		Use:   "purge-tombstones",
		Short: "Hard-delete old LWW tombstones once every peer has acked their deletion",
		Long: `Hard-delete rows of LWW tables whose deleted_at is older than --older-than,
only when every store peer that still expects incremental delivery has passed
the hub commit that carried the deletion. Active peers always count; disabled
and blocked peers count only while within hub.max_outbox_age of their last_seen
(or created_at); needs_load and loading peers take a fresh snapshot instead.
Rows whose deletion commit cannot be proven from retained outbox history, or
whose commit is still ahead of a counted peer, are refused and reported. Dry
run by default; pass --confirm to delete.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if olderThan <= 0 {
				return errors.New("admin lww purge-tombstones: --older-than is required and must be positive")
			}
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("admin lww purge-tombstones: %w", err)
			}
			ctx := cmd.Context()
			pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{WithoutStage: !confirm})
			if err != nil {
				return fmt.Errorf("admin lww purge-tombstones: open database: %w", err)
			}
			defer pool.Close()
			by := resolveBatchBy(byFlag, os.Getenv)
			res, err := admin.PurgeTombstones(ctx, pool, admin.PurgeTombstonesOptions{
				OlderThan:    olderThan,
				Confirm:      confirm,
				By:           by,
				MaxOutboxAge: cfg.Hub.MaxOutboxAge,
			})
			if err != nil {
				return fmt.Errorf("admin lww purge-tombstones: %w", err)
			}
			if confirm {
				auditCLI(cmd, by, "lww.purge_tombstones", "hub", "older_than", olderThan.String(), "deleted", res.Deleted, "refused", res.Refused)
			}
			return writePurgeTombstonesResult(cmd.OutOrStdout(), res, confirm)
		},
	}
	cmd.Flags().DurationVar(&olderThan, "older-than", 0, "minimum tombstone age (for example 720h); required")
	cmd.Flags().BoolVar(&confirm, "confirm", false, "actually hard-delete the proven tombstones (default is dry run)")
	cmd.Flags().StringVar(&byFlag, "by", "", "operator identity (default $USER)")
	return cmd
}

func writePurgeTombstonesResult(w io.Writer, res admin.PurgeTombstonesResult, confirm bool) error {
	if w == nil {
		w = io.Discard
	}
	if confirm {
		if _, err := fmt.Fprintf(w, "purged %d tombstone(s) (scanned %d, refused %d)\n",
			res.Deleted, res.Scanned, res.Refused); err != nil {
			return fmt.Errorf("admin lww purge-tombstones: write output: %w", err)
		}
	} else {
		if _, err := fmt.Fprintf(w, "dry run: would purge %d tombstone(s) (scanned %d, refused %d); re-run with --confirm\n",
			res.WouldDelete, res.Scanned, res.Refused); err != nil {
			return fmt.Errorf("admin lww purge-tombstones: write output: %w", err)
		}
	}
	for _, reason := range admin.SortedTombstoneRefusalReasons(res.Refusals) {
		if _, err := fmt.Fprintf(w, "refused %s: %d\n", reason, res.Refusals[reason]); err != nil {
			return fmt.Errorf("admin lww purge-tombstones: write output: %w", err)
		}
	}
	return nil
}
