package main

import (
	"errors"
	"fmt"
	"io"

	"github.com/spf13/cobra"

	"hubsync/internal/admin"
	"hubsync/internal/db"
)

func newAdminBackfillCmd() *cobra.Command {
	var table, node string
	var chunkRows int
	var allowFutureTimestamps bool
	cmd := &cobra.Command{
		Use:   "backfill",
		Short: "Re-emit every current row of a table as I rows from this node",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := validateBackfillFlags(table, chunkRows); err != nil {
				return err
			}
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("admin backfill: %w", err)
			}
			ctx := cmd.Context()
			pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{})
			if err != nil {
				return fmt.Errorf("admin backfill: open database: %w", err)
			}
			defer pool.Close()
			res, err := admin.Backfill(ctx, pool, admin.BackfillOptions{
				Table:                 table,
				Node:                  node,
				ChunkRows:             chunkRows,
				MaxFutureSkew:         cfg.Hub.LWWMaxFutureSkew,
				AllowFutureTimestamps: allowFutureTimestamps,
			})
			if err != nil {
				return fmt.Errorf("admin backfill: %w", err)
			}
			if err := writeBackfillResult(cmd.OutOrStdout(), table, res); err != nil {
				return err
			}
			auditCLI(cmd, currentOperator(), "backfill", table, "rows", res.Rows, "chunks", res.Chunks)
			return nil
		},
	}
	cmd.Flags().StringVar(&table, "table", "", "schema-qualified table name (default schema public)")
	cmd.Flags().StringVar(&node, "node", "", "informational target node id")
	cmd.Flags().IntVar(&chunkRows, "chunk-rows", 5000, "rows per transaction")
	cmd.Flags().BoolVar(&allowFutureTimestamps, "allow-future-timestamps", false, "emit rows whose updated_at is beyond hub.lww_max_future_skew")
	return cmd
}

func validateBackfillFlags(table string, chunkRows int) error {
	if table == "" {
		return errors.New("admin backfill: --table is required")
	}
	if chunkRows <= 0 {
		return fmt.Errorf("admin backfill: --chunk-rows must be positive, got %d", chunkRows)
	}
	return nil
}

func writeBackfillResult(w io.Writer, table string, res admin.BackfillResult) error {
	if _, err := fmt.Fprintf(w, "backfilled %s: %d rows in %d chunks\n", table, res.Rows, res.Chunks); err != nil {
		return fmt.Errorf("admin backfill: write output: %w", err)
	}
	return nil
}
