package main

import (
	"errors"
	"fmt"
	"io"

	"github.com/spf13/cobra"

	"hubsync/internal/admin"
	"hubsync/internal/db"
)

func newAdminNodeReloadCmd() *cobra.Command {
	var node string
	var skipOutboxDrain bool
	cmd := &cobra.Command{
		Use:   "reload",
		Short: "Set a node to needs_load so the next hello starts an initial load",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := validateReloadNodeFlags(node); err != nil {
				return err
			}
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("admin node reload: %w", err)
			}
			ctx := cmd.Context()
			pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{})
			if err != nil {
				return fmt.Errorf("admin node reload: open database: %w", err)
			}
			defer pool.Close()
			if err := admin.ReloadNodeWithOptions(ctx, pool, node, admin.ReloadOptions{
				SkipOutboxDrain: skipOutboxDrain,
			}); err != nil {
				return fmt.Errorf("admin node reload: %w", err)
			}
			if err := writeReloadNodeResult(cmd.OutOrStdout(), node); err != nil {
				return err
			}
			auditCLI(cmd, currentOperator(), "node.reload", node)
			return nil
		},
	}
	cmd.Flags().StringVar(&node, "node", "", "node id")
	cmd.Flags().BoolVar(&skipOutboxDrain, "skip-outbox-drain", false, "load without draining the node's local outbox (for a stuck failed batch)")
	return cmd
}

func validateReloadNodeFlags(node string) error {
	if node == "" {
		return errors.New("admin node reload: --node is required")
	}
	return nil
}

func writeReloadNodeResult(w io.Writer, node string) error {
	if _, err := fmt.Fprintf(w, "node %s set to needs_load\n", node); err != nil {
		return fmt.Errorf("admin node reload: write output: %w", err)
	}
	return nil
}
