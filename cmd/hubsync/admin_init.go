package main

import (
	"errors"
	"fmt"

	"github.com/spf13/cobra"

	"hubsync/internal/admin"
	"hubsync/internal/config"
	"hubsync/internal/db"
)

type initFlagValues struct {
	node         string
	group        string
	maxTxnRows   int64
	crossChannel string
}

func newAdminInitCmd() *cobra.Command {
	var f initFlagValues
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Create control objects, set database settings and register this node",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("admin init: %w", err)
			}
			opts, err := resolveInitOptions(cfg, f)
			if err != nil {
				return err
			}
			ctx := cmd.Context()
			pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{})
			if err != nil {
				return fmt.Errorf("admin init: open database: %w", err)
			}
			defer pool.Close()

			if err := db.Migrate(ctx, pool, "up"); err != nil {
				return fmt.Errorf("admin init: %w", err)
			}
			if err := admin.Init(ctx, pool, opts); err != nil {
				return fmt.Errorf("admin init: %w", err)
			}
			if _, err := fmt.Fprintf(cmd.OutOrStdout(),
				"initialised node %s (group %s)\n", opts.NodeID, opts.NodeGroup); err != nil {
				return err
			}
			auditCLI(cmd, currentOperator(), "init", opts.NodeID, "group", opts.NodeGroup)
			return nil
		},
	}
	cmd.Flags().StringVar(&f.node, "node", "", "node id (default: config node_id)")
	cmd.Flags().StringVar(&f.group, "group", "", "node group: hub or store (default: from config role)")
	cmd.Flags().Int64Var(&f.maxTxnRows, "max-txn-rows", 500000, "maximum captured rows per transaction")
	cmd.Flags().StringVar(&f.crossChannel, "cross-channel", "reject", "cross-channel policy: reject or split")
	return cmd
}

func resolveInitOptions(cfg *config.Config, f initFlagValues) (admin.InitOptions, error) {
	opts := admin.InitOptions{
		NodeID:       f.node,
		NodeGroup:    f.group,
		MaxTxnRows:   f.maxTxnRows,
		CrossChannel: f.crossChannel,
	}
	if cfg != nil {
		if opts.NodeID == "" {
			opts.NodeID = cfg.NodeID
		}
		if opts.NodeGroup == "" {
			switch cfg.Role {
			case config.RoleHub:
				opts.NodeGroup = "hub"
			case config.RoleAgent:
				opts.NodeGroup = "store"
			}
		}
	}
	if opts.NodeID == "" {
		return admin.InitOptions{}, errors.New("admin init: --node or config node_id is required")
	}
	if opts.NodeGroup == "" {
		return admin.InitOptions{}, errors.New("admin init: --group or config role is required")
	}
	return opts, nil
}
