package main

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/spf13/cobra"

	"hubsync/internal/admin"
	"hubsync/internal/config"
	"hubsync/internal/db"
)

func newAdminOwnershipCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "ownership",
		Short: "Check write privileges against table ownership routes",
	}
	cmd.AddCommand(newAdminOwnershipCheckCmd())
	return cmd
}

func newAdminOwnershipCheckCmd() *cobra.Command {
	var group string
	var roles []string
	cmd := &cobra.Command{
		Use:   "check",
		Short: "List tables where routes and database privileges disagree",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("admin ownership check: %w", err)
			}
			opts, err := resolveOwnershipOptions(cfg, group, roles)
			if err != nil {
				return fmt.Errorf("admin ownership check: %w", err)
			}
			ctx := cmd.Context()
			pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{WithoutStage: true})
			if err != nil {
				return fmt.Errorf("admin ownership check: open database: %w", err)
			}
			defer pool.Close()

			issues, err := admin.OwnershipCheck(ctx, pool, opts)
			if err != nil {
				return fmt.Errorf("admin ownership check: %w", err)
			}
			if err := writeOwnershipIssues(cmd.OutOrStdout(), issues); err != nil {
				return err
			}
			if ownershipExitCode(issues) == 3 {
				os.Exit(3)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&group, "group", "", "node group of the database being checked: hub or store (default: from config role)")
	cmd.Flags().StringArrayVar(&roles, "role", nil, "application role to check; repeat for more (default: all non-superuser user roles except hubsync, the current user and predefined pg_* roles)")
	return cmd
}

func resolveOwnershipOptions(cfg *config.Config, group string, roles []string) (admin.OwnershipOptions, error) {
	opts := admin.OwnershipOptions{NodeGroup: group, AppRoles: roles}
	if opts.NodeGroup == "" && cfg != nil {
		switch cfg.Role {
		case config.RoleHub:
			opts.NodeGroup = "hub"
		case config.RoleAgent:
			opts.NodeGroup = "store"
		}
	}
	if opts.NodeGroup == "" {
		return admin.OwnershipOptions{}, errors.New("--group or config role is required")
	}
	if opts.NodeGroup != "hub" && opts.NodeGroup != "store" {
		return admin.OwnershipOptions{}, fmt.Errorf("invalid --group %q (use hub or store)", opts.NodeGroup)
	}
	return opts, nil
}

func formatOwnershipIssue(issue admin.OwnershipIssue) string {
	switch issue.Kind {
	case admin.OwnershipKindOwnerNotHubsync:
		return fmt.Sprintf("%s: %s: %s", issue.Table, issue.Kind, issue.Role)
	case admin.OwnershipKindNoRoute:
		if issue.Detail != "" {
			return fmt.Sprintf("%s: %s: %s", issue.Table, issue.Kind, issue.Detail)
		}
		return fmt.Sprintf("%s: %s", issue.Table, issue.Kind)
	default:
		return fmt.Sprintf("%s: %s: %s has %s", issue.Table, issue.Kind, issue.Role, issue.Privilege)
	}
}

func writeOwnershipIssues(w io.Writer, issues []admin.OwnershipIssue) error {
	for _, issue := range issues {
		if _, err := fmt.Fprintln(w, formatOwnershipIssue(issue)); err != nil {
			return fmt.Errorf("admin ownership check: write output: %w", err)
		}
	}
	return nil
}

func ownershipExitCode(issues []admin.OwnershipIssue) int {
	for _, issue := range issues {
		if issue.Kind != admin.OwnershipKindNoRoute {
			return 3
		}
	}
	return 0
}
