package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/spf13/cobra"

	"hubsync/internal/admin"
	"hubsync/internal/config"
	"hubsync/internal/db"
)

func newAdminCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "admin",
		Short: "Administrative commands",
	}
	cmd.AddCommand(
		newAdminMigrateCmd(),
		newAdminInitCmd(),
		newAdminNodeCmd(),
		newAdminCaptureCmd(),
		newAdminPlanCmd(), newAdminApplyCmd(),
		newAdminBatchCmd(), newAdminDeadletterCmd(), newAdminConflictsCmd(),
		newAdminBackfillCmd(),
		newAdminLWWCmd(),
		newAdminOwnershipCmd(), newAdminRewindCmd(),
		newAdminVerifyCmd(),
		newAdminSecurityCmd(),
		newAdminConsoleCmd(),
	)
	return cmd
}

func newAdminMigrateCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "migrate up|down|status",
		Short: "Run the embedded database migrations",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			target := args[0]
			switch target {
			case "up", "down", "status":
			default:
				return fmt.Errorf("admin migrate: unknown target %q (use up, down or status)", target)
			}
			ctx := context.Background()
			open := openAdminPool
			if target == "status" {
				open = openAdminReadOnlyPool
			}
			pool, err := open(ctx, cmd)
			if err != nil {
				return err
			}
			defer pool.Close()

			if target == "status" {
				v, err := db.MigrationVersion(ctx, pool)
				if err != nil {
					return err
				}
				_, err = fmt.Fprintln(cmd.OutOrStdout(), v)
				return err
			}
			if err := db.Migrate(ctx, pool, target); err != nil {
				return err
			}
			auditCLI(cmd, currentOperator(), "migrate."+target, "database")
			return nil
		},
	}
}

func newAdminNodeCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "node",
		Short: "Manage nodes",
	}
	cmd.AddCommand(newAdminNodeRegisterCmd(), newAdminNodeReloadCmd(), newAdminNodeTokenCmd())
	return cmd
}

func newAdminNodeRegisterCmd() *cobra.Command {
	var node, group, tokenFile string
	cmd := &cobra.Command{
		Use:   "register",
		Short: "Register a node and issue its token",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if node == "" {
				return errors.New("admin node register: --node is required")
			}
			if group == "" {
				return errors.New("admin node register: --group is required")
			}
			ctx := context.Background()
			pool, err := openAdminPool(ctx, cmd)
			if err != nil {
				return err
			}
			defer pool.Close()

			if tokenFile != "" {
				tok, err := readTokenFile(tokenFile)
				if err != nil {
					return err
				}
				if err := admin.RegisterNodeWithToken(ctx, pool, node, group, tok); err != nil {
					return err
				}
				auditCLI(cmd, currentOperator(), "node.register", node, "group", group)
				return nil
			}
			token, err := admin.RegisterNode(ctx, pool, node, group, rand.Reader)
			if err != nil {
				return err
			}
			if token != "" {
				if _, err := fmt.Fprintln(cmd.OutOrStdout(), token); err != nil {
					return err
				}
			}
			auditCLI(cmd, currentOperator(), "node.register", node, "group", group)
			return nil
		},
	}
	cmd.Flags().StringVar(&node, "node", "", "node id")
	cmd.Flags().StringVar(&group, "group", "", "node group: hub or store")
	cmd.Flags().StringVar(&tokenFile, "token-file", "", "register an existing token read from this file")
	return cmd
}

func readTokenFile(path string) (string, error) {
	b, err := os.ReadFile(path) //nolint:gosec // path comes from operator CLI flag (--token-file)
	if err != nil {
		return "", fmt.Errorf("admin: read token file %s: %w", path, err)
	}
	tok := strings.TrimRight(string(b), "\r\n\t ")
	if tok == "" {
		return "", fmt.Errorf("admin: token file %s is empty", path)
	}
	return tok, nil
}

func adminConfigPath(cmd *cobra.Command) string {
	var flag string
	if cmd != nil {
		if f := cmd.Root().PersistentFlags().Lookup("config"); f != nil {
			flag = f.Value.String()
		} else if f := cmd.Flags().Lookup("config"); f != nil {
			flag = f.Value.String()
		}
	}
	return configPath(flag, os.Getenv)
}

func openAdminPool(ctx context.Context, cmd *cobra.Command) (*pgxpool.Pool, error) {
	return openAdminPoolWithOptions(ctx, cmd, db.PoolOptions{})
}

// openAdminReadOnlyPool opens the admin pool without creating hs_stage, so
// commands that only read work on a read-only connection or role.
func openAdminReadOnlyPool(ctx context.Context, cmd *cobra.Command) (*pgxpool.Pool, error) {
	return openAdminPoolWithOptions(ctx, cmd, db.PoolOptions{WithoutStage: true})
}

func openAdminPoolWithOptions(ctx context.Context, cmd *cobra.Command, opts db.PoolOptions) (*pgxpool.Pool, error) {
	path := adminConfigPath(cmd)
	cfg, err := config.Load(path, os.Environ())
	if err != nil {
		return nil, fmt.Errorf("admin: load config %s: %w", path, err)
	}
	pool, err := db.NewPool(ctx, cfg.DatabaseURL, opts)
	if err != nil {
		return nil, fmt.Errorf("admin: open database: %w", err)
	}
	return pool, nil
}
