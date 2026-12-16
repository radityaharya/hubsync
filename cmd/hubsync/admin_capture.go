package main

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/spf13/cobra"

	"hubsync/internal/admin"
	"hubsync/internal/db"
	sqlfs "hubsync/sql"
)

var adminCaptureTableNamesSQL = sqlfs.Must("admin_capture_table_names.sql")

func newAdminCaptureCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "capture",
		Short: "Install, verify and remove capture triggers",
	}
	cmd.AddCommand(
		newAdminCaptureInstallCmd(),
		newAdminCaptureVerifyCmd(),
		newAdminCaptureRemoveCmd(),
	)
	return cmd
}

func newAdminCaptureInstallCmd() *cobra.Command {
	var table string
	var all bool
	cmd := &cobra.Command{
		Use:   "install",
		Short: "Install capture triggers for a registered table or all registered tables",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := validateCaptureInstallFlags(table, all); err != nil {
				return err
			}
			ctx := cmd.Context()
			pool, err := openCapturePool(ctx, cmd, "install")
			if err != nil {
				return err
			}
			defer pool.Close()
			inst := admin.NewCaptureInstaller(pool)
			return runCaptureInstall(ctx, cmd.OutOrStdout(), inst, func(listCtx context.Context) ([]string, error) {
				return listCaptureTables(listCtx, pool)
			}, table, all)
		},
	}
	cmd.Flags().StringVar(&table, "table", "", "schema-qualified table name (default schema public)")
	cmd.Flags().BoolVar(&all, "all", false, "install capture on every table in hs_table")
	return cmd
}

func newAdminCaptureVerifyCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "verify",
		Short: "Compare installed capture triggers with hs_table and the catalog",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			pool, err := openCapturePool(ctx, cmd, "verify")
			if err != nil {
				return err
			}
			defer pool.Close()
			return runCaptureVerify(ctx, cmd.OutOrStdout(), admin.NewCaptureInstaller(pool))
		},
	}
}

func newAdminCaptureRemoveCmd() *cobra.Command {
	var table string
	cmd := &cobra.Command{
		Use:   "remove",
		Short: "Drop capture triggers and generated functions for a registered table",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := validateCaptureRemoveTable(table); err != nil {
				return err
			}
			ctx := cmd.Context()
			pool, err := openCapturePool(ctx, cmd, "remove")
			if err != nil {
				return err
			}
			defer pool.Close()
			return runCaptureRemove(ctx, admin.NewCaptureInstaller(pool), table)
		},
	}
	cmd.Flags().StringVar(&table, "table", "", "schema-qualified table name (default schema public)")
	return cmd
}

func openCapturePool(ctx context.Context, cmd *cobra.Command, verb string) (*pgxpool.Pool, error) {
	cfg, err := loadConfig(cmd)
	if err != nil {
		return nil, fmt.Errorf("admin capture %s: %w", verb, err)
	}
	pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{})
	if err != nil {
		return nil, fmt.Errorf("admin capture %s: open database: %w", verb, err)
	}
	return pool, nil
}

func listCaptureTables(ctx context.Context, pool *pgxpool.Pool) ([]string, error) {
	rows, err := pool.Query(ctx, adminCaptureTableNamesSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return names, nil
}

func validateCaptureInstallFlags(table string, all bool) error {
	switch {
	case all && table != "":
		return errors.New("admin capture install: use either --table or --all, not both")
	case !all && table == "":
		return errors.New("admin capture install: --table or --all is required")
	default:
		return nil
	}
}

func validateCaptureRemoveTable(table string) error {
	if table == "" {
		return errors.New("admin capture remove: --table is required")
	}
	return nil
}

// runCaptureInstall installs capture on one table or on every registered
// table and prints one "rewrote capture: <table>" line per table whose
// functions and triggers it (re)wrote. Install is idempotent (CREATE OR REPLACE
// FUNCTION, DROP then CREATE TRIGGER), so running it again is safe; --all is how
// operators refresh generated function bodies after a release (capture verify
// does not compare function bodies).
func runCaptureInstall(
	ctx context.Context,
	out io.Writer,
	inst admin.CaptureInstaller,
	list func(context.Context) ([]string, error),
	table string,
	all bool,
) error {
	if err := validateCaptureInstallFlags(table, all); err != nil {
		return err
	}
	if !all {
		if err := inst.Install(ctx, table); err != nil {
			return fmt.Errorf("admin capture install: %w", err)
		}
		return printCaptureRewrote(out, table)
	}
	if list == nil {
		return errors.New("admin capture install: table list is unavailable")
	}
	tables, err := list(ctx)
	if err != nil {
		return fmt.Errorf("admin capture install: list hs_table: %w", err)
	}
	for _, name := range tables {
		if err := inst.Install(ctx, name); err != nil {
			return fmt.Errorf("admin capture install: %w", err)
		}
		if err := printCaptureRewrote(out, name); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(out, "capture install: %d table(s) rewritten\n", len(tables)); err != nil {
		return fmt.Errorf("admin capture install: write output: %w", err)
	}
	return nil
}

func printCaptureRewrote(out io.Writer, table string) error {
	if _, err := fmt.Fprintf(out, "rewrote capture: %s\n", table); err != nil {
		return fmt.Errorf("admin capture install: write output: %w", err)
	}
	return nil
}

func runCaptureVerify(ctx context.Context, out io.Writer, inst admin.CaptureInstaller) error {
	drifts, err := inst.Verify(ctx)
	if err != nil {
		return fmt.Errorf("admin capture verify: %w", err)
	}
	for _, d := range drifts {
		if _, err := fmt.Fprintf(out, "%s: %s: %s\n", d.Table, d.Kind, d.Detail); err != nil {
			return fmt.Errorf("admin capture verify: write output: %w", err)
		}
	}
	if len(drifts) > 0 {
		return fmt.Errorf("admin capture verify: %d drift(s) found", len(drifts))
	}
	if _, err := fmt.Fprintln(out, "capture ok"); err != nil {
		return fmt.Errorf("admin capture verify: write output: %w", err)
	}
	return nil
}

func runCaptureRemove(ctx context.Context, inst admin.CaptureInstaller, table string) error {
	if err := validateCaptureRemoveTable(table); err != nil {
		return err
	}
	if err := inst.Remove(ctx, table); err != nil {
		return fmt.Errorf("admin capture remove: %w", err)
	}
	return nil
}
