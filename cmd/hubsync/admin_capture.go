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
	var strict bool
	cmd := &cobra.Command{
		Use:   "install",
		Short: "Install capture triggers for a registered table or all registered tables",
		Long: `Install capture triggers for one registered table (--table) or every table in
hs_table (--all). Install is idempotent.

Before installing, the tables are checked for things hubsync replicates badly
and one warning line per finding goes to stderr: UNLOGGED tables, inheritance
parents and children, and primary-key columns of a type whose text form differs
between nodes (timestamp, timestamptz, float4, float8, json, money, and domains
over them). Warnings never stop the install and never change the exit code.
With --strict any warning stops before anything is installed and exits 1.
Tables with an enabled last-write-wins route also get the hs_touch and
hs_lww_nodelete triggers; a registered table without one has any stale touch
triggers removed.
The database schema is migrated up first (as the hub and the agent do at
start), because the generated capture functions call helpers that ship
with this binary's migrations.`,
		Args: cobra.NoArgs,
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
			// The generated capture SQL calls helper functions shipped in this
			// binary's migrations (00007 hs_fx_*). Bring the schema up first so
			// a rolling upgrade (capture install before the new agent starts)
			// never installs a trigger that calls a missing function and fails
			// every write. Idempotent; hub and agent run the same step at start.
			if err := db.Migrate(ctx, pool, "up"); err != nil {
				return fmt.Errorf("admin capture install: migrate up: %w", err)
			}
			inst := admin.NewCaptureInstaller(pool)
			if err := runCaptureInstall(ctx, cmd.OutOrStdout(), cmd.ErrOrStderr(), inst, func(listCtx context.Context) ([]string, error) {
				return listCaptureTables(listCtx, pool)
			}, func(checkCtx context.Context, tables []string) ([]admin.Problem, error) {
				return admin.CheckEligibility(checkCtx, pool, tables)
			}, table, all, strict); err != nil {
				return err
			}
			target := table
			if all {
				target = "all"
			}
			auditCLI(cmd, currentOperator(), "capture.install", target)
			return nil
		},
	}
	cmd.Flags().StringVar(&table, "table", "", "schema-qualified table name (default schema public)")
	cmd.Flags().BoolVar(&all, "all", false, "install capture on every table in hs_table")
	cmd.Flags().BoolVar(&strict, "strict", false, "exit 1 without installing when any table has a warning")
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
		Short: "Drop capture triggers and generated functions for a table",
		Long: `Drop the capture triggers, generated functions and touch triggers for a table.
The table's hs_table row, if present, is left in place. A table that is no
longer registered in hs_table can still be cleaned up while the relation
exists, so orphan capture objects left after a table is removed from sync.yaml
are removed. If the relation does not exist the command fails; an existing
table with nothing installed is a successful no-op.`,
		Args: cobra.NoArgs,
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
			if err := runCaptureRemove(ctx, admin.NewCaptureInstaller(pool), table); err != nil {
				return err
			}
			auditCLI(cmd, currentOperator(), "capture.remove", table)
			return nil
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
	opts := db.PoolOptions{}
	if verb == "verify" {
		opts.WithoutStage = true
	}
	pool, err := db.NewPool(ctx, cfg.DatabaseURL, opts)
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
//
// check (may be nil) reads the D-035 eligibility warnings for the tables about
// to be installed; each goes to errOut as one line. They never fail the
// install, except with strict, which fails before anything is installed.
func runCaptureInstall(
	ctx context.Context,
	out, errOut io.Writer,
	inst admin.CaptureInstaller,
	list func(context.Context) ([]string, error),
	check func(context.Context, []string) ([]admin.Problem, error),
	table string,
	all, strict bool,
) error {
	if err := validateCaptureInstallFlags(table, all); err != nil {
		return err
	}
	tables := []string{table}
	if all {
		if list == nil {
			return errors.New("admin capture install: table list is unavailable")
		}
		var err error
		tables, err = list(ctx)
		if err != nil {
			return fmt.Errorf("admin capture install: list hs_table: %w", err)
		}
	}
	if check != nil {
		warnings, err := check(ctx, tables)
		if err != nil {
			return fmt.Errorf("admin capture install: check tables: %w", err)
		}
		if err := writeTableWarnings(errOut, warnings); err != nil {
			return fmt.Errorf("admin capture install: write output: %w", err)
		}
		if strict && len(warnings) > 0 {
			return fmt.Errorf("admin capture install: --strict: %d warning(s), nothing installed", len(warnings))
		}
	}
	for _, name := range tables {
		if err := inst.Install(ctx, name); err != nil {
			return fmt.Errorf("admin capture install: %w", err)
		}
		if err := printCaptureRewrote(out, name); err != nil {
			return err
		}
	}
	if !all {
		return nil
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
