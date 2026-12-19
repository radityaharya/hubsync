package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"hubsync/internal/admin"
	"hubsync/internal/config"
	"hubsync/internal/db"
	"hubsync/internal/syncconf"
)

type syncFileFlag struct {
	file string
}

func newAdminPlanCmd() *cobra.Command {
	var f syncFileFlag
	var strict bool
	cmd := &cobra.Command{
		Use:   "plan",
		Short: "Show the diff between sync.yaml and the database",
		Long: `Show the diff between sync.yaml and the database and run the catalog checks.

Errors (a missing table, no primary key, a partitioned parent, a foreign key
across channels) exit 2. Warnings go to stderr, one line each, and do not change
the exit code: besides the config warnings they name UNLOGGED tables,
inheritance parents and children, and primary-key columns of a type whose text
form differs between nodes (timestamp, timestamptz, float4, float8, json, money,
and domains over them). With --strict any warning exits 1.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if f.file == "" {
				return errors.New("admin plan: --file (-f) is required")
			}
			file, err := loadSyncFile(f.file)
			if err != nil {
				return fmt.Errorf("admin plan: %w", err)
			}
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("admin plan: %w", err)
			}
			res, tableWarnings, err := runAdminPlan(cmd.Context(), cfg, file)
			if err != nil {
				return fmt.Errorf("admin plan: %w", err)
			}
			if err := writePlan(cmd.OutOrStdout(), res); err != nil {
				return err
			}
			if err := writeTableWarnings(cmd.ErrOrStderr(), tableWarnings); err != nil {
				return fmt.Errorf("admin plan: write output: %w", err)
			}
			if planExitCode(res, nil) == 2 {
				os.Exit(2)
			}
			return planStrictError(res, tableWarnings, strict)
		},
	}
	cmd.Flags().StringVarP(&f.file, "file", "f", "", "sync config file")
	cmd.Flags().BoolVar(&strict, "strict", false, "exit 1 when there is any warning")
	return cmd
}

func newAdminApplyCmd() *cobra.Command {
	var f syncFileFlag
	var confirm bool
	cmd := &cobra.Command{
		Use:   "apply",
		Short: "Write sync.yaml to the database in one transaction",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if f.file == "" {
				return errors.New("admin apply: --file (-f) is required")
			}
			file, err := loadSyncFile(f.file)
			if err != nil {
				return fmt.Errorf("admin apply: %w", err)
			}
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("admin apply: %w", err)
			}
			res, err := runAdminApply(cmd.Context(), cfg, file, confirm)
			if err != nil {
				var planErr *admin.PlanError
				if errors.As(err, &planErr) {
					for _, p := range planErr.Problems {
						if _, werr := fmt.Fprintln(cmd.ErrOrStderr(), p.String()); werr != nil {
							return werr
						}
					}
					os.Exit(2)
				}
				if applyExitCode(err) == 2 {
					if _, werr := fmt.Fprintln(cmd.ErrOrStderr(), fmt.Errorf("admin apply: %w", err)); werr != nil {
						return werr
					}
					os.Exit(2)
				}
				if errors.Is(err, admin.ErrNeedsConfirm) {
					return errors.New(needsConfirmMessage(fmt.Errorf("admin apply: %w", err), f.file))
				}
				return fmt.Errorf("admin apply: %w", err)
			}
			if err := writeApply(cmd.OutOrStdout(), res); err != nil {
				return err
			}
			auditCLI(cmd, currentOperator(), "config.apply", "config", "config_version", res.ConfigVersion)
			return nil
		},
	}
	cmd.Flags().StringVarP(&f.file, "file", "f", "", "sync config file")
	cmd.Flags().BoolVar(&confirm, "confirm", false, "apply changes that need confirmation")
	return cmd
}

func loadSyncFile(path string) (*syncconf.File, error) {
	b, err := os.ReadFile(path) //nolint:gosec // path comes from operator CLI flag (--file)
	if err != nil {
		return nil, fmt.Errorf("read sync config %s: %w", path, err)
	}
	f, err := syncconf.Parse(b)
	if err != nil {
		return nil, fmt.Errorf("parse sync config %s: %w", path, err)
	}
	return f, nil
}

// runAdminPlan returns the plan and the D-035 table eligibility warnings that
// admin.Plan now carries in PlanResult.Problems, split out for stderr.
func runAdminPlan(ctx context.Context, cfg *config.Config, file *syncconf.File) (admin.PlanResult, []admin.Problem, error) {
	pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{WithoutStage: true})
	if err != nil {
		return admin.PlanResult{}, nil, fmt.Errorf("open database: %w", err)
	}
	defer pool.Close()
	res, err := admin.PlanWithOptions(ctx, pool, file, admin.PlanOptions{MaxOutboxAge: cfg.Hub.MaxOutboxAge})
	if err != nil {
		return admin.PlanResult{}, nil, err
	}
	var warnings []admin.Problem
	for _, p := range res.Problems {
		if admin.IsEligibilityWarning(p) {
			warnings = append(warnings, p)
		}
	}
	return res, warnings, nil
}

// writeTableWarnings prints one line per warning: "warning <table> <code>: <text>".
func writeTableWarnings(w io.Writer, warnings []admin.Problem) error {
	for _, p := range warnings {
		if _, err := fmt.Fprintln(w, p.String()); err != nil {
			return err
		}
	}
	return nil
}

// planStrictError is the --strict rule: any warning of any kind fails the run.
func planStrictError(res admin.PlanResult, tableWarnings []admin.Problem, strict bool) error {
	if !strict {
		return nil
	}
	n := len(res.Warnings)
	seen := make(map[admin.Problem]bool, len(res.Problems))
	for _, p := range res.Problems {
		if p.Severity == admin.SeverityWarning {
			n++
			seen[p] = true
		}
	}
	for _, p := range tableWarnings {
		if seen[p] {
			continue
		}
		n++
	}
	if n == 0 {
		return nil
	}
	return fmt.Errorf("admin plan: --strict: %d warning(s)", n)
}

func runAdminApply(ctx context.Context, cfg *config.Config, file *syncconf.File, confirm bool) (admin.ApplyResult, error) {
	pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{})
	if err != nil {
		return admin.ApplyResult{}, fmt.Errorf("open database: %w", err)
	}
	defer pool.Close()
	return admin.Apply(ctx, pool, file, admin.ApplyOptions{Confirm: confirm, MaxOutboxAge: cfg.Hub.MaxOutboxAge})
}

func formatChange(c syncconf.Change) string {
	risk := string(c.Risk)
	if risk == "" {
		risk = "none"
	}
	parts := []string{risk, string(c.Kind), c.Object, c.Key}
	if c.Field != "" {
		parts = append(parts, fmt.Sprintf("%s: %s -> %s", c.Field, c.Old, c.New))
	}
	if c.Reason != "" {
		parts = append(parts, c.Reason)
	}
	return strings.Join(parts, " ")
}

func writePlan(w io.Writer, res admin.PlanResult) error {
	for _, c := range res.Changes {
		if _, err := fmt.Fprintln(w, formatChange(c)); err != nil {
			return fmt.Errorf("admin plan: write output: %w", err)
		}
	}
	for _, backfill := range res.Backfills {
		if _, err := fmt.Fprintln(w, backfill); err != nil {
			return fmt.Errorf("admin plan: write output: %w", err)
		}
	}
	for _, problem := range res.Problems {
		if admin.IsEligibilityWarning(problem) {
			continue
		}
		if _, err := fmt.Fprintln(w, problem.String()); err != nil {
			return fmt.Errorf("admin plan: write output: %w", err)
		}
	}
	for _, warning := range res.Warnings {
		if _, err := fmt.Fprintf(w, "warning: %s\n", warning); err != nil {
			return fmt.Errorf("admin plan: write output: %w", err)
		}
	}
	if _, err := fmt.Fprintf(w, "config hash: %s\n", res.Hash); err != nil {
		return fmt.Errorf("admin plan: write output: %w", err)
	}
	summary := "no changes"
	if len(res.Changes) > 0 {
		var confirm, blocked int
		for _, c := range res.Changes {
			switch c.Risk {
			case syncconf.RiskConfirm:
				confirm++
			case syncconf.RiskBlocked:
				blocked++
			}
		}
		summary = fmt.Sprintf("%d changes, %d need --confirm, %d blocked", len(res.Changes), confirm, blocked)
	}
	if _, err := fmt.Fprintln(w, summary); err != nil {
		return fmt.Errorf("admin plan: write output: %w", err)
	}
	return nil
}

func writeApply(w io.Writer, res admin.ApplyResult) error {
	line := "no changes"
	if !res.NoChange {
		line = fmt.Sprintf("applied config_version %d (+%d ~%d -%d)",
			res.ConfigVersion, res.Added, res.Modified, res.Removed)
	}
	if _, err := fmt.Fprintln(w, line); err != nil {
		return fmt.Errorf("admin apply: write output: %w", err)
	}
	return nil
}

func planExitCode(res admin.PlanResult, err error) int {
	if err != nil {
		return 1
	}
	if res.Blocked || hasPlanError(res.Problems) {
		return 2
	}
	return 0
}

func hasPlanError(problems []admin.Problem) bool {
	for _, p := range problems {
		if p.Severity == admin.SeverityError {
			return true
		}
	}
	return false
}

func applyExitCode(err error) int {
	switch {
	case err == nil:
		return 0
	case errors.Is(err, admin.ErrBlocked), errors.Is(err, admin.ErrPlanErrors):
		return 2
	default:
		return 1
	}
}

func needsConfirmMessage(err error, file string) string {
	return fmt.Sprintf("%v; review `hubsync admin plan -f %s` and re-run with --confirm", err, file)
}
