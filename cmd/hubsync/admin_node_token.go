package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/config"
	"hubsync/internal/db"
)

func newAdminNodeTokenCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "token",
		Short: "Rotate or inspect node API tokens",
		Args:  cobra.NoArgs,
	}
	cmd.AddCommand(newAdminNodeTokenRotateCmd(), newAdminNodeTokenShowCmd(), newAdminNodeTokenListCmd())
	return cmd
}

func newAdminNodeTokenRotateCmd() *cobra.Command {
	var node, tokenFile string
	var grace time.Duration
	cmd := &cobra.Command{
		Use:   "rotate",
		Short: "Issue a new token for a node; the old token stays valid for token_grace",
		Long: `Issue a new API token for a store node and print it once. The previous
token remains valid until the grace window ends (default hub.token_grace, or 24h
when no config is available); --grace 0 revokes it immediately. With --token-file
the new token is written to that path with mode 0400 and only the path is printed.
The token is never logged.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if node == "" {
				return errors.New("admin node token rotate: --node is required")
			}
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("admin node token rotate: %w", err)
			}
			g, err := resolveTokenGrace(cfg, grace, cmd.Flags().Changed("grace"))
			if err != nil {
				return fmt.Errorf("admin node token rotate: %w", err)
			}
			ctx := cmd.Context()
			if ctx == nil {
				ctx = context.Background()
			}
			pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{})
			if err != nil {
				return fmt.Errorf("admin node token rotate: open database: %w", err)
			}
			defer pool.Close()

			res, err := admin.RotateToken(ctx, pool, admin.RotateTokenOptions{
				NodeID: node,
				Grace:  g,
				Clock:  clock.Real{},
				Rand:   rand.Reader,
			})
			if err != nil {
				return fmt.Errorf("admin node token rotate: %w", err)
			}
			if err := writeRotatedToken(cmd.OutOrStdout(), res.Token, tokenFile); err != nil {
				return fmt.Errorf("admin node token rotate: %w", err)
			}
			auditCLI(cmd, currentOperator(), "node.token.rotate", node)
			return nil
		},
	}
	cmd.Flags().StringVar(&node, "node", "", "node id")
	cmd.Flags().DurationVar(&grace, "grace", 24*time.Hour, "how long the previous token stays valid (default: config hub.token_grace or 24h); 0 revokes immediately")
	cmd.Flags().StringVar(&tokenFile, "token-file", "", "write the new token to this file with mode 0400 and print only the path")
	return cmd
}

func resolveTokenGrace(cfg *config.Config, flagValue time.Duration, flagChanged bool) (time.Duration, error) {
	if flagChanged {
		if flagValue < 0 {
			return 0, fmt.Errorf("--grace must not be negative (got %s)", flagValue)
		}
		return flagValue, nil
	}
	if cfg != nil {
		if cfg.Hub.TokenGrace < 0 {
			return 0, fmt.Errorf("config hub.token_grace must not be negative (got %s)", cfg.Hub.TokenGrace)
		}
		return cfg.Hub.TokenGrace, nil
	}
	return 24 * time.Hour, nil
}

func writeRotatedToken(out io.Writer, token, tokenFile string) error {
	if token == "" {
		return errors.New("empty token")
	}
	if out == nil {
		out = io.Discard
	}
	if tokenFile == "" {
		if _, err := fmt.Fprintln(out, token); err != nil {
			return fmt.Errorf("write token: %w", err)
		}
		return nil
	}
	if err := writeTokenFile0400(tokenFile, token); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(out, tokenFile); err != nil {
		return fmt.Errorf("write token path: %w", err)
	}
	return nil
}

func writeTokenFile0400(path, token string) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".hubsync-token-*") //nolint:gosec // dir comes from operator CLI flag (--token-file)
	if err != nil {
		return fmt.Errorf("create temp token file for %s: %w", path, err)
	}
	tmpPath := f.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := f.WriteString(token + "\n"); err != nil {
		_ = f.Close()
		return fmt.Errorf("write token file %s: %w", path, err)
	}
	if err := f.Chmod(0o400); err != nil {
		_ = f.Close()
		return fmt.Errorf("chmod token file %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close token file %s: %w", path, err)
	}
	if err := os.Rename(tmpPath, path); err != nil { //nolint:gosec // path comes from operator CLI flag (--token-file)
		return fmt.Errorf("replace token file %s: %w", path, err)
	}
	cleanup = false
	return nil
}

func newAdminNodeTokenListCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List store node tokens with created, rotated and last-used times (never secrets)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("admin node token list: %w", err)
			}
			ctx := cmd.Context()
			if ctx == nil {
				ctx = context.Background()
			}
			pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{})
			if err != nil {
				return fmt.Errorf("admin node token list: open database: %w", err)
			}
			defer pool.Close()
			entries, err := admin.ListTokens(ctx, pool)
			if err != nil {
				return fmt.Errorf("admin node token list: %w", err)
			}
			if err := writeTokenList(cmd.OutOrStdout(), entries); err != nil {
				return fmt.Errorf("admin node token list: %w", err)
			}
			return nil
		},
	}
}

func formatTokenListTime(t *time.Time) string {
	if t == nil || t.IsZero() {
		return "never"
	}
	return t.UTC().Format(time.RFC3339)
}

func writeTokenList(out io.Writer, entries []admin.TokenListEntry) error {
	if out == nil {
		out = io.Discard
	}
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "NODE\tCREATED\tROTATED\tLAST USED"); err != nil {
		return fmt.Errorf("write token list header: %w", err)
	}
	for _, e := range entries {
		created := e.CreatedAt.UTC().Format(time.RFC3339)
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", e.NodeID, created, formatTokenListTime(e.RotatedAt), formatTokenListTime(e.LastUsedAt)); err != nil {
			return fmt.Errorf("write token list row: %w", err)
		}
	}
	if err := tw.Flush(); err != nil {
		return fmt.Errorf("write token list: %w", err)
	}
	return nil
}

func newAdminNodeTokenShowCmd() *cobra.Command {
	var node string
	cmd := &cobra.Command{
		Use:   "show",
		Short: "Show whether a node has a previous token still inside its grace window",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if node == "" {
				return errors.New("admin node token show: --node is required")
			}
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("admin node token show: %w", err)
			}
			ctx := cmd.Context()
			if ctx == nil {
				ctx = context.Background()
			}
			pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{})
			if err != nil {
				return fmt.Errorf("admin node token show: open database: %w", err)
			}
			defer pool.Close()

			st, err := admin.GetTokenStatus(ctx, pool, node, clock.Real{})
			if err != nil {
				return fmt.Errorf("admin node token show: %w", err)
			}
			if err := writeTokenStatus(cmd.OutOrStdout(), st); err != nil {
				return fmt.Errorf("admin node token show: %w", err)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&node, "node", "", "node id")
	return cmd
}

func formatTokenStatus(st admin.TokenStatus) string {
	switch {
	case !st.PreviousPresent:
		return "previous token: none\n"
	case st.PreviousMalformed:
		return "previous token: invalid\n"
	case st.PreviousValid:
		return fmt.Sprintf("previous token: valid until %s\n", st.PreviousExpires.UTC().Format(time.RFC3339))
	default:
		return fmt.Sprintf("previous token: expired at %s\n", st.PreviousExpires.UTC().Format(time.RFC3339))
	}
}

func writeTokenStatus(out io.Writer, st admin.TokenStatus) error {
	if out == nil {
		out = io.Discard
	}
	if _, err := io.WriteString(out, formatTokenStatus(st)); err != nil {
		return fmt.Errorf("write token status: %w", err)
	}
	return nil
}

func newAdminSecurityCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "security",
		Short: "Security checks",
		Args:  cobra.NoArgs,
	}
	cmd.AddCommand(newAdminSecurityCheckCmd())
	return cmd
}

func newAdminSecurityCheckCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "check",
		Short: "Check role privileges, token hash access, plaintext config and token file permissions",
		Long: `Check that non-hubsync application roles have no privilege on hs_* tables,
that hs_node.token_hash is not readable by them, that a hub is not configured to
serve plaintext HTTP on a non-loopback listener, and that an agent token file has
mode 0400.

Exit codes: 0 no issues, 3 issues found, 1 error.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loadConfig(cmd)
			if err != nil {
				return fmt.Errorf("admin security check: %w", err)
			}
			ctx := cmd.Context()
			if ctx == nil {
				ctx = context.Background()
			}
			pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{})
			if err != nil {
				return fmt.Errorf("admin security check: open database: %w", err)
			}
			defer pool.Close()

			issues, err := admin.CheckSecurity(ctx, pool)
			if err != nil {
				return fmt.Errorf("admin security check: %w", err)
			}
			issues = append(issues, admin.CheckConfigSecurity(cfg)...)
			if err := writeSecurityIssues(cmd.OutOrStdout(), issues); err != nil {
				return fmt.Errorf("admin security check: %w", err)
			}
			if securityExitCode(issues) == 3 {
				os.Exit(3)
			}
			return nil
		},
	}
}

func writeSecurityIssues(w io.Writer, issues []admin.SecurityIssue) error {
	if w == nil {
		w = io.Discard
	}
	for _, issue := range issues {
		if _, err := fmt.Fprintln(w, issue.String()); err != nil {
			return fmt.Errorf("write security issue: %w", err)
		}
	}
	return nil
}

func securityExitCode(issues []admin.SecurityIssue) int {
	if len(issues) > 0 {
		return 3
	}
	return 0
}
