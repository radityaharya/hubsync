package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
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
The target is replaced atomically through a temporary sibling file in its
directory; a symlink at the path is kept and its target is updated. Atomic
replacement needs write permission on the target's directory (otherwise an
existing regular file you own is rewritten in place). An existing file owned by
another user, a read-only mount or an unwritable target is rejected before the
database is changed, and replacing an existing file preserves its owner and
group. The file's mode is always 0400. The token is never logged.`,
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
			// Validate and probe the destination before RotateToken commits the
			// new hash, so obvious file problems cannot lose the plaintext token.
			var tokenPlan *tokenFilePlan
			if tokenFile != "" {
				tokenPlan, err = prepareTokenFile(tokenFile)
				if err != nil {
					return fmt.Errorf("admin node token rotate: %w", err)
				}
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
			if tokenFile == "" {
				if err := writeRotatedToken(cmd.OutOrStdout(), res.Token, ""); err != nil {
					return fmt.Errorf("admin node token rotate: %w", err)
				}
			} else {
				if err := tokenPlan.write(res.Token); err != nil {
					return fmt.Errorf("admin node token rotate: the new token hash was committed in PostgreSQL, but writing the plaintext token file failed (rotate again to issue a new token): %w", err)
				}
				if _, err := fmt.Fprintln(cmd.OutOrStdout(), tokenFile); err != nil {
					return fmt.Errorf("admin node token rotate: token file %s was updated, but printing its path failed: %w", tokenFile, err)
				}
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
	plan, err := prepareTokenFile(tokenFile)
	if err != nil {
		return err
	}
	if err := plan.write(token); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(out, tokenFile); err != nil {
		return fmt.Errorf("write token path: %w", err)
	}
	return nil
}

type tokenFileStrategy int

const (
	tokenFileAtomic tokenFileStrategy = iota
	tokenFileInPlace
)

type tokenFilePlan struct {
	path     string // operator-supplied path, reported and printed
	target   string // symlink-resolved path that is actually replaced
	strategy tokenFileStrategy
	exists   bool
	uid      int
	gid      int
}

// resolveTokenFileTarget follows a chain of symlinks at path without requiring
// the final target to exist, so a dangling symlink still updates its target
// instead of being replaced.
func resolveTokenFileTarget(path string) (string, error) {
	current := filepath.Clean(path)
	for range 40 {
		fi, err := os.Lstat(current)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return current, nil
			}
			return "", err
		}
		if fi.Mode()&os.ModeSymlink == 0 {
			return current, nil
		}
		link, err := os.Readlink(current)
		if err != nil {
			return "", err
		}
		if !filepath.IsAbs(link) {
			link = filepath.Join(filepath.Dir(current), link)
		}
		current = filepath.Clean(link)
	}
	return "", fmt.Errorf("too many symlink levels resolving %s", path)
}

func fileOwnerAndGroup(fi os.FileInfo) (int, int, error) {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, 0, errors.New("file ownership is unavailable on this platform")
	}
	return int(st.Uid), int(st.Gid), nil
}

// prepareTokenFile validates the destination and verifies that it can be
// updated before any database transaction commits a new token hash. It leaves
// no files behind.
func prepareTokenFile(path string) (*tokenFilePlan, error) {
	if path == "" {
		return nil, errors.New("empty token file path")
	}
	target, err := resolveTokenFileTarget(path)
	if err != nil {
		return nil, fmt.Errorf("resolve token file %s: %w", path, err)
	}
	plan := &tokenFilePlan{path: path, target: target}
	fi, err := os.Stat(target)
	switch {
	case err == nil:
		if !fi.Mode().IsRegular() {
			return nil, fmt.Errorf("token file %s is not a regular file (mode %s)", path, fi.Mode().Type())
		}
		plan.exists = true
		plan.uid, plan.gid, err = fileOwnerAndGroup(fi)
		if err != nil {
			return nil, fmt.Errorf("read token file %s ownership: %w", path, err)
		}
		if euid := os.Geteuid(); euid != 0 && plan.uid != euid {
			return nil, fmt.Errorf("token file %s is owned by uid %d, not current uid %d; replacing it would change its owner", path, plan.uid, euid)
		}
	case errors.Is(err, os.ErrNotExist):
		// New file or dangling symlink target.
	default:
		return nil, fmt.Errorf("stat token file %s: %w", path, err)
	}

	dir := filepath.Dir(target)
	probe, probeErr := os.CreateTemp(dir, ".hubsync-token-probe-*") //nolint:gosec // dir comes from operator CLI flag (--token-file)
	if probeErr == nil {
		probePath := probe.Name()
		probeInfo, statErr := probe.Stat()
		var presErr error
		if statErr == nil {
			presErr = preserveOwnership(probe, probeInfo, plan)
		}
		closeErr := probe.Close()
		removeErr := os.Remove(probePath)
		switch {
		case statErr != nil:
			return nil, fmt.Errorf("stat token file probe in %s: %w", dir, statErr)
		case presErr != nil:
			return nil, fmt.Errorf("prepare token file %s: %w", path, presErr)
		case closeErr != nil:
			return nil, fmt.Errorf("prepare token file %s: close probe: %w", path, closeErr)
		case removeErr != nil:
			return nil, fmt.Errorf("prepare token file %s: remove probe: %w", path, removeErr)
		}
		plan.strategy = tokenFileAtomic
		return plan, nil
	}

	// No sibling temp file is possible, for example because the directory is
	// not writable. An existing regular file can still be rewritten in place
	// when its mode can be changed; verify that now without changing the mode.
	if !plan.exists {
		return nil, fmt.Errorf("create token file in %s: %w", dir, probeErr)
	}
	if err := os.Chmod(target, fi.Mode().Perm()); err != nil {
		return nil, fmt.Errorf("token file %s is not writable and directory %s is not writable: %w", path, dir, err)
	}
	plan.strategy = tokenFileInPlace
	return plan, nil
}

func preserveOwnership(f *os.File, fi os.FileInfo, plan *tokenFilePlan) error {
	if !plan.exists {
		return nil
	}
	uid, gid, err := fileOwnerAndGroup(fi)
	if err != nil {
		return err
	}
	newUID, newGID := -1, -1
	if uid != plan.uid {
		newUID = plan.uid
	}
	if gid != plan.gid {
		newGID = plan.gid
	}
	if newUID == -1 && newGID == -1 {
		return nil
	}
	if err := f.Chown(newUID, newGID); err != nil {
		return fmt.Errorf("preserve ownership uid %d gid %d of %s: %w", plan.uid, plan.gid, plan.path, err)
	}
	return nil
}

func (p *tokenFilePlan) write(token string) error {
	if p == nil {
		return errors.New("nil token file plan")
	}
	switch p.strategy {
	case tokenFileAtomic:
		return p.writeAtomic(token)
	case tokenFileInPlace:
		return p.writeInPlace(token)
	default:
		return errors.New("unknown token file write strategy")
	}
}

func (p *tokenFilePlan) writeAtomic(token string) error {
	dir := filepath.Dir(p.target)
	f, err := os.CreateTemp(dir, ".hubsync-token-*") //nolint:gosec // dir comes from operator CLI flag (--token-file)
	if err != nil {
		return fmt.Errorf("create temp token file for %s: %w", p.path, err)
	}
	tmpPath := f.Name()
	closed := false
	cleanup := true
	defer func() {
		if !closed {
			_ = f.Close()
		}
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := f.WriteString(token + "\n"); err != nil {
		return fmt.Errorf("write token file %s: %w", p.path, err)
	}
	if p.exists {
		fi, err := f.Stat()
		if err != nil {
			return fmt.Errorf("stat temp token file for %s: %w", p.path, err)
		}
		if err := preserveOwnership(f, fi, p); err != nil {
			return err
		}
	}
	if err := f.Chmod(0o400); err != nil {
		return fmt.Errorf("chmod token file %s: %w", p.path, err)
	}
	closed = true
	if err := f.Close(); err != nil {
		return fmt.Errorf("close token file %s: %w", p.path, err)
	}
	if err := os.Rename(tmpPath, p.target); err != nil { //nolint:gosec // path comes from operator CLI flag (--token-file)
		return fmt.Errorf("replace token file %s: %w", p.path, err)
	}
	cleanup = false
	return nil
}

// writeInPlace is the fallback when the target's directory cannot hold a temp
// file. It rewrites the existing inode so owner, group and symlinks survive;
// unlike writeAtomic, an interruption mid-write can leave a partial token.
func (p *tokenFilePlan) writeInPlace(token string) error {
	if err := os.Chmod(p.target, 0o600); err != nil {
		return fmt.Errorf("make token file %s writable: %w", p.path, err)
	}
	f, err := os.OpenFile(p.target, os.O_WRONLY|os.O_TRUNC, 0o400) //nolint:gosec // path comes from operator CLI flag (--token-file)
	if err != nil {
		_ = os.Chmod(p.target, 0o400)
		return fmt.Errorf("open token file %s: %w", p.path, err)
	}
	if _, err := f.WriteString(token + "\n"); err != nil {
		_ = f.Close()
		_ = os.Chmod(p.target, 0o400)
		return fmt.Errorf("write token file %s: %w", p.path, err)
	}
	if err := f.Chmod(0o400); err != nil {
		_ = f.Close()
		_ = os.Chmod(p.target, 0o400)
		return fmt.Errorf("chmod token file %s: %w", p.path, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Chmod(p.target, 0o400)
		return fmt.Errorf("close token file %s: %w", p.path, err)
	}
	return nil
}

func writeTokenFile0400(path, token string) error {
	plan, err := prepareTokenFile(path)
	if err != nil {
		return err
	}
	return plan.write(token)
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
			pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{WithoutStage: true})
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
			pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{WithoutStage: true})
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
			pool, err := db.NewPool(ctx, cfg.DatabaseURL, db.PoolOptions{WithoutStage: true})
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
