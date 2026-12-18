package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"

	"github.com/spf13/cobra"

	"hubsync/internal/clock"
	"hubsync/internal/console/auth"
)

func newAdminConsoleCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "console",
		Short: "Manage the web console credentials",
		Args:  cobra.NoArgs,
	}
	cmd.AddCommand(newAdminConsoleResetPasswordCmd())
	return cmd
}

func newAdminConsoleResetPasswordCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "reset-password",
		Short: "Generate a new console login password and print it once to stdout",
		Long: `Generate a new password for the web console login (the stored username,
default "admin"), store its hash in the hub database and print the username and
new password once to stdout. Every existing console session is invalidated and
the generated password must be changed at the next login. Nothing is logged.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			if ctx == nil {
				ctx = context.Background()
			}
			pool, err := openAdminPool(ctx, cmd)
			if err != nil {
				return fmt.Errorf("admin console reset-password: %w", err)
			}
			defer pool.Close()

			a, err := auth.New(pool, auth.Options{
				Clock: clock.Real{},
				Log:   slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			if err != nil {
				return fmt.Errorf("admin console reset-password: %w", err)
			}
			username, password, err := a.ResetPassword(ctx)
			if err != nil {
				return fmt.Errorf("admin console reset-password: %w", err)
			}
			if err := writeResetCredentials(cmd.OutOrStdout(), username, password); err != nil {
				return fmt.Errorf("admin console reset-password: %w", err)
			}
			auditCLI(cmd, currentOperator(), "console.password.reset", username)
			return nil
		},
	}
}

func writeResetCredentials(w io.Writer, username, password string) error {
	if w == nil {
		w = io.Discard
	}
	if _, err := fmt.Fprintf(w, "%s %s\n", username, password); err != nil {
		return fmt.Errorf("write console credentials: %w", err)
	}
	return nil
}
