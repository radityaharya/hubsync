package main

import (
	"context"
	"log/slog"

	"github.com/spf13/cobra"

	"hubsync/internal/logaudit"
	"hubsync/internal/logging"
)

// auditCLI emits a structured audit event for a mutating admin CLI action.
// actor is normally currentOperator(); target names the node, table, batch,
// config or database. Attrs must never contain secrets.
func auditCLI(cmd *cobra.Command, actor, action, target string, attrs ...any) {
	if cmd == nil {
		return
	}
	logger, err := logging.New(cmd.ErrOrStderr(), "info", "json")
	if err != nil {
		logger = slog.Default()
	}
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	logaudit.Log(ctx, logger, actor, action, target, attrs...)
}
