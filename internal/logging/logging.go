// Package logging builds structured slog loggers for hubsync.
package logging

import (
	"fmt"
	"io"
	"log/slog"
	"strings"
)

// Attribute keys. Use these constants only.
const (
	KeyNodeID  = "node_id"
	KeyPeer    = "peer"
	KeyBatchID = "batch_id"
	KeyTable   = "table"
	KeyChannel = "channel"
)

// New returns a structured logger writing to w with the given minimum level
// and format. format is "json" or "text"; unknown values are an error.
// level is one of debug, info, warn, error; unknown values are an error.
// New never calls slog.SetDefault; only main may do that.
func New(w io.Writer, level, format string) (*slog.Logger, error) {
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "info":
		lvl = slog.LevelInfo
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		return nil, fmt.Errorf("logging: unknown level %q", level)
	}

	opts := &slog.HandlerOptions{Level: lvl}
	switch format {
	case "json":
		return slog.New(slog.NewJSONHandler(w, opts)), nil
	case "text":
		return slog.New(slog.NewTextHandler(w, opts)), nil
	default:
		return nil, fmt.Errorf("logging: unknown format %q", format)
	}
}
