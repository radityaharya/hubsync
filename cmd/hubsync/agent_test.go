package main

import (
	"context"
	"strings"
	"testing"

	"hubsync/internal/config"
)

func TestAgentCmd_RoleMismatch(t *testing.T) {
	cfg := &config.Config{Role: config.RoleHub, NodeID: "hub"}
	err := runAgent(context.Background(), cfg, discardLogger(), nil)
	if err == nil {
		t.Fatal("runAgent with hub role: want error, got nil")
	}
	if !strings.Contains(err.Error(), "role") {
		t.Errorf("runAgent role error = %q, want mention of role", err)
	}
}
