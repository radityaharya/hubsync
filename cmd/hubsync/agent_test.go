package main

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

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

func TestAgentCmd_OptionsPassDataDir(t *testing.T) {
	cfg := &config.Config{
		NodeID: "store1",
		Role:   config.RoleAgent,
		Agent: config.AgentConfig{
			HubURL:       "https://hub.example.com",
			Token:        "tok",
			PollInterval: 2 * time.Second,
			DataDir:      "/srv/pgdata",
		},
	}
	opts := agentOptions(cfg, http.DefaultClient, nil, discardLogger(), prometheus.NewRegistry())
	if opts.DataDir != "/srv/pgdata" {
		t.Fatalf("agent.Options.DataDir = %q, want /srv/pgdata", opts.DataDir)
	}
	if opts.NodeID != "store1" || opts.HubURL != "https://hub.example.com" ||
		opts.Token != "tok" || opts.PollInterval != 2*time.Second {
		t.Errorf("agent.Options fields not mapped from config: %+v", opts)
	}
}
