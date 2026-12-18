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

func TestAgentCmd_OptionsPassCompressionAndLimits(t *testing.T) {
	cfg := config.Default()
	cfg.NodeID = "store1"
	cfg.Role = config.RoleAgent
	cfg.DatabaseURL = "postgres://u:p@127.0.0.1:5432/db"
	cfg.Agent.HubURL = "https://hub.example.com"
	cfg.Agent.Token = "tok"
	cfg.Compression = "gzip"
	cfg.Agent.MaxParallelChannels = 7
	cfg.Agent.MaxAttempts = 3
	opts := agentOptions(cfg, http.DefaultClient, nil, discardLogger(), prometheus.NewRegistry())
	if opts.Compression != "gzip" || opts.MaxParallelChannels != 7 || opts.MaxAttempts != 3 {
		t.Fatalf("agent.Options = compression %q parallel %d attempts %d, want gzip 7 3",
			opts.Compression, opts.MaxParallelChannels, opts.MaxAttempts)
	}
}

func TestAgentRowErrorHook(t *testing.T) {
	tests := []struct {
		name string
		mode string
		want string
	}{
		{name: "unset means block", mode: "", want: "block"},
		{name: "block", mode: "block", want: "block"},
		{name: "dead_letter", mode: "dead_letter", want: "dead_letter"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// The hook must not touch the database: a nil tx would panic.
			got, err := agentRowErrorHook(tc.mode)(context.Background(), nil)
			if err != nil || got != tc.want {
				t.Fatalf("hook = (%q, %v), want (%q, nil)", got, err, tc.want)
			}
		})
	}
}
