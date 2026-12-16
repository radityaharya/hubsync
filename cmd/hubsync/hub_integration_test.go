//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"net"
	"testing"
	"time"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/config"
	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

func TestCmd_HubAgentHello(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hubPool := testutil.NewDB(t)
	if err := db.Migrate(ctx, hubPool, "up"); err != nil {
		t.Fatalf("migrate hub db: %v", err)
	}
	token, err := admin.RegisterNode(ctx, hubPool, "store1", "store", rand.Reader)
	if err != nil {
		t.Fatalf("register store1: %v", err)
	}
	agentPool := testutil.NewDB(t)

	pubLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen hub public: %v", err)
	}
	hubAdmLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen hub admin: %v", err)
	}
	agentAdmLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen agent admin: %v", err)
	}

	logger := discardLogger()
	hubCfg := &config.Config{
		NodeID:      "hub",
		Role:        config.RoleHub,
		DatabaseURL: testutil.DSN(t, hubPool),
		Hub: config.HubConfig{
			InsecurePlaintext: true,
			ApplyWorkers:      2,
		},
	}
	agentCfg := &config.Config{
		NodeID:      "store1",
		Role:        config.RoleAgent,
		DatabaseURL: testutil.DSN(t, agentPool),
		Agent: config.AgentConfig{
			HubURL:            "http://" + pubLn.Addr().String(),
			Token:             token,
			InsecurePlaintext: true,
			PollInterval:      50 * time.Millisecond,
		},
	}

	hubErr := make(chan error, 1)
	go func() {
		hubErr <- runHub(ctx, hubCfg, logger, &hubListeners{public: pubLn, admin: hubAdmLn})
	}()

	started := make(chan *agent.Agent, 1)
	agentErr := make(chan error, 1)
	go func() {
		agentErr <- runAgent(ctx, agentCfg, logger, &agentListeners{
			admin: agentAdmLn,
			started: func(a *agent.Agent) {
				started <- a
			},
		})
	}()

	var a *agent.Agent
	select {
	case a = <-started:
	case err := <-agentErr:
		t.Fatalf("runAgent exited before starting: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("agent did not start")
	}

	deadline := time.Now().Add(15 * time.Second)
	var lastErr error
	for {
		if _, _, ok := a.LastHello(); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("agent LastHello not set within deadline: %v", lastErr)
		}
		time.Sleep(25 * time.Millisecond)
	}

	var lastSeen *time.Time
	if err := hubPool.QueryRow(ctx,
		`SELECT last_seen FROM hs_node WHERE node_id = 'store1'`).Scan(&lastSeen); err != nil {
		t.Fatalf("query hub hs_node last_seen: %v", err)
	}
	if lastSeen == nil {
		t.Error("hub hs_node.last_seen for store1 is NULL after hello")
	}

	var status string
	var group string
	if err := hubPool.QueryRow(ctx,
		`SELECT status, node_group FROM hs_node WHERE node_id = 'hub'`).Scan(&status, &group); err != nil {
		t.Fatalf("query hub self row: %v", err)
	}
	if status != "active" || group != "hub" {
		t.Errorf("hub self row = (%q,%q), want (active,hub)", status, group)
	}

	if err := agentPool.QueryRow(ctx,
		`SELECT status FROM hs_node WHERE node_id = 'store1'`).Scan(&status); err != nil {
		t.Fatalf("query agent self row: %v", err)
	}
	if status != "active" {
		t.Errorf("agent self row status = %q, want active", status)
	}

	cancel()
	for _, ch := range []struct {
		name string
		c    chan error
	}{{"hub", hubErr}, {"agent", agentErr}} {
		select {
		case err := <-ch.c:
			if err != nil {
				t.Errorf("%s Run returned %v, want nil", ch.name, err)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("%s did not shut down", ch.name)
		}
	}
}
