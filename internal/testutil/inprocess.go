//go:build integration

package testutil

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/clock"
	"hubsync/internal/hub"
	sqlfs "hubsync/sql"
)

var agentSelfRowSQL = sqlfs.Must("admin_insert_node.sql")

const (
	hubStopWait   = 15 * time.Second // hub.Run shutdown grace is 10 s
	agentStopWait = 10 * time.Second
	waitHelloStep = 10 * time.Millisecond
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type hubOpts struct {
	clock clock.Clock
	pool  *pgxpool.Pool
	opts  func(*hub.Options)
}

// HubOption configures StartHub.
type HubOption func(*hubOpts)

// WithHubClock sets the hub's clock.
func WithHubClock(c clock.Clock) HubOption {
	return func(o *hubOpts) { o.clock = c }
}

// WithHubPool uses p instead of a fresh migrated database for the hub.
func WithHubPool(p *pgxpool.Pool) HubOption {
	return func(o *hubOpts) { o.pool = p }
}

// WithHubOptions overrides hub.Options fields for the started hub.
func WithHubOptions(fn func(*hub.Options)) HubOption {
	return func(o *hubOpts) { o.opts = fn }
}

// Hub is a running in-process hub backed by a migrated database.
type Hub struct {
	URL      string // http://127.0.0.1:port (plaintext; tests only)
	AdminURL string
	Pool     *pgxpool.Pool
	Server   *hub.Server
}

// StartHub starts a hub server on 127.0.0.1:0 plaintext listeners in a
// goroutine. t.Cleanup cancels the server context and waits for it to stop.
func StartHub(t testing.TB, opts ...HubOption) *Hub {
	t.Helper()
	var o hubOpts
	for _, f := range opts {
		f(&o)
	}
	pool := o.pool
	if pool == nil {
		pool = NewMigratedDB(t, "hub")
	}

	ctx := context.Background()
	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil && !errors.Is(err, admin.ErrNodeExists) {
		t.Fatalf("testutil: register hub node: %v", err)
	}

	pubLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("testutil: hub public listen: %v", err)
	}
	admLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = pubLn.Close()
		t.Fatalf("testutil: hub admin listen: %v", err)
	}

	hopts := hub.Options{
		NodeID:   "hub",
		Pool:     pool,
		Clock:    o.clock,
		Logger:   discardLogger(),
		Version:  "test",
		Registry: prometheus.NewRegistry(),
	}
	if o.opts != nil {
		o.opts(&hopts)
	}
	srv, err := hub.New(hopts)
	if err != nil {
		_ = pubLn.Close()
		_ = admLn.Close()
		t.Fatalf("testutil: hub.New: %v", err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(runCtx, pubLn, admLn, nil) }()

	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("testutil: hub.Run returned error: %v", err)
			}
		case <-time.After(hubStopWait):
			t.Errorf("testutil: hub did not stop within %s", hubStopWait)
		}
		_ = pubLn.Close()
		_ = admLn.Close()
	})

	return &Hub{
		URL:      "http://" + pubLn.Addr().String(),
		AdminURL: "http://" + admLn.Addr().String(),
		Pool:     pool,
		Server:   srv,
	}
}

type agentOpts struct {
	clock        clock.Clock
	pollInterval time.Duration
	rng          clock.Rand
}

// AgentOption configures StartAgents.
type AgentOption func(*agentOpts)

// WithAgentClock sets the agent's clock.
func WithAgentClock(c clock.Clock) AgentOption {
	return func(o *agentOpts) { o.clock = c }
}

// WithAgentPollInterval sets the delay between successful hellos. Default 50ms.
func WithAgentPollInterval(d time.Duration) AgentOption {
	return func(o *agentOpts) { o.pollInterval = d }
}

// WithAgentRand sets the agent's randomness source for backoff.
func WithAgentRand(r clock.Rand) AgentOption {
	return func(o *agentOpts) { o.rng = r }
}

// Agent is a running in-process spoke agent with its own migrated database.
type Agent struct {
	NodeID string // "store1".."storeN"
	Token  string
	Pool   *pgxpool.Pool // own fresh DB per agent: NewMigratedDB(t, NodeID)
	Agent  *agent.Agent
}

// StartAgents registers n nodes (store1..storeN) on h, gives each a fresh
// migrated database, and starts agent.Run in a goroutine. t.Cleanup cancels
// the agents, waits for their goroutines to return, then closes their pools.
func StartAgents(t testing.TB, h *Hub, n int, opts ...AgentOption) []*Agent {
	t.Helper()
	if h == nil {
		t.Fatal("testutil: StartAgents: nil hub")
	}
	if n < 0 {
		t.Fatalf("testutil: StartAgents: negative count %d", n)
	}
	var o agentOpts
	for _, f := range opts {
		f(&o)
	}
	poll := o.pollInterval
	if poll <= 0 {
		poll = 50 * time.Millisecond
	}
	httpClient, err := agent.NewHTTPClient("")
	if err != nil {
		t.Fatalf("testutil: agent HTTP client: %v", err)
	}

	agents := make([]*Agent, 0, n)
	runners := make([]*agent.Agent, 0, n)
	dones := make([]chan error, 0, n)
	for i := 1; i <= n; i++ {
		nodeID := fmt.Sprintf("store%d", i)
		token, err := admin.RegisterNode(context.Background(), h.Pool, nodeID, "store", rand.Reader)
		if err != nil {
			t.Fatalf("testutil: register %s on hub: %v", nodeID, err)
		}
		pool := NewMigratedDB(t, nodeID)
		if _, err := pool.Exec(context.Background(), agentSelfRowSQL, nodeID, "store", nil, "active"); err != nil {
			t.Fatalf("testutil: insert %s self node row: %v", nodeID, err)
		}
		runner, err := agent.New(agent.Options{
			NodeID:       nodeID,
			HubURL:       h.URL,
			Token:        token,
			HTTPClient:   httpClient,
			Pool:         pool,
			Clock:        o.clock,
			Rand:         o.rng,
			Logger:       discardLogger(),
			Version:      "test",
			PollInterval: poll,
			Registry:     prometheus.NewRegistry(),
		})
		if err != nil {
			t.Fatalf("testutil: agent.New %s: %v", nodeID, err)
		}
		agents = append(agents, &Agent{
			NodeID: nodeID,
			Token:  token,
			Pool:   pool,
			Agent:  runner,
		})
		runners = append(runners, runner)
		dones = append(dones, make(chan error, 1))
	}

	runCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		for i, a := range agents {
			select {
			case err := <-dones[i]:
				if err != nil {
					t.Errorf("testutil: agent %s.Run: %v", a.NodeID, err)
				}
			case <-time.After(agentStopWait):
				t.Errorf("testutil: agent %s did not stop within %s", a.NodeID, agentStopWait)
			}
		}
		httpClient.CloseIdleConnections()
		for _, a := range agents {
			a.Pool.Close()
		}
	})

	for i, runner := range runners {
		done := dones[i]
		go func() { done <- runner.Run(runCtx) }()
	}
	return agents
}

// WaitHello blocks until every agent has a successful hello, or fails t after
// timeout.
func WaitHello(t testing.TB, timeout time.Duration, agents ...*Agent) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var missing []string
		for _, a := range agents {
			if a == nil || a.Agent == nil {
				missing = append(missing, "<nil>")
				continue
			}
			if _, _, ok := a.Agent.LastHello(); !ok {
				missing = append(missing, a.NodeID)
			}
		}
		if len(missing) == 0 {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("testutil: WaitHello: no successful hello from %s within %s",
				strings.Join(missing, ", "), timeout)
		}
		time.Sleep(waitHelloStep)
	}
}
