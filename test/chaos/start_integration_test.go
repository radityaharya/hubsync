//go:build integration

package chaos

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/clock"
	"hubsync/internal/hub"
	"hubsync/internal/testutil"
	sqlfs "hubsync/sql"
)

var selfNodeSQL = sqlfs.Must("admin_insert_node.sql")

// logSink keeps the last lines of hub and agent logs (WARN and above) so a
// failing case can print why a batch is stuck. Row contents are never logged
// by the product, so this is safe to print.
type logSink struct {
	mu    sync.Mutex
	lines []string
}

func (s *logSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lines = append(s.lines, strings.Split(strings.TrimRight(string(p), "\n"), "\n")...)
	if len(s.lines) > 400 {
		s.lines = s.lines[len(s.lines)-400:]
	}
	return len(p), nil
}

func (s *logSink) tail(n int) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.lines
	if len(l) > n {
		l = l[len(l)-n:]
	}
	out := make([]string, len(l))
	for i, x := range l {
		if len(x) > 600 {
			x = x[:600] + "..."
		}
		out[i] = x
	}
	return strings.Join(out, "\n")
}

func newSink() (*logSink, *slog.Logger) {
	s := &logSink{}
	return s, slog.New(slog.NewTextHandler(s, &slog.HandlerOptions{Level: slog.LevelWarn}))
}

// startHub is testutil.StartHub with a capturing logger and optional hub
// options.
func startHub(t *testing.T, sink *logSink, lg *slog.Logger, tune func(*hub.Options)) *testutil.Hub {
	t.Helper()
	pool := testutil.NewMigratedDB(t, "hub")
	if _, err := admin.RegisterNode(ctxBG(), pool, "hub", "hub", nil); err != nil && !errors.Is(err, admin.ErrNodeExists) {
		t.Fatalf("register hub node: %v", err)
	}
	pubLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("hub listen: %v", err)
	}
	admLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = pubLn.Close()
		t.Fatalf("hub admin listen: %v", err)
	}
	o := hub.Options{NodeID: "hub", Pool: pool, Logger: lg, Version: "test", Registry: prometheus.NewRegistry()}
	if tune != nil {
		tune(&o)
	}
	srv, err := hub.New(o)
	if err != nil {
		t.Fatalf("hub.New: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(runCtx, pubLn, admLn, nil) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("hub.Run: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Errorf("hub did not stop within 20s")
		}
		_ = pubLn.Close()
		_ = admLn.Close()
	})
	return &testutil.Hub{URL: "http://" + pubLn.Addr().String(), AdminURL: "http://" + admLn.Addr().String(), Pool: pool, Server: srv}
}

// spoke is an agent that can be stopped and restarted, over a database that
// stays.
type spoke struct {
	NodeID string
	Token  string
	Pool   *pgxpool.Pool
	hubURL string
	sink   *logSink
	lg     *slog.Logger
	poll   time.Duration
	clk    clock.Clock // optional (fake clock tests)
	rng    clock.Rand  // optional

	mu     sync.Mutex
	ag     *agent.Agent
	cancel context.CancelFunc
	done   chan error
}

func newSpoke(t *testing.T, h *testutil.Hub, nodeID string, sink *logSink, lg *slog.Logger, poll time.Duration) *spoke {
	t.Helper()
	token, err := admin.RegisterNode(ctxBG(), h.Pool, nodeID, "store", rand.Reader)
	if err != nil {
		t.Fatalf("register %s: %v", nodeID, err)
	}
	pool := testutil.NewMigratedDB(t, nodeID)
	if _, err := pool.Exec(ctxBG(), selfNodeSQL, nodeID, "store", nil, "active"); err != nil {
		t.Fatalf("self node row %s: %v", nodeID, err)
	}
	return &spoke{NodeID: nodeID, Token: token, Pool: pool, hubURL: h.URL, sink: sink, lg: lg, poll: poll}
}

func (s *spoke) start(t testing.TB) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil {
		t.Fatalf("spoke %s already running", s.NodeID)
	}
	hc, err := agent.NewHTTPClient("")
	if err != nil {
		t.Fatalf("http client: %v", err)
	}
	ag, err := agent.New(agent.Options{
		NodeID: s.NodeID, HubURL: s.hubURL, Token: s.Token, HTTPClient: hc, Pool: s.Pool,
		Logger: s.lg, Version: "test", PollInterval: s.poll, Registry: prometheus.NewRegistry(),
		Clock: s.clk, Rand: s.rng,
	})
	if err != nil {
		t.Fatalf("agent.New %s: %v", s.NodeID, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ag.Run(ctx) }()
	s.ag, s.cancel, s.done = ag, cancel, done
}

// stop cancels the agent and waits for Run to return.
func (s *spoke) stop(t testing.TB) {
	t.Helper()
	s.mu.Lock()
	cancel, done := s.cancel, s.done
	s.cancel, s.done = nil, nil
	s.mu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	select {
	case err := <-done:
		_ = err // context.Canceled on shutdown
	case <-time.After(30 * time.Second):
		t.Errorf("agent %s did not stop within 30s", s.NodeID)
	}
}

func (s *spoke) lastHelloOK() bool {
	s.mu.Lock()
	ag := s.ag
	s.mu.Unlock()
	if ag == nil {
		return false
	}
	_, _, ok := ag.LastHello()
	return ok
}

func (s *spoke) hello() (status string, ok bool) {
	s.mu.Lock()
	ag := s.ag
	s.mu.Unlock()
	if ag == nil {
		return "", false
	}
	resp, _, ok := ag.LastHello()
	return resp.NodeStatus, ok
}

func (s *spoke) String() string { return fmt.Sprintf("spoke(%s)", s.NodeID) }
