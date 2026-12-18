//go:build integration

package tlscheck

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/hub"
	"hubsync/internal/testutil"
	sqlfs "hubsync/sql"
)

var insertNodeSQL = sqlfs.Must("admin_insert_node.sql")

var (
	binDir  string
	binOnce sync.Once
	binPath string
	binErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if binDir != "" {
		_ = os.RemoveAll(binDir)
	}
	os.Exit(code)
}

func repoRoot() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..")
}

// hubsyncBin builds the working tree's hubsync binary once per test run.
func hubsyncBin(t testing.TB) string {
	t.Helper()
	binOnce.Do(func() {
		var err error
		binDir, err = os.MkdirTemp("", "hubsync-tlscheck-bin-")
		if err != nil {
			binErr = err
			return
		}
		binPath = filepath.Join(binDir, "hubsync")
		cmd := exec.Command("go", "build", "-o", binPath, "./cmd/hubsync") //nolint:gosec // fixed arguments
		cmd.Dir = repoRoot()
		if out, err := cmd.CombinedOutput(); err != nil {
			binErr = fmt.Errorf("go build: %v\n%s", err, out)
		}
	})
	if binErr != nil {
		t.Fatalf("build hubsync: %v", binErr)
	}
	return binPath
}

const (
	// Below the Linux ephemeral range (32768..60999). Disjoint from test/ha
	// (29930..29933) and the other process-based suites so they can run in
	// parallel on one host; HS_TLSCHECK_PORT_BASE moves this block.
	tlscheckPortBaseEnv     = "HS_TLSCHECK_PORT_BASE"
	tlscheckDefaultPortBase = 30520
	tlscheckPortCount       = 256
)

func newTlscheckPortAllocator() *testutil.PortAllocator {
	return testutil.NewPortAllocator(tlscheckPortBaseEnv, tlscheckDefaultPortBase, tlscheckPortCount)
}

var tlscheckPorts = newTlscheckPortAllocator()

func freePort(t testing.TB) int {
	t.Helper()
	port, err := tlscheckPorts.Allocate()
	if err != nil {
		t.Fatalf("allocate test port: %v", err)
	}
	return port
}

// ---- processes ----------------------------------------------------------------

type proc struct {
	name string
	cmd  *exec.Cmd
	done chan error
	log  string
}

func startProc(t testing.TB, dir, name string, args ...string) *proc {
	t.Helper()
	logPath := filepath.Join(dir, name+".log")
	lf, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(hubsyncBin(t), args...) //nolint:gosec // binary built by this package
	cmd.Stdout = lf
	cmd.Stderr = lf
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")}
	if err := cmd.Start(); err != nil {
		_ = lf.Close()
		t.Fatalf("start %s: %v", name, err)
	}
	p := &proc{name: name, cmd: cmd, done: make(chan error, 1), log: logPath}
	go func() {
		err := cmd.Wait()
		_ = lf.Close()
		p.done <- err
	}()
	t.Cleanup(p.kill)
	return p
}

func (p *proc) exited() (bool, error) {
	select {
	case err := <-p.done:
		p.done <- err
		return true, err
	default:
		return false, nil
	}
}

// stop sends SIGTERM and waits for exit, returning the exit error.
func (p *proc) stop(t testing.TB) {
	t.Helper()
	if ok, _ := p.exited(); ok {
		return
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case err := <-p.done:
		p.done <- err
	case <-time.After(30 * time.Second):
		_ = p.cmd.Process.Kill()
		t.Errorf("%s did not stop within 30s of SIGTERM", p.name)
	}
}

func (p *proc) kill() {
	if ok, _ := p.exited(); ok {
		return
	}
	_ = p.cmd.Process.Kill()
	if err := <-p.done; err != nil {
		_ = err // killed on purpose: the exit error is expected
	}
}

func (p *proc) logText() string {
	b, _ := os.ReadFile(p.log)
	return string(b)
}

// waitExit waits for the process to exit by itself and returns its error.
func (p *proc) waitExit(t testing.TB, timeout time.Duration) error {
	t.Helper()
	select {
	case err := <-p.done:
		p.done <- err
		return err
	case <-time.After(timeout):
		t.Fatalf("%s still running after %s\n%s", p.name, timeout, tailLines(p.logText(), 15))
		return nil
	}
}

func tailLines(s string, n int) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

func waitFor(t testing.TB, timeout time.Duration, what string, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ok, detail := cond()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout after %s waiting for %s: %s", timeout, what, detail)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func httpStatus(url string) int {
	c := &http.Client{Timeout: 2 * time.Second}
	resp, err := c.Get(url) //nolint:noctx // loopback helper
	if err != nil {
		return 0
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

// ---- hub process ----------------------------------------------------------------

// hubProc is a real `hubsync hub` process serving TLS from files in dir.
type hubProc struct {
	*proc
	dir       string
	dsn       string
	port      int
	adminPort int
	certFile  string
	keyFile   string
	// consolePort, when non-zero, serves the console on its own listener
	// (it uses the hub TLS configuration).
	consolePort int
	// clientCAFile enables hub mTLS when non-empty.
	clientCAFile string
}

func (h *hubProc) addr() string { return fmt.Sprintf("127.0.0.1:%d", h.port) }
func (h *hubProc) url() string  { return "https://" + h.addr() }

func hubConfigYAML(h *hubProc) string {
	console := "  console:\n    enabled: false\n"
	if h.consolePort != 0 {
		console = fmt.Sprintf("  console:\n    enabled: true\n    listen: 127.0.0.1:%d\n", h.consolePort)
	}
	clientCA := ""
	if h.clientCAFile != "" {
		clientCA = "  tls_client_ca_file: " + h.clientCAFile + "\n"
	}
	return fmt.Sprintf(`node_id: hub
role: hub
database_url: %s
log: { level: info, format: text }
hub:
  listen: %s
  admin_listen: 127.0.0.1:%d
  tls_cert_file: %s
  tls_key_file: %s
%s%s`, h.dsn, h.addr(), h.adminPort, h.certFile, h.keyFile, clientCA, console)
}

func newHubProc(t testing.TB, dir, dsn, certFile, keyFile string) *hubProc {
	t.Helper()
	return &hubProc{dir: dir, dsn: dsn, port: freePort(t), adminPort: freePort(t), certFile: certFile, keyFile: keyFile}
}

// start launches the process (once per call; the logfile accumulates across
// restarts) and, when wait is true, blocks until /readyz on the admin listener
// answers 200.
func (h *hubProc) start(t testing.TB, name string, wait bool) {
	t.Helper()
	cfg := writeFile(t, h.dir, "hub.yaml", []byte(hubConfigYAML(h)), 0o600)
	h.proc = startProc(t, h.dir, name, "hub", "--config", cfg)
	if !wait {
		return
	}
	waitFor(t, 90*time.Second, "hub /readyz", func() (bool, string) {
		if ok, err := h.exited(); ok {
			return false, fmt.Sprintf("hub exited: %v\n%s", err, tailLines(h.logText(), 15))
		}
		c := httpStatus(fmt.Sprintf("http://127.0.0.1:%d/readyz", h.adminPort))
		return c == 200, fmt.Sprintf("status %d", c)
	})
}

// ---- agent process --------------------------------------------------------------

type agentProc struct {
	*proc
	dir            string
	nodeID         string
	dsn            string
	hubURL         string
	tokenFile      string
	caFile         string
	clientCertFile string
	clientKeyFile  string
	adminPort      int
}

func agentConfigYAML(a *agentProc) string {
	ca := ""
	if a.caFile != "" {
		ca = "  tls_ca_file: " + a.caFile + "\n"
	}
	if a.clientCertFile != "" {
		ca += "  tls_client_cert_file: " + a.clientCertFile + "\n"
		ca += "  tls_client_key_file: " + a.clientKeyFile + "\n"
	}
	return fmt.Sprintf(`node_id: %s
role: agent
database_url: %s
log: { level: info, format: text }
agent:
  hub_url: %s
  token_file: %s
%s  admin_listen: 127.0.0.1:%d
  poll_interval: 200ms
`, a.nodeID, a.dsn, a.hubURL, a.tokenFile, ca, a.adminPort)
}

func (a *agentProc) start(t testing.TB, name string) {
	t.Helper()
	cfg := writeFile(t, a.dir, a.nodeID+".yaml", []byte(agentConfigYAML(a)), 0o600)
	a.proc = startProc(t, a.dir, name, "agent", "--config", cfg)
}

// ---- hub database ---------------------------------------------------------------

// hubDB returns a migrated hub database pool and its DSN.
func hubDB(t testing.TB) (*pgxpool.Pool, string) {
	t.Helper()
	pool := testutil.NewMigratedDB(t, "hub")
	return pool, testutil.DSN(t, pool)
}

// registerNode registers a store node on the hub and returns its token.
func registerNode(t testing.TB, hubPool *pgxpool.Pool, nodeID string) string {
	t.Helper()
	tok, err := admin.RegisterNode(context.Background(), hubPool, nodeID, "store", rand.Reader)
	if err != nil {
		t.Fatalf("register %s: %v", nodeID, err)
	}
	return tok
}

func lastSeen(t testing.TB, hubPool *pgxpool.Pool, nodeID string) time.Time {
	t.Helper()
	var ts *time.Time
	if err := hubPool.QueryRow(context.Background(), `SELECT last_seen FROM hs_node WHERE node_id = $1`, nodeID).Scan(&ts); err != nil {
		t.Fatal(err)
	}
	if ts == nil {
		return time.Time{}
	}
	return *ts
}

// ---- in-process hub over TLS -----------------------------------------------------

// tlsHub is a real hub.Server (real handler, real auth, real database) served
// with the same TLS settings the hub binary uses.
type tlsHub struct {
	URL    string
	Addr   string
	cancel context.CancelFunc
	done   chan error
}

// startHubServer serves hub.Server on ln. tlsConf nil serves plaintext.
func startHubServer(t testing.TB, pool *pgxpool.Pool, ln net.Listener, tlsConf *tls.Config) *tlsHub {
	t.Helper()
	admLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := hub.New(hub.Options{
		NodeID:   "hub",
		Pool:     pool,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Version:  "test",
		Registry: prometheus.NewRegistry(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &tlsHub{Addr: ln.Addr().String(), cancel: cancel, done: make(chan error, 1)}
	scheme := "https"
	if tlsConf == nil {
		scheme = "http"
	}
	h.URL = scheme + "://" + h.Addr
	go func() { h.done <- srv.Run(ctx, ln, admLn, tlsConf) }()
	t.Cleanup(func() { h.stop(t) })
	return h
}

func (h *tlsHub) stop(t testing.TB) {
	h.cancel()
	select {
	case err := <-h.done:
		h.done <- err
	case <-time.After(20 * time.Second):
		t.Errorf("hub server did not stop")
	}
}

func listen(t testing.TB) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

// ---- connection spy --------------------------------------------------------------

// spyListener records, per accepted TCP connection, whether the client's first
// byte is a TLS handshake record (0x16) or anything else (plaintext HTTP).
type spyListener struct {
	net.Listener
	mu        sync.Mutex
	accepted  int
	tlsFirst  int
	plaintext int
	firsts    []string
}

func (s *spyListener) Accept() (net.Conn, error) {
	c, err := s.Listener.Accept()
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.accepted++
	s.mu.Unlock()
	return &spyConn{Conn: c, s: s}, nil
}

func (s *spyListener) counts() (accepted, tlsFirst, plaintext int, firsts []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.accepted, s.tlsFirst, s.plaintext, append([]string(nil), s.firsts...)
}

type spyConn struct {
	net.Conn
	s    *spyListener
	once sync.Once
}

func (c *spyConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.once.Do(func() {
			c.s.mu.Lock()
			defer c.s.mu.Unlock()
			if p[0] == 0x16 {
				c.s.tlsFirst++
				return
			}
			c.s.plaintext++
			end := n
			if end > 24 {
				end = 24
			}
			c.s.firsts = append(c.s.firsts, fmt.Sprintf("%q", p[:end]))
		})
	}
	return n, err
}

// ---- agent helpers -----------------------------------------------------------------

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type fastSleeper struct{ d time.Duration }

func (f fastSleeper) Sleep(ctx context.Context, _ time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(f.d):
		return nil
	}
}

// helloOnce builds the agent exactly as `hubsync agent` does (NewHTTPClient
// with the tls_ca_file) and makes one POST /v1/hello.
func helloOnce(t testing.TB, hubURL, caFile, token string) error {
	t.Helper()
	client, err := agent.NewHTTPClient(caFile)
	if err != nil {
		return err
	}
	defer client.CloseIdleConnections()
	a, err := agent.New(agent.Options{
		NodeID:     "store1",
		HubURL:     hubURL,
		Token:      token,
		HTTPClient: client,
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		Version:    "test",
		Registry:   prometheus.NewRegistry(),
	})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, err = a.Hello(ctx)
	return err
}

func mustContain(t testing.TB, what, got string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(got, w) {
			t.Errorf("%s = %q, want it to contain %q", what, got, w)
		}
	}
}

func isExitedBySignal(err error, sig syscall.Signal) bool {
	var ee *exec.ExitError
	if !errors.As(err, &ee) {
		return false
	}
	ws, ok := ee.Sys().(syscall.WaitStatus)
	return ok && ws.Signaled() && ws.Signal() == sig
}
