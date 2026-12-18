//go:build integration

package chaos

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/testutil"
)

// Process chaos: the real hubsync binary as separate OS processes (hub and
// agents), killed with SIGKILL at random points while writers run.

const procSyncYAML = `version: 1
channels:
  catalog:
    priority: 10
    max_rows: 500
  trading:
    priority: 20
    max_rows: 100
  stocktake:
    priority: 90
    max_rows: 5000
tables:
  public.product:
    channel: catalog
    capture: row
  public.sale:
    channel: trading
    capture: row
  public.stocktake_line:
    channel: stocktake
    capture: statement
routes:
  - tables: [public.product]
    flows: [hub->store]
  - tables: [public.sale, public.stocktake_line]
    flows: [store->hub]
`

var procDDL = []string{
	`CREATE TABLE public.product (product_id bigint PRIMARY KEY, sku text NOT NULL, name text NOT NULL)`,
	`CREATE TABLE public.sale (store_id text NOT NULL, sale_id bigint NOT NULL, qty int NOT NULL, total bigint NOT NULL, PRIMARY KEY (store_id, sale_id))`,
	`CREATE TABLE public.stocktake_line (store_id text NOT NULL, count_id bigint NOT NULL, line_no int NOT NULL, qty int NOT NULL, PRIMARY KEY (store_id, count_id, line_no))`,
}

var (
	binOnce sync.Once
	binErr  error
	binPath string
)

func repoRoot() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..")
}

func hubsyncBin(t testing.TB) string {
	t.Helper()
	binOnce.Do(func() {
		dir, err := os.MkdirTemp("", "hubsync-chaos-bin-")
		if err != nil {
			binErr = err
			return
		}
		binPath = filepath.Join(dir, "hubsync")
		cmd := exec.Command("go", "build", "-o", binPath, "./cmd/hubsync") //nolint:gosec // fixed arguments
		cmd.Dir = repoRoot()
		out, err := cmd.CombinedOutput()
		if err != nil {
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
	// parallel on one host; HS_CHAOS_PORT_BASE moves this block.
	chaosPortBaseEnv     = "HS_CHAOS_PORT_BASE"
	chaosDefaultPortBase = 30260
	chaosPortCount       = 256
)

func newChaosPortAllocator() *testutil.PortAllocator {
	return testutil.NewPortAllocator(chaosPortBaseEnv, chaosDefaultPortBase, chaosPortCount)
}

var chaosPorts = newChaosPortAllocator()

func freePort(t testing.TB) int {
	t.Helper()
	port, err := chaosPorts.Allocate()
	if err != nil {
		t.Fatalf("allocate test port: %v", err)
	}
	return port
}

type proc struct {
	name string
	cmd  *exec.Cmd
	done chan error
	log  string
}

func startProc(t testing.TB, logDir, name, bin string, args ...string) *proc {
	t.Helper()
	logPath := filepath.Join(logDir, name+".log")
	lf, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open log: %v", err)
	}
	_, _ = fmt.Fprintf(lf, "---- start %s %s\n", name, strings.Join(args, " "))
	cmd := exec.Command(bin, args...) //nolint:gosec // test binary built by this package
	cmd.Stdout, cmd.Stderr = lf, lf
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
	t.Cleanup(p.kill9)
	return p
}

// kill9 sends SIGKILL and waits for the process to be reaped.
func (p *proc) kill9() {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return
	}
	select {
	case err := <-p.done:
		p.done <- err
	default:
		_ = p.cmd.Process.Signal(syscall.SIGKILL)
		err := <-p.done
		p.done <- err
	}
}

func (p *proc) exited() bool {
	select {
	case err := <-p.done:
		p.done <- err
		return true
	default:
		return false
	}
}

func (p *proc) logText() string { b, _ := os.ReadFile(p.log); return string(b) }

func logLines(path string, needles ...string) []string {
	b, _ := os.ReadFile(path)
	var out []string
next:
	for _, l := range strings.Split(string(b), "\n") {
		for _, n := range needles {
			if !strings.Contains(l, n) {
				continue next
			}
		}
		out = append(out, l)
	}
	return out
}

// cliRun keeps stdout and stderr apart: stdout carries command results such as
// a newly registered node token, while audit and error lines go to stderr.
func cliRun(t testing.TB, bin string, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	const timeout = 3 * time.Minute
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...) //nolint:gosec // test binary
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")}
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	err := cmd.Run()
	if err != nil {
		if ctx.Err() != nil {
			// Do not print stdout here: it may carry a node token.
			t.Fatalf("hubsync %s: timed out after %s (%v)\nstderr:\n%s",
				strings.Join(args, " "), timeout, ctx.Err(), strings.TrimSpace(errOut.String()))
		}
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			code = ee.ExitCode()
		} else {
			t.Fatalf("run %s %v: %v\nstderr:\n%s",
				bin, args, err, strings.TrimSpace(errOut.String()))
		}
	}
	return strings.TrimSpace(out.String()), strings.TrimSpace(errOut.String()), code
}

func mustCLI(t testing.TB, bin string, args ...string) string {
	t.Helper()
	out, errOut, code := cliRun(t, bin, args...)
	if code != 0 {
		t.Fatalf("hubsync %s: exit %d\nstdout:\n%s\nstderr:\n%s", strings.Join(args, " "), code, out, errOut)
	}
	return out
}

func httpCode(url string) int {
	c := &http.Client{Timeout: 2 * time.Second}
	resp, err := c.Get(url) //nolint:noctx // loopback helper
	if err != nil {
		return 0
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

// ---- Postgres ----------------------------------------------------------------

// pgServer is a Postgres server the test can restart: a dedicated container
// (docker), or the shared test server when restart is not needed.
type pgServer struct {
	dsn       string // server DSN (database postgres)
	container string // empty for the shared server
}

func sharedPG(t testing.TB) *pgServer {
	t.Helper()
	dsn := os.Getenv("HS_PG_DSN")
	if dsn == "" {
		t.Skip("HS_PG_DSN not set (run through make itest-shared)")
	}
	return &pgServer{dsn: dsn}
}

// dedicatedPG starts a throwaway Postgres container without tmpfs, so its data
// survives docker stop/start/kill.
func dedicatedPG(t *testing.T) *pgServer {
	t.Helper()
	port := freePort(t) // a fixed port can collide with other containers on a shared host
	name := fmt.Sprintf("hubsync-chaos-pg-%d", port)
	_ = exec.Command("docker", "rm", "-f", "-v", name).Run()                                                      //nolint:gosec // test: container name from a port number
	out, err := exec.Command("docker", "run", "-d", "--name", name, "-p", fmt.Sprintf("127.0.0.1:%d:5432", port), //nolint:gosec // test
		"-e", "POSTGRES_USER=postgres", "-e", "POSTGRES_PASSWORD=postgres", "-e", "POSTGRES_DB=postgres",
		"postgres:"+testutil.PGVersion()+"-alpine", "-c", "max_connections=300").CombinedOutput()
	if err != nil {
		t.Fatalf("cannot start a dedicated Postgres container on port %d: %v\n%s", port, err, out)
	}
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", "-v", name).Run() }) //nolint:gosec // test: container name from a port number
	s := &pgServer{container: name, dsn: fmt.Sprintf("postgres://postgres:postgres@127.0.0.1:%d/postgres?sslmode=disable", port)}
	s.waitReady(t, 90*time.Second)
	return s
}

func (s *pgServer) waitReady(t testing.TB, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		c, err := pgx.Connect(ctx, s.dsn)
		if err == nil {
			err = c.Ping(ctx)
			_ = c.Close(ctx)
		}
		cancel()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("postgres not ready after %s: %v", timeout, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// restart stops (crash=false: SIGTERM, fast shutdown) or kills (crash=true:
// SIGKILL, crash recovery on start) the server and starts it again.
func (s *pgServer) restart(t testing.TB, crash bool) {
	t.Helper()
	stop := []string{"stop", "-t", "10", s.container}
	if crash {
		stop = []string{"kill", s.container}
	}
	if out, err := exec.Command("docker", stop...).CombinedOutput(); err != nil { //nolint:gosec // test
		t.Fatalf("docker %v: %v\n%s", stop, err, out)
	}
	if out, err := exec.Command("docker", "start", s.container).CombinedOutput(); err != nil { //nolint:gosec // test
		t.Fatalf("docker start: %v\n%s", err, out)
	}
	s.waitReady(t, 120*time.Second)
}

func (s *pgServer) newDB(t testing.TB) (name, dsn string) {
	t.Helper()
	b := make([]byte, 6)
	for i := range b {
		b[i] = "abcdefghijklmnopqrstuvwxyz0123456789"[rand.IntN(36)]
	}
	name = "hs_chaos_" + string(b)
	ctx := context.Background()
	c, err := pgx.Connect(ctx, s.dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = c.Close(ctx) }()
	if _, err := c.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatalf("create database: %v", err)
	}
	dsn = strings.Replace(s.dsn, "/postgres?", "/"+name+"?", 1)
	t.Cleanup(func() {
		cc, err := pgx.Connect(context.Background(), s.dsn)
		if err != nil {
			return
		}
		defer func() { _ = cc.Close(context.Background()) }()
		_, _ = cc.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
	})
	return name, dsn
}

// ---- fleet --------------------------------------------------------------------

type pnode struct {
	id, dsn, cfg, token string
	pool                *pgxpool.Pool
	proc                *proc
	// writer state
	done atomic.Int64 // last fully completed iteration
	stop atomic.Bool  // checked between iterations: an iteration is never cut short
	wg   sync.WaitGroup
}

type pfleet struct {
	t       *testing.T
	bin     string
	logDir  string
	hubPort int
	admPort int
	hub     *pnode
	spokes  []*pnode
	rng     *rand.Rand
	lines   int // rows per stocktake statement
}

func (f *pfleet) hubURL() string { return fmt.Sprintf("http://127.0.0.1:%d", f.hubPort) }
func (f *pfleet) admURL() string { return fmt.Sprintf("http://127.0.0.1:%d", f.admPort) }

func chaosSeed(t testing.TB) uint64 {
	seed := uint64(time.Now().UnixNano())
	if v := os.Getenv("HS_CHAOS_SEED"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			seed = n
		}
	}
	t.Logf("chaos seed %d (HS_CHAOS_SEED=%d to replay the kill schedule)", seed, seed)
	return seed
}

// newPFleet builds hub and nspokes spokes as real processes. hubPG hosts the
// hub database, spokePG the spoke databases.
func newPFleet(t *testing.T, hubPG, spokePG *pgServer, nspokes, lines int) *pfleet {
	t.Helper()
	bin := hubsyncBin(t)
	logDir := os.Getenv("HS_CHAOS_LOG_DIR")
	if logDir == "" {
		logDir = t.TempDir()
	} else {
		logDir = filepath.Join(logDir, strings.ReplaceAll(t.Name(), "/", "_"))
		_ = os.MkdirAll(logDir, 0o755) //nolint:gosec // test-only path from an env override
	}
	f := &pfleet{t: t, bin: bin, logDir: logDir, hubPort: freePort(t), admPort: freePort(t),
		rng: rand.New(rand.NewPCG(chaosSeed(t), 7)), lines: lines}
	_, hubDSN := hubPG.newDB(t)
	f.hub = &pnode{id: "hub", dsn: hubDSN}
	for i := 1; i <= nspokes; i++ {
		_, dsn := spokePG.newDB(t)
		f.spokes = append(f.spokes, &pnode{id: fmt.Sprintf("store-%d", i), dsn: dsn})
	}
	t.Cleanup(func() {
		if t.Failed() {
			f.dumpLogs()
		}
	})
	all := append([]*pnode{f.hub}, f.spokes...)
	for _, n := range all {
		p := openPool(t, n.dsn)
		for _, ddl := range procDDL {
			mustExec(t, p, ddl)
		}
		p.Close()
	}
	f.hub.cfg = filepath.Join(logDir, "hub.yaml")
	mustWrite(t, f.hub.cfg, fmt.Sprintf(`node_id: hub
role: hub
database_url: %s
log: { level: info, format: text }
hub:
  listen: 127.0.0.1:%d
  admin_listen: 127.0.0.1:%d
  insecure_plaintext: true
`, f.hub.dsn, f.hubPort, f.admPort))
	mustCLI(t, bin, "admin", "init", "--config", f.hub.cfg)
	syncPath := filepath.Join(logDir, "sync.yaml")
	mustWrite(t, syncPath, procSyncYAML)
	mustCLI(t, bin, "admin", "apply", "--file", syncPath, "--confirm", "--config", f.hub.cfg)
	mustCLI(t, bin, "admin", "capture", "install", "--all", "--config", f.hub.cfg)
	for _, s := range f.spokes {
		s.token = strings.TrimSpace(mustCLI(t, bin, "admin", "node", "register", "--node", s.id, "--group", "store", "--config", f.hub.cfg))
		tokenFile := filepath.Join(logDir, s.id+".token")
		mustWrite(t, tokenFile, s.token+"\n")
		s.cfg = filepath.Join(logDir, s.id+".yaml")
		mustWrite(t, s.cfg, fmt.Sprintf(`node_id: %s
role: agent
database_url: %s
log: { level: info, format: text }
agent:
  hub_url: %s
  token_file: %s
  insecure_plaintext: true
  admin_listen: 127.0.0.1:0
  poll_interval: 300ms
  max_parallel_channels: 2
`, s.id, s.dsn, f.hubURL(), tokenFile))
		mustCLI(t, bin, "admin", "init", "--config", s.cfg)
	}
	for _, n := range all {
		n.pool = openPool(t, n.dsn)
	}
	f.startHub()
	for _, s := range f.spokes {
		f.startAgent(s)
	}
	waitFor(t, 2*time.Minute, "spokes active", func() (bool, string) {
		for _, s := range f.spokes {
			var st string
			if err := f.hub.pool.QueryRow(ctxBG(), `SELECT status FROM hs_node WHERE node_id = $1`, s.id).Scan(&st); err != nil || st != "active" {
				return false, fmt.Sprintf("%s status=%q err=%v", s.id, st, err)
			}
		}
		return true, ""
	})
	for _, s := range f.spokes {
		mustCLI(t, bin, "admin", "capture", "install", "--all", "--config", s.cfg)
		mustCLI(t, bin, "admin", "capture", "verify", "--config", s.cfg)
	}
	return f
}

func mustWrite(t testing.TB, path, content string) {
	t.Helper()
	_ = os.Remove(path)                                                //nolint:gosec // test-only path
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil { //nolint:gosec // test-only path
		t.Fatal(err)
	}
}

func openPool(t testing.TB, dsn string) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 8
	p, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("open pool: %v", err)
	}
	t.Cleanup(p.Close)
	return p
}

func (f *pfleet) startHub() {
	f.t.Helper()
	f.hub.proc = startProc(f.t, f.logDir, "hub", f.bin, "hub", "--config", f.hub.cfg)
	waitFor(f.t, 90*time.Second, "hub /readyz", func() (bool, string) {
		if f.hub.proc.exited() {
			return false, "hub exited:\n" + tailStr(f.hub.proc.logText(), 15)
		}
		c := httpCode(f.admURL() + "/readyz")
		return c == 200, fmt.Sprintf("status %d", c)
	})
}

func (f *pfleet) startAgent(s *pnode) {
	f.t.Helper()
	s.proc = startProc(f.t, f.logDir, "agent-"+s.id, f.bin, "agent", "--config", s.cfg)
}

func tailStr(s string, n int) string {
	l := strings.Split(strings.TrimSpace(s), "\n")
	if len(l) > n {
		l = l[len(l)-n:]
	}
	return strings.Join(l, "\n")
}

func (f *pfleet) dumpLogs() {
	files, _ := filepath.Glob(filepath.Join(f.logDir, "*.log"))
	for _, p := range files {
		b, _ := os.ReadFile(p)
		f.t.Logf("---- %s (last 25 lines)\n%s", filepath.Base(p), tailStr(string(b), 25))
	}
}

// ---- writers ------------------------------------------------------------------

// retry runs fn until it succeeds or ctx ends; every statement is idempotent,
// so a retry after an ambiguous failure (connection lost around the commit) is
// safe.
func retry(ctx context.Context, fn func(ctx context.Context) error) error {
	for {
		cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := fn(cctx)
		cancel()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// startSpokeWriter runs the deterministic idempotent workload on one spoke:
// iteration n inserts sale n, updates n-1 every 3rd, deletes n-5 every 11th and
// inserts a stocktake statement every 5th.
func (f *pfleet) startSpokeWriter(s *pnode, pause time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	s.wg.Add(1)
	lines := f.lines
	go func() {
		defer s.wg.Done()
		defer cancel()
		for n := int64(1); ctx.Err() == nil && !s.stop.Load(); n++ {
			steps := []func(context.Context) error{
				func(c context.Context) error {
					_, err := s.pool.Exec(c, `INSERT INTO public.sale VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`, s.id, n, n%7+1, n*100)
					return err
				},
			}
			if n%3 == 0 {
				steps = append(steps, func(c context.Context) error {
					_, err := s.pool.Exec(c, `UPDATE public.sale SET qty = $3 WHERE store_id = $1 AND sale_id = $2`, s.id, n-1, int(n%5)+20)
					return err
				})
			}
			if n%11 == 0 {
				steps = append(steps, func(c context.Context) error {
					_, err := s.pool.Exec(c, `DELETE FROM public.sale WHERE store_id = $1 AND sale_id = $2`, s.id, n-5)
					return err
				})
			}
			if n%5 == 0 {
				steps = append(steps, func(c context.Context) error {
					_, err := s.pool.Exec(c, `INSERT INTO public.stocktake_line SELECT $1, $2, g, g * 2 FROM generate_series(1, $3::int) g ON CONFLICT DO NOTHING`, s.id, n, lines)
					return err
				})
			}
			for _, st := range steps {
				if retry(ctx, st) != nil {
					return
				}
			}
			s.done.Store(n)
			time.Sleep(pause)
		}
	}()
}

// startHubWriter writes the hub-to-spoke catalog the same idempotent way.
func (f *pfleet) startHubWriter(pause time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	h := f.hub
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		defer cancel()
		for n := int64(1); ctx.Err() == nil && !h.stop.Load(); n++ {
			steps := []func(context.Context) error{
				func(c context.Context) error {
					_, err := h.pool.Exec(c, `INSERT INTO public.product VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, n, fmt.Sprintf("sku-%d", n), fmt.Sprintf("name-%d", n))
					return err
				},
			}
			if n%4 == 0 {
				steps = append(steps, func(c context.Context) error {
					_, err := h.pool.Exec(c, `UPDATE public.product SET name = $2 WHERE product_id = $1`, n-1, fmt.Sprintf("name-%d-v2", n-1))
					return err
				})
			}
			if n%13 == 0 {
				steps = append(steps, func(c context.Context) error {
					_, err := h.pool.Exec(c, `DELETE FROM public.product WHERE product_id = $1`, n-6)
					return err
				})
			}
			for _, st := range steps {
				if retry(ctx, st) != nil {
					return
				}
			}
			h.done.Store(n)
			time.Sleep(pause)
		}
	}()
}

func (n *pnode) stopWriter() {
	n.stop.Store(true)
	n.wg.Wait()
}

// ---- convergence --------------------------------------------------------------

func (f *pfleet) expectations() (products int64, sales map[string]int64, lines map[string]int64) {
	h := f.hub.done.Load()
	products = h - h/13
	sales, lines = map[string]int64{}, map[string]int64{}
	for _, s := range f.spokes {
		n := s.done.Load()
		sales[s.id] = n - n/11
		lines[s.id] = (n / 5) * int64(f.lines)
	}
	return
}

// finish stops the writers, waits until every node holds exactly what the
// writers completed, then runs `admin verify` for every table and node and
// checks nothing is stuck.
func (f *pfleet) finish(timeout time.Duration, hubWrites bool) {
	t := f.t
	t.Helper()
	for _, s := range f.spokes {
		s.stopWriter()
	}
	f.hub.stopWriter()
	products, sales, lines := f.expectations()
	waitFor(t, timeout, "all nodes hold what the writers wrote", func() (bool, string) {
		for _, s := range f.spokes {
			var n int64
			if err := s.pool.QueryRow(ctxBG(), `SELECT count(*) FROM public.sale`).Scan(&n); err != nil {
				return false, err.Error()
			}
			if n != sales[s.id] {
				return false, fmt.Sprintf("%s local sales %d want %d", s.id, n, sales[s.id])
			}
			var hn, hl, sl int64
			_ = f.hub.pool.QueryRow(ctxBG(), `SELECT count(*) FROM public.sale WHERE store_id = $1`, s.id).Scan(&hn)
			if hn != sales[s.id] {
				return false, fmt.Sprintf("hub sales of %s %d want %d", s.id, hn, sales[s.id])
			}
			_ = f.hub.pool.QueryRow(ctxBG(), `SELECT count(*) FROM public.stocktake_line WHERE store_id = $1`, s.id).Scan(&hl)
			_ = s.pool.QueryRow(ctxBG(), `SELECT count(*) FROM public.stocktake_line`).Scan(&sl)
			if hl != lines[s.id] || sl != lines[s.id] {
				return false, fmt.Sprintf("%s stocktake lines hub %d spoke %d want %d", s.id, hl, sl, lines[s.id])
			}
			if hubWrites {
				var pn int64
				_ = s.pool.QueryRow(ctxBG(), `SELECT count(*) FROM public.product`).Scan(&pn)
				if pn != products {
					return false, fmt.Sprintf("%s products %d want %d", s.id, pn, products)
				}
			}
			if d := spokeDrained(t, s.pool); d != "" {
				return false, s.id + " not drained: " + d
			}
		}
		for _, q := range []string{`SELECT count(*) FROM hs_batch WHERE status IN ('ready','sent','failed')`} {
			var n int64
			if err := f.hub.pool.QueryRow(ctxBG(), q).Scan(&n); err != nil {
				return false, err.Error()
			}
			if n != 0 {
				return false, fmt.Sprintf("hub has %d open batches", n)
			}
		}
		return true, ""
	})
	// admin verify, the real CLI, for every table and node
	for _, s := range f.spokes {
		for _, c := range []struct{ table, where string }{
			{"public.product", ""},
			{"public.sale", fmt.Sprintf("t.store_id = '%s'", s.id)},
			{"public.stocktake_line", fmt.Sprintf("t.store_id = '%s'", s.id)},
		} {
			args := []string{"admin", "verify", "--hub-dsn", f.hub.dsn, "--node-dsn", s.dsn, "--node", s.id, "--table", c.table}
			if c.where != "" {
				args = append(args, "--where", c.where)
			}
			if out, errOut, code := cliRun(t, f.bin, args...); code != 0 {
				t.Errorf("admin verify %s %s: exit %d\nstdout:\n%s\nstderr:\n%s", s.id, c.table, code, out, errOut)
			}
		}
	}
	// nothing stuck
	for _, n := range append([]*pnode{f.hub}, f.spokes...) {
		var failed, dead int64
		_ = n.pool.QueryRow(ctxBG(), `SELECT count(*) FROM hs_batch WHERE status = 'failed'`).Scan(&failed)
		_ = n.pool.QueryRow(ctxBG(), `SELECT count(*) FROM hs_dead_letter`).Scan(&dead)
		if failed != 0 || dead != 0 {
			t.Errorf("%s: %d failed batches, %d dead letters", n.id, failed, dead)
		}
	}
	for _, s := range f.spokes {
		if d := spokeDrained(t, s.pool); d != "" {
			t.Errorf("%s outbox not drained: %s", s.id, d)
		}
	}
	var blocked int64
	_ = f.hub.pool.QueryRow(ctxBG(), `SELECT count(*) FROM hs_node WHERE status IN ('blocked','disabled')`).Scan(&blocked)
	if blocked != 0 {
		t.Errorf("%d blocked/disabled nodes", blocked)
	}
	// no panics in any process log
	files, _ := filepath.Glob(filepath.Join(f.logDir, "*.log"))
	for _, p := range files {
		if bad := logLines(p, "panic"); len(bad) > 0 {
			t.Errorf("%s logged a panic:\n%s", filepath.Base(p), strings.Join(bad[:min(3, len(bad))], "\n"))
		}
		if bad := logLines(p, "level=ERROR"); len(bad) > 0 {
			t.Logf("%s: %d ERROR lines (last: %s)", filepath.Base(p), len(bad), bad[len(bad)-1])
		}
	}
	t.Logf("final: products=%d sales=%v stocktake_lines=%v", products, sales, lines)
}

// ---- cases --------------------------------------------------------------------

func TestChaosKillAgentMidPush(t *testing.T) {
	kills := envInt("HS_CHAOS_AGENT_KILLS", 20)
	f := newPFleet(t, sharedPG(t), sharedPG(t), 2, 400)
	f.startHubWriter(60 * time.Millisecond)
	for _, s := range f.spokes {
		f.startSpokeWriter(s, 25*time.Millisecond)
	}
	for k := 0; k < kills; k++ {
		time.Sleep(time.Duration(200+f.rng.IntN(2300)) * time.Millisecond)
		s := f.spokes[f.rng.IntN(len(f.spokes))]
		// sometimes kill while a batch is open ('sent'), the interesting window
		if f.rng.IntN(2) == 0 {
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				var n int64
				_ = s.pool.QueryRow(ctxBG(), `SELECT count(*) FROM hs_batch WHERE status = 'sent'`).Scan(&n)
				if n > 0 {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
		}
		var openAtKill int64
		_ = s.pool.QueryRow(ctxBG(), `SELECT count(*) FROM hs_batch WHERE status = 'sent'`).Scan(&openAtKill)
		s.proc.kill9()
		t.Logf("kill %2d/%d: SIGKILL agent %s (sent batches open at kill: %d, writer at %d)", k+1, kills, s.id, openAtKill, s.done.Load())
		time.Sleep(time.Duration(f.rng.IntN(400)) * time.Millisecond)
		f.startAgent(s)
	}
	f.finish(3*time.Minute, true)
	dups := int64(0)
	_ = f.hub.pool.QueryRow(ctxBG(), `SELECT count(*) - count(DISTINCT (peer, batch_id)) FROM hs_applied_batch`).Scan(&dups)
	if dups != 0 {
		t.Errorf("duplicate hs_applied_batch rows: %d", dups)
	}
}

func TestChaosKillHubMidApply(t *testing.T) {
	kills := envInt("HS_CHAOS_HUB_KILLS", 10)
	// 3000 rows per stocktake statement: the hub is regularly in the middle of
	// a multi-thousand-row apply
	f := newPFleet(t, sharedPG(t), sharedPG(t), 2, 3000)
	f.startHubWriter(80 * time.Millisecond)
	for _, s := range f.spokes {
		f.startSpokeWriter(s, 20*time.Millisecond)
	}
	for k := 0; k < kills; k++ {
		time.Sleep(time.Duration(300+f.rng.IntN(2500)) * time.Millisecond)
		// prefer a moment when the hub backend is actually inside an apply
		var busy int64
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			_ = f.hub.pool.QueryRow(ctxBG(), `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'active'
				AND pid <> pg_backend_pid() AND (query ILIKE '%hs_stage%' OR query ILIKE '%hs_applied_batch%')`).Scan(&busy)
			if busy > 0 {
				break
			}
			time.Sleep(3 * time.Millisecond)
		}
		f.hub.proc.kill9()
		t.Logf("kill %2d/%d: SIGKILL hub (apply statements active at kill: %d; writers at %d/%d)", k+1, kills, busy, f.spokes[0].done.Load(), f.spokes[1].done.Load())
		time.Sleep(time.Duration(f.rng.IntN(500)) * time.Millisecond)
		f.startHub()
	}
	f.finish(4*time.Minute, true)
	var dups int64
	_ = f.hub.pool.QueryRow(ctxBG(), `SELECT count(*) - count(DISTINCT (peer, batch_id)) FROM hs_applied_batch`).Scan(&dups)
	if dups != 0 {
		t.Errorf("duplicate hs_applied_batch rows: %d", dups)
	}
}

// Postgres of a spoke restarts (clean and crash) while its agent runs and the
// writer keeps going.
func TestChaosSpokePostgresRestart(t *testing.T) {
	spokePG := dedicatedPG(t)
	f := newPFleet(t, sharedPG(t), spokePG, 1, 500)
	f.startHubWriter(80 * time.Millisecond)
	s := f.spokes[0]
	f.startSpokeWriter(s, 25*time.Millisecond)
	for i, crash := range []bool{false, true, true, false} {
		time.Sleep(time.Duration(1500+f.rng.IntN(2000)) * time.Millisecond)
		kind := "clean restart (SIGTERM)"
		if crash {
			kind = "crash (SIGKILL, WAL recovery)"
		}
		before := s.done.Load()
		t0 := time.Now()
		spokePG.restart(t, crash)
		t.Logf("spoke Postgres %d/4: %s, back after %s (writer at %d)", i+1, kind, time.Since(t0).Round(time.Millisecond), before)
		if s.proc.exited() {
			t.Fatalf("agent exited during the spoke Postgres restart:\n%s", tailStr(s.proc.logText(), 20))
		}
	}
	time.Sleep(2 * time.Second)
	f.finish(3*time.Minute, true)
	if s.proc.exited() {
		t.Fatalf("agent exited:\n%s", tailStr(s.proc.logText(), 20))
	}
}

// The hub's Postgres restarts while hub and agents run.
func TestChaosHubPostgresRestart(t *testing.T) {
	hubPG := dedicatedPG(t)
	f := newPFleet(t, hubPG, sharedPG(t), 1, 500)
	f.startHubWriter(80 * time.Millisecond)
	s := f.spokes[0]
	f.startSpokeWriter(s, 25*time.Millisecond)
	for i, crash := range []bool{false, true} {
		time.Sleep(time.Duration(1500+f.rng.IntN(2000)) * time.Millisecond)
		hubPG.restart(t, crash)
		t.Logf("hub Postgres %d/2 restarted (crash=%v)", i+1, crash)
		waitFor(t, 60*time.Second, "hub ready again", func() (bool, string) {
			if f.hub.proc.exited() {
				return false, "hub process exited:\n" + tailStr(f.hub.proc.logText(), 12)
			}
			c := httpCode(f.admURL() + "/readyz")
			return c == 200, fmt.Sprintf("readyz %d", c)
		})
	}
	f.finish(3*time.Minute, true)
}
