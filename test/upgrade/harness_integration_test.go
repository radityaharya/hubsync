//go:build integration

// Package upgrade rehearses upgrades and rollbacks with real processes: a
// "previous release" hubsync binary built from an old commit and the binary
// built from the working tree, both started as separate OS processes against
// real Postgres databases (HS_PG_DSN from make itest-shared).
package upgrade

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/testutil"
)

// oldSHA is the "previous release": the merge of M2-e2e (29f52d1; 0f04caa before the history rewrite), the last
// commit before migration 00005 (hs_txn.started_at) and before hello
// telemetry (D-027) where hub and agent already pass the M2 done-when tests.
// Its goose schema version is 4; the working tree is at 16.
const oldSHA = "29f52d198e0bd78adcbc7c0d58c1b1ed66f3803e"

const (
	storeSyncYAML = `version: 1
channels:
  catalog:
    priority: 10
    max_rows: 50
  trading:
    priority: 20
    max_rows: 100
  stocktake:
    priority: 90
    max_rows: 500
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

	productDDL = `CREATE TABLE public.product (
		product_id bigint PRIMARY KEY,
		sku        text NOT NULL,
		name       text NOT NULL)`
	saleDDL = `CREATE TABLE public.sale (
		store_id text   NOT NULL,
		sale_id  bigint NOT NULL,
		qty      int    NOT NULL,
		total    bigint NOT NULL,
		PRIMARY KEY (store_id, sale_id))`
	stocktakeLineDDL = `CREATE TABLE public.stocktake_line (
		store_id text   NOT NULL,
		count_id bigint NOT NULL,
		line_no  int    NOT NULL,
		qty      int    NOT NULL,
		PRIMARY KEY (store_id, count_id, line_no))`
)

var (
	buildOnce sync.Once
	buildErr  error
	oldBin    string
	newBin    string
)

func repoRoot() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..")
}

func runCmd(dir string, name string, args ...string) (string, error) {
	cmd := exec.Command(name, args...) //nolint:gosec // test helper: fixed tool names (git, go)
	cmd.Dir = dir
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	return out.String(), err
}

// binaries builds the previous-release binary (from oldSHA, in a git
// worktree at $HS_UPGRADE_OLD_DIR, default /tmp/hubsync/upgrade-old) and the
// current one, once per test run.
func binaries(t testing.TB) (string, string) {
	t.Helper()
	buildOnce.Do(func() {
		root, err := filepath.Abs(repoRoot())
		if err != nil {
			buildErr = err
			return
		}
		oldDir := os.Getenv("HS_UPGRADE_OLD_DIR")
		if oldDir == "" {
			oldDir = "/tmp/hubsync/upgrade-old"
		}
		if _, err := os.Stat(filepath.Join(oldDir, "go.mod")); err != nil { //nolint:gosec // test-only path from an env override
			// CI checkouts are shallow: fetch the old release commit if absent.
			if _, err := runCmd(root, "git", "cat-file", "-e", oldSHA+"^{commit}"); err != nil {
				if out, err := runCmd(root, "git", "fetch", "--no-tags", "--depth=1", "origin", oldSHA); err != nil {
					buildErr = fmt.Errorf("git fetch %s: %v\n%s", oldSHA, err, out)
					return
				}
			}
			if out, err := runCmd(root, "git", "worktree", "add", "--detach", oldDir, oldSHA); err != nil {
				buildErr = fmt.Errorf("git worktree add %s %s: %v\n%s", oldDir, oldSHA, err, out)
				return
			}
		}
		head, err := runCmd(oldDir, "git", "rev-parse", "HEAD")
		if err != nil || strings.TrimSpace(head) != oldSHA {
			buildErr = fmt.Errorf("old worktree %s is at %q, want %s (%v)", oldDir, strings.TrimSpace(head), oldSHA, err)
			return
		}
		binDir, err := os.MkdirTemp("", "hubsync-upgrade-bin-")
		if err != nil {
			buildErr = err
			return
		}
		oldBin = filepath.Join(binDir, "hubsync-old")
		newBin = filepath.Join(binDir, "hubsync-new")
		if out, err := runCmd(oldDir, "go", "build", "-ldflags", "-X main.version=old-"+oldSHA[:7],
			"-o", oldBin, "./cmd/hubsync"); err != nil {
			buildErr = fmt.Errorf("build old: %v\n%s", err, out)
			return
		}
		if out, err := runCmd(root, "go", "build", "-ldflags", "-X main.version=new",
			"-o", newBin, "./cmd/hubsync"); err != nil {
			buildErr = fmt.Errorf("build new: %v\n%s", err, out)
			return
		}
	})
	if buildErr != nil {
		t.Fatalf("build binaries: %v", buildErr)
	}
	return oldBin, newBin
}

const (
	// Below the Linux ephemeral range (32768..60999). Disjoint from test/ha
	// (29930..29933) and the other process-based suites so they can run in
	// parallel on one host; HS_UPGRADE_PORT_BASE moves this block.
	upgradePortBaseEnv     = "HS_UPGRADE_PORT_BASE"
	upgradeDefaultPortBase = 30000
	upgradePortCount       = 256
)

func newUpgradePortAllocator() *testutil.PortAllocator {
	return testutil.NewPortAllocator(upgradePortBaseEnv, upgradeDefaultPortBase, upgradePortCount)
}

var upgradePorts = newUpgradePortAllocator()

func freePort(t testing.TB) int {
	t.Helper()
	port, err := upgradePorts.Allocate()
	if err != nil {
		t.Fatalf("allocate test port: %v", err)
	}
	return port
}

// proc is one long-running hubsync process with its log file.
type proc struct {
	name string
	bin  string
	cmd  *exec.Cmd
	done chan error
	log  string
}

func startProc(t testing.TB, logDir, name, bin string, args ...string) *proc {
	t.Helper()
	logPath := filepath.Join(logDir, name+".log")
	lf, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open log %s: %v", logPath, err)
	}
	_, _ = fmt.Fprintf(lf, "---- start %s: %s %s\n", name, filepath.Base(bin), strings.Join(args, " "))
	cmd := exec.Command(bin, args...) //nolint:gosec // test binary built by this package
	cmd.Stdout = lf
	cmd.Stderr = lf
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")}
	if err := cmd.Start(); err != nil {
		_ = lf.Close()
		t.Fatalf("start %s: %v", name, err)
	}
	p := &proc{name: name, bin: bin, cmd: cmd, done: make(chan error, 1), log: logPath}
	go func() {
		err := cmd.Wait()
		_ = lf.Close()
		p.done <- err
	}()
	t.Cleanup(func() { p.kill() })
	return p
}

// stop sends SIGTERM and waits for a clean exit.
func (p *proc) stop(t testing.TB) {
	t.Helper()
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case err := <-p.done:
		p.done <- err
		var ee *exec.ExitError
		if err != nil && (!errors.As(err, &ee) || ee.ExitCode() != 0) {
			t.Errorf("%s exited with %v after SIGTERM", p.name, err)
		}
	case <-time.After(40 * time.Second):
		_ = p.cmd.Process.Kill()
		t.Errorf("%s did not stop within 40s after SIGTERM", p.name)
	}
}

func (p *proc) kill() {
	if p.cmd == nil || p.cmd.Process == nil {
		return
	}
	select {
	case err := <-p.done:
		p.done <- err
	default:
		_ = p.cmd.Process.Kill()
		p.done <- <-p.done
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

func (p *proc) logText() string {
	b, _ := os.ReadFile(p.log)
	return string(b)
}

// logGrep returns the lines of the log file at path that contain every needle.
func logGrep(path string, needles ...string) []string {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var out []string
nextLine:
	for _, line := range strings.Split(string(b), "\n") {
		for _, n := range needles {
			if !strings.Contains(line, n) {
				continue nextLine
			}
		}
		out = append(out, line)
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
	cmd := exec.CommandContext(ctx, bin, args...) //nolint:gosec // test binary built by this package
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")}
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	err := cmd.Run()
	if err != nil {
		if ctx.Err() != nil {
			t.Fatalf("%s %s: timed out after %s (%v)\nstdout:\n%s\nstderr:\n%s",
				filepath.Base(bin), strings.Join(args, " "), timeout, ctx.Err(),
				strings.TrimSpace(out.String()), strings.TrimSpace(errOut.String()))
		}
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			code = ee.ExitCode()
		} else {
			t.Fatalf("run %s %v: %v", bin, args, err)
		}
	}
	return strings.TrimSpace(out.String()), strings.TrimSpace(errOut.String()), code
}

func mustCLI(t testing.TB, bin string, args ...string) string {
	t.Helper()
	out, errOut, code := cliRun(t, bin, args...)
	if code != 0 {
		t.Fatalf("%s %s: exit %d\nstdout:\n%s\nstderr:\n%s",
			filepath.Base(bin), strings.Join(args, " "), code, out, errOut)
	}
	return out
}

func waitFor(t testing.TB, timeout time.Duration, what string, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	last := ""
	for {
		ok, detail := cond()
		if ok {
			return
		}
		last = detail
		if time.Now().After(deadline) {
			t.Fatalf("timeout after %s waiting for %s: %s", timeout, what, last)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func httpStatus(url string) int {
	c := &http.Client{Timeout: 2 * time.Second}
	resp, err := c.Get(url) //nolint:noctx // test helper against a loopback process
	if err != nil {
		return 0
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

// node is a database plus the process that serves it.
type node struct {
	id      string
	dbName  string
	dsn     string
	cfgPath string
	token   string
	pool    *pgxpool.Pool
	proc    *proc
	ver     string // "old" or "new": binary of the running process
	gen     gen
}

// gen counts what the traffic writers did on one node. Only the writer
// goroutine of that node touches it while writers run.
type gen struct {
	n        int64 // next id counter (products or sales)
	inserted int64
	deleted  int64
	lines    int64 // stocktake_line rows inserted
}

type fleet struct {
	t        testing.TB
	logDir   string
	oldBin   string
	newBin   string
	hub      *node
	spokes   []*node
	hubPort  int
	admPort  int
	writers  *writers
	hubProc  *proc
	hubVer   string
	syncYAML string
}

func (f *fleet) hubURL() string { return fmt.Sprintf("http://127.0.0.1:%d", f.hubPort) }
func (f *fleet) admURL() string { return fmt.Sprintf("http://127.0.0.1:%d", f.admPort) }

func (f *fleet) bin(ver string) string {
	if ver == "old" {
		return f.oldBin
	}
	return f.newBin
}

func newDatabase(t testing.TB) (name, dsn string) {
	t.Helper()
	pool := testutil.NewDB(t)
	dsn = testutil.DSN(t, pool)
	if err := pool.QueryRow(context.Background(), "SELECT current_database()").Scan(&name); err != nil {
		t.Fatalf("current_database: %v", err)
	}
	pool.Close()
	return name, dsn
}

func openPool(t testing.TB, dsn string) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("open pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func execSQL(t testing.TB, pool *pgxpool.Pool, q string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), q, args...); err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
}

func queryInt(pool *pgxpool.Pool, q string, args ...any) (int64, error) {
	var n int64
	err := pool.QueryRow(context.Background(), q, args...).Scan(&n)
	return n, err
}

func queryStr(pool *pgxpool.Pool, q string, args ...any) (string, error) {
	var s string
	err := pool.QueryRow(context.Background(), q, args...).Scan(&s)
	return s, err
}

func (f *fleet) writeHubConfig() {
	f.t.Helper()
	cfg := fmt.Sprintf(`node_id: hub
role: hub
database_url: %s
log: { level: info, format: text }
hub:
  listen: 127.0.0.1:%d
  admin_listen: 127.0.0.1:%d
  insecure_plaintext: true
`, f.hub.dsn, f.hubPort, f.admPort)
	f.hub.cfgPath = filepath.Join(f.logDir, "hub.yaml")
	if err := os.WriteFile(f.hub.cfgPath, []byte(cfg), 0o600); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fleet) writeSpokeConfig(n *node) {
	f.t.Helper()
	tokenFile := filepath.Join(f.logDir, n.id+".token")
	_ = os.Remove(tokenFile) // a previous run may have left a 0400 file here
	if err := os.WriteFile(tokenFile, []byte(n.token+"\n"), 0o400); err != nil {
		f.t.Fatal(err)
	}
	cfg := fmt.Sprintf(`node_id: %s
role: agent
database_url: %s
log: { level: info, format: text }
agent:
  hub_url: %s
  token_file: %s
  insecure_plaintext: true
  admin_listen: 127.0.0.1:0
  poll_interval: 1s
  max_parallel_channels: 2
`, n.id, n.dsn, f.hubURL(), tokenFile)
	n.cfgPath = filepath.Join(f.logDir, n.id+".yaml")
	if err := os.WriteFile(n.cfgPath, []byte(cfg), 0o600); err != nil {
		f.t.Fatal(err)
	}
}

// newOldFleet creates the hub database and nspokes spoke databases, sets them
// up with the OLD binary (init, register, apply, capture install), then starts
// the OLD hub and OLD agents and waits until the spokes are active and capture
// is verified.
func newOldFleet(t *testing.T, nspokes int) *fleet {
	t.Helper()
	oldB, newB := binaries(t)
	logDir := os.Getenv("HS_UPGRADE_LOG_DIR")
	if logDir == "" {
		logDir = t.TempDir()
	} else {
		logDir = filepath.Join(logDir, strings.ReplaceAll(t.Name(), "/", "_"))
		if err := os.MkdirAll(logDir, 0o755); err != nil { //nolint:gosec // test-only path from an env override
			t.Fatal(err)
		}
	}
	f := &fleet{t: t, logDir: logDir, oldBin: oldB, newBin: newB, hubVer: "old", syncYAML: storeSyncYAML}
	f.hubPort = freePort(t)
	f.admPort = freePort(t)

	hubName, hubDSN := newDatabase(t)
	f.hub = &node{id: "hub", dbName: hubName, dsn: hubDSN, ver: "old"}
	for i := 1; i <= nspokes; i++ {
		name, dsn := newDatabase(t)
		f.spokes = append(f.spokes, &node{id: fmt.Sprintf("store-%d", i), dbName: name, dsn: dsn, ver: "old"})
	}
	t.Cleanup(func() {
		if t.Failed() {
			f.dumpLogs()
		}
	})

	all := append([]*node{f.hub}, f.spokes...)
	for _, n := range all {
		p := openPool(t, n.dsn)
		for _, ddl := range []string{productDDL, saleDDL, stocktakeLineDDL} {
			execSQL(t, p, ddl)
		}
		p.Close()
	}

	f.writeHubConfig()
	mustCLI(t, f.oldBin, "admin", "init", "--config", f.hub.cfgPath)
	syncPath := filepath.Join(logDir, "sync.yaml")
	if err := os.WriteFile(syncPath, []byte(f.syncYAML), 0o600); err != nil { //nolint:gosec // test-only path
		t.Fatal(err)
	}
	mustCLI(t, f.oldBin, "admin", "apply", "--file", syncPath, "--confirm", "--config", f.hub.cfgPath)
	// The previous release's `admin apply` does not fill hs_table.pk_cols (that
	// came with M2-pkcols, 75c7ec0); its operators set it by hand before
	// `capture install`. The upgrade rehearsal keeps that setup.
	hubPool := openPool(t, f.hub.dsn)
	execSQL(t, hubPool, `UPDATE hs_table SET pk_cols = CASE table_name
		WHEN 'public.product' THEN ARRAY['product_id']
		WHEN 'public.sale' THEN ARRAY['store_id','sale_id']
		WHEN 'public.stocktake_line' THEN ARRAY['store_id','count_id','line_no'] END`)
	hubPool.Close()
	mustCLI(t, f.oldBin, "admin", "capture", "install", "--all", "--config", f.hub.cfgPath)
	for _, s := range f.spokes {
		s.token = strings.TrimSpace(mustCLI(t, f.oldBin, "admin", "node", "register",
			"--node", s.id, "--group", "store", "--config", f.hub.cfgPath))
		f.writeSpokeConfig(s)
		mustCLI(t, f.oldBin, "admin", "init", "--config", s.cfgPath)
	}
	// Pools are opened after init: it sets per-database settings that capture
	// reads (hubsync.node_id), and sessions opened earlier would not see them.
	for _, n := range all {
		n.pool = openPool(t, n.dsn)
	}

	f.startHub("old")
	for _, s := range f.spokes {
		f.startAgent(s, "old")
	}
	waitFor(t, 2*time.Minute, "spokes active on the hub", func() (bool, string) {
		for _, s := range f.spokes {
			st, err := queryStr(f.hub.pool, `SELECT status FROM hs_node WHERE node_id = $1`, s.id)
			if err != nil || st != "active" {
				return false, fmt.Sprintf("%s status=%q err=%v", s.id, st, err)
			}
		}
		return true, ""
	})
	for _, s := range f.spokes {
		mustCLI(t, f.oldBin, "admin", "capture", "install", "--all", "--config", s.cfgPath)
		mustCLI(t, f.oldBin, "admin", "capture", "verify", "--config", s.cfgPath)
	}
	return f
}

func (f *fleet) startHub(ver string) {
	f.t.Helper()
	f.hubVer = ver
	f.hub.ver = ver
	f.hubProc = startProc(f.t, f.logDir, "hub-"+ver, f.bin(ver), "hub", "--config", f.hub.cfgPath)
	f.hub.proc = f.hubProc
	waitFor(f.t, 90*time.Second, "hub /readyz ("+ver+")", func() (bool, string) {
		if f.hubProc.exited() {
			return false, "hub process exited:\n" + tail(f.hubProc.logText(), 15)
		}
		c := httpStatus(f.admURL() + "/readyz")
		return c == 200, fmt.Sprintf("status %d", c)
	})
}

func (f *fleet) stopHub() {
	f.t.Helper()
	f.hubProc.stop(f.t)
}

func (f *fleet) startAgent(s *node, ver string) {
	f.t.Helper()
	s.ver = ver
	s.proc = startProc(f.t, f.logDir, "agent-"+s.id+"-"+ver, f.bin(ver), "agent", "--config", s.cfgPath)
}

func (f *fleet) stopAgent(s *node) {
	f.t.Helper()
	s.proc.stop(f.t)
}

func tail(s string, n int) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

func (f *fleet) dumpLogs() {
	entries, _ := filepath.Glob(filepath.Join(f.logDir, "*.log"))
	for _, e := range entries {
		b, _ := os.ReadFile(e)
		f.t.Logf("---- %s (last 25 lines)\n%s", filepath.Base(e), tail(string(b), 25))
	}
}

// ---- traffic ---------------------------------------------------------------

type writers struct {
	// gate: every writer iteration holds the read lock; pause takes the write
	// lock, so while it is held no write is in flight and the counters in gen
	// are stable and safe to read.
	gate   sync.RWMutex
	stopCh chan struct{}
	wg     sync.WaitGroup
	mu     sync.Mutex
	err    error
}

func (w *writers) fail(err error) {
	w.mu.Lock()
	if w.err == nil {
		w.err = err
	}
	w.mu.Unlock()
}

func sleepOrStop(w *writers, d time.Duration) bool {
	select {
	case <-w.stopCh:
		return false
	case <-time.After(d):
		return true
	}
}

// startTraffic starts one writer on the hub (product inserts, updates and
// deletes) and one per spoke (sale inserts, updates and deletes plus
// multi-row stocktake_line statements). Writers keep running through hub and
// agent restarts: they only write to the local database of their node.
func (f *fleet) startTraffic() {
	f.t.Helper()
	w := &writers{stopCh: make(chan struct{})}
	f.writers = w
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		g := &f.hub.gen
		ctx := context.Background()
		for {
			w.gate.RLock()
			g.n++
			n := g.n
			cctx, cancel := context.WithTimeout(ctx, 90*time.Second)
			_, err := f.hub.pool.Exec(cctx, `INSERT INTO public.product VALUES ($1, $2, $3)`,
				n, fmt.Sprintf("sku-%d", n), fmt.Sprintf("name-%d", n))
			if err == nil {
				g.inserted++
				if n%4 == 0 {
					_, err = f.hub.pool.Exec(cctx, `UPDATE public.product SET name = name || '-v2' WHERE product_id = $1`, n-1)
				}
				if err == nil && n%13 == 0 {
					var tag int64
					tag, err = execRows(cctx, f.hub, `DELETE FROM public.product WHERE product_id = $1`, n-6)
					g.deleted += tag
				}
			}
			cancel()
			w.gate.RUnlock()
			if err != nil {
				w.fail(fmt.Errorf("hub writer: %w", err))
				return
			}
			if !sleepOrStop(w, 40*time.Millisecond) {
				return
			}
		}
	}()
	for _, s := range f.spokes {
		s := s
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			g := &s.gen
			ctx := context.Background()
			for {
				w.gate.RLock()
				g.n++
				n := g.n
				cctx, cancel := context.WithTimeout(ctx, 90*time.Second)
				_, err := s.pool.Exec(cctx, `INSERT INTO public.sale VALUES ($1, $2, $3, $4)`,
					s.id, n, n%7+1, n*100)
				if err == nil {
					g.inserted++
					if n%3 == 0 {
						_, err = s.pool.Exec(cctx, `UPDATE public.sale SET qty = qty + 1 WHERE store_id = $1 AND sale_id = $2`, s.id, n-1)
					}
					if err == nil && n%11 == 0 {
						var tag int64
						tag, err = execRows(cctx, s, `DELETE FROM public.sale WHERE store_id = $1 AND sale_id = $2`, s.id, n-5)
						g.deleted += tag
					}
					if err == nil && n%5 == 0 {
						var tag int64
						tag, err = execRows(cctx, s, `INSERT INTO public.stocktake_line SELECT $1, $2, g, g * 2 FROM generate_series(1, 4) g`, s.id, n)
						g.lines += tag
					}
				}
				cancel()
				w.gate.RUnlock()
				if err != nil {
					w.fail(fmt.Errorf("%s writer: %w", s.id, err))
					return
				}
				if !sleepOrStop(w, 50*time.Millisecond) {
					return
				}
			}
		}()
	}
}

func execRows(ctx context.Context, n *node, q string, args ...any) (int64, error) {
	tag, err := n.pool.Exec(ctx, q, args...)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// stopTraffic stops all writers and fails the test if any write failed.
func (f *fleet) stopTraffic() {
	f.t.Helper()
	w := f.writers
	if w == nil {
		return
	}
	close(w.stopCh)
	w.wg.Wait()
	f.writers = nil
	if w.err != nil {
		f.t.Fatalf("traffic writer failed: %v", w.err)
	}
}

// ---- convergence -----------------------------------------------------------

func digest(pool *pgxpool.Pool, table, where, order string) (int64, string, error) {
	q := fmt.Sprintf(`SELECT count(*), coalesce(md5(string_agg(to_jsonb(x)::text, '|' ORDER BY %s)), '') FROM %s x %s`,
		order, table, where)
	var n int64
	var sum string
	err := pool.QueryRow(context.Background(), q).Scan(&n, &sum)
	return n, sum, err
}

// converged reports whether hub and every spoke hold exactly what the writers
// wrote and no batch is open or failed anywhere.
func (f *fleet) converged() (bool, string) {
	prodWant := f.hub.gen.inserted - f.hub.gen.deleted
	hn, hsum, err := digest(f.hub.pool, "public.product", "", "product_id")
	if err != nil {
		return false, err.Error()
	}
	if hn != prodWant {
		return false, fmt.Sprintf("hub product rows %d, writers made %d", hn, prodWant)
	}
	for _, s := range f.spokes {
		where := fmt.Sprintf("WHERE store_id = '%s'", s.id)
		saleWant := s.gen.inserted - s.gen.deleted

		pn, psum, err := digest(s.pool, "public.product", "", "product_id")
		if err != nil {
			return false, err.Error()
		}
		if pn != hn || psum != hsum {
			return false, fmt.Sprintf("%s product rows %d (hub %d) digest equal=%v", s.id, pn, hn, psum == hsum)
		}
		sn, ssum, err := digest(s.pool, "public.sale", "", "store_id, sale_id")
		if err != nil {
			return false, err.Error()
		}
		hsn, hssum, err := digest(f.hub.pool, "public.sale", where, "store_id, sale_id")
		if err != nil {
			return false, err.Error()
		}
		if sn != saleWant || hsn != saleWant || ssum != hssum {
			return false, fmt.Sprintf("%s sale rows spoke=%d hub=%d writers=%d digest equal=%v", s.id, sn, hsn, saleWant, ssum == hssum)
		}
		ln, lsum, err := digest(s.pool, "public.stocktake_line", "", "store_id, count_id, line_no")
		if err != nil {
			return false, err.Error()
		}
		hln, hlsum, err := digest(f.hub.pool, "public.stocktake_line", where, "store_id, count_id, line_no")
		if err != nil {
			return false, err.Error()
		}
		if ln != s.gen.lines || hln != s.gen.lines || lsum != hlsum {
			return false, fmt.Sprintf("%s stocktake_line rows spoke=%d hub=%d writers=%d digest equal=%v", s.id, ln, hln, s.gen.lines, lsum == hlsum)
		}
	}
	for _, n := range append([]*node{f.hub}, f.spokes...) {
		failed, err := queryInt(n.pool, `SELECT count(*) FROM hs_batch WHERE status = 'failed'`)
		if err != nil {
			return false, err.Error()
		}
		if failed != 0 {
			return false, fmt.Sprintf("%s has %d failed batches", n.id, failed)
		}
		open, err := queryInt(n.pool, `SELECT count(*) FROM hs_batch WHERE status IN ('ready','sent')`)
		if err != nil {
			return false, err.Error()
		}
		if open != 0 {
			return false, fmt.Sprintf("%s has %d open batches", n.id, open)
		}
	}
	return true, ""
}

// waitConverged pauses the writers (no write is in flight while it waits),
// waits until hub and spokes agree with what the writers wrote, then lets the
// writers continue. Traffic runs freely between calls, in particular through
// every stop, migrate and start step of an upgrade.
func (f *fleet) waitConverged(what string, timeout time.Duration) {
	f.t.Helper()
	if f.writers != nil {
		f.writers.gate.Lock()
		defer f.writers.gate.Unlock()
	}
	waitFor(f.t, timeout, "convergence after "+what, f.converged)
}

// verifyAll runs `hubsync admin verify` (binary ver) for every table and node:
// exit 0 means equal.
func (f *fleet) verifyAll(ver string) {
	f.t.Helper()
	for _, s := range f.spokes {
		for _, c := range []struct{ table, where string }{
			{"public.product", ""},
			{"public.sale", fmt.Sprintf("t.store_id = '%s'", s.id)},
			{"public.stocktake_line", fmt.Sprintf("t.store_id = '%s'", s.id)},
		} {
			args := []string{"admin", "verify", "--hub-dsn", f.hub.dsn, "--node-dsn", s.dsn,
				"--node", s.id, "--table", c.table}
			if c.where != "" {
				args = append(args, "--where", c.where)
			}
			out, errOut, code := cliRun(f.t, f.bin(ver), args...)
			if code != 0 {
				f.t.Fatalf("admin verify %s %s: exit %d\nstdout:\n%s\nstderr:\n%s",
					s.id, c.table, code, out, errOut)
			}
		}
	}
}

func ctxBG() context.Context { return context.Background() }

// currentSchema is the goose version of the tree under test: the highest
// numbered migration file. Deriving it keeps the rehearsal valid when a
// migration is added.
var currentSchema = func() string {
	files, err := filepath.Glob(filepath.Join("..", "..", "migrations", "[0-9]*.sql"))
	if err != nil || len(files) == 0 {
		panic("upgrade: cannot list migrations")
	}
	sort.Strings(files)
	last := filepath.Base(files[len(files)-1])
	n, err := strconv.Atoi(strings.TrimLeft(last[:strings.Index(last, "_")], "0"))
	if err != nil {
		panic("upgrade: cannot parse migration name " + last)
	}
	return strconv.Itoa(n)
}()
