//go:build integration

package logaudit_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/clock"
	"hubsync/internal/config"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/ops"
	"hubsync/internal/db"
	"hubsync/internal/hub"
	"hubsync/internal/janitor"
	"hubsync/internal/logaudit"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
)

const (
	canaryRow      = "CANARY-ROW-7f3a"
	canaryToken    = "CANARY-TOKEN-4e91c2a7"
	canaryPassword = "CANARY-DSN-PASS-8d3f"
)

type captureLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (c *captureLog) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.b.Write(p)
}

func (c *captureLog) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.b.String()
}

func newCaptureLogger() (*captureLog, *slog.Logger) {
	c := &captureLog{}
	return c, slog.New(slog.NewJSONHandler(c, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func execSQL(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func waitFor(t *testing.T, timeout time.Duration, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// newCanaryDB creates a migrated database and returns a pool connected with a
// superuser role whose password is canaryPassword, so the DSN carries a canary
// password that must never appear in logs or errors.
func newCanaryDB(t *testing.T, nodeID string) *pgxpool.Pool {
	t.Helper()
	base := testutil.NewMigratedDB(t, nodeID)
	ctx := context.Background()
	var rb [6]byte
	if _, err := rand.Read(rb[:]); err != nil {
		t.Fatalf("rand: %v", err)
	}
	role := "logaudit_" + hex.EncodeToString(rb[:])
	roleIdent := pgx.Identifier{role}.Sanitize()
	if _, err := base.Exec(ctx,
		fmt.Sprintf("CREATE ROLE %s LOGIN SUPERUSER PASSWORD '%s'", roleIdent, canaryPassword)); err != nil {
		t.Fatalf("create canary role: %v", err)
	}
	dsn := testutil.DSN(t, base)
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	u.User = url.UserPassword(role, canaryPassword)
	pool, err := db.NewPool(ctx, u.String(), db.PoolOptions{})
	if err != nil {
		_, _ = base.Exec(ctx, "DROP ROLE "+roleIdent)
		t.Fatalf("open canary pool: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, _ = base.Exec(context.Background(), "DROP OWNED BY "+roleIdent)
		_, _ = base.Exec(context.Background(), "DROP ROLE "+roleIdent)
	})
	return pool
}

type testHub struct {
	url string
}

func startHubWithLogger(t *testing.T, pool *pgxpool.Pool, logger *slog.Logger) *testHub {
	t.Helper()
	ctx := context.Background()
	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil && !errors.Is(err, admin.ErrNodeExists) {
		t.Fatalf("register hub node: %v", err)
	}
	pub, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen public: %v", err)
	}
	adm, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = pub.Close()
		t.Fatalf("listen admin: %v", err)
	}
	srv, err := hub.New(hub.Options{
		NodeID:   "hub",
		Pool:     pool,
		Logger:   logger,
		Version:  "test",
		Registry: prometheus.NewRegistry(),
	})
	if err != nil {
		_ = pub.Close()
		_ = adm.Close()
		t.Fatalf("hub.New: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(runCtx, pub, adm, nil) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("hub.Run: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Errorf("hub.Run did not stop")
		}
		_ = pub.Close()
		_ = adm.Close()
	})
	return &testHub{url: "http://" + pub.Addr().String()}
}

func newAgentRunner(t *testing.T, hubURL, nodeID, token string, pool *pgxpool.Pool, logger *slog.Logger) *agent.Agent {
	t.Helper()
	client, err := agent.NewHTTPClient("")
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}
	a, err := agent.New(agent.Options{
		NodeID:       nodeID,
		HubURL:       hubURL,
		Token:        token,
		HTTPClient:   client,
		Pool:         pool,
		Logger:       logger,
		Version:      "test",
		PollInterval: 50 * time.Millisecond,
		Registry:     prometheus.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("agent.New: %v", err)
	}
	return a
}

func startAgentRun(t *testing.T, a *agent.Agent) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("agent.Run: %v", err)
			}
		case <-time.After(15 * time.Second):
			t.Errorf("agent.Run did not stop")
		}
	})
}

func registerStoreNode(t *testing.T, hubPool *pgxpool.Pool, nodeID, status string) {
	t.Helper()
	ctx := context.Background()
	if err := admin.RegisterNodeWithToken(ctx, hubPool, nodeID, "store", canaryToken); err != nil {
		t.Fatalf("RegisterNodeWithToken: %v", err)
	}
	execSQL(t, hubPool, `UPDATE hs_node SET status = $2 WHERE node_id = $1`, nodeID, status)
}

const (
	productDDL = `CREATE TABLE public.product (id int PRIMARY KEY, note text NOT NULL)`
	saleDDL    = `CREATE TABLE public.sale (id int PRIMARY KEY, note text NOT NULL)`
)

func registerTable(t *testing.T, pool *pgxpool.Pool, table, channel string) {
	t.Helper()
	execSQL(t, pool, `INSERT INTO hs_channel (channel, priority) VALUES ($1, 20) ON CONFLICT (channel) DO NOTHING`, channel)
	execSQL(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ($1, $2, 'row', ARRAY['id']) ON CONFLICT (table_name) DO NOTHING`, table, channel)
}

// routeToHub adds the store->hub route a spoke push needs: the hub applies only
// tables routed from the pushing group to hub (D-037.1).
func routeToHub(t *testing.T, hubPool *pgxpool.Pool, table string) {
	t.Helper()
	execSQL(t, hubPool, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ($1, 'store', 'hub')`, table)
}

func TestM4Security_LogAudit_Push(t *testing.T) {
	hubPool := newCanaryDB(t, "hub")
	spokePool := newCanaryDB(t, "store1")
	cap, logger := newCaptureLogger()
	h := startHubWithLogger(t, hubPool, logger)
	// No CHECK constraint on the happy push path.
	execSQL(t, spokePool, saleDDL)
	execSQL(t, hubPool, saleDDL)
	registerTable(t, hubPool, "public.sale", "trading")
	registerTable(t, spokePool, "public.sale", "trading")
	routeToHub(t, hubPool, "public.sale")
	if err := admin.NewCaptureInstaller(spokePool).Install(context.Background(), "public.sale"); err != nil {
		t.Fatalf("install spoke capture: %v", err)
	}
	registerStoreNode(t, hubPool, "store1", "active")
	execSQL(t, spokePool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')
		ON CONFLICT (node_id) DO NOTHING`)

	startAgentRun(t, newAgentRunner(t, h.url, "store1", canaryToken, spokePool, logger))
	execSQL(t, spokePool, `INSERT INTO public.sale (id, note) VALUES (1, $1)`, canaryRow)
	waitFor(t, 20*time.Second, "pushed row on hub and agent push log", func() bool {
		var note string
		err := hubPool.QueryRow(context.Background(), `SELECT note FROM public.sale WHERE id = 1`).Scan(&note)
		return err == nil && note == canaryRow && strings.Contains(cap.String(), "batch pushed")
	})

	logs := cap.String()
	if !strings.Contains(logs, "batch pushed") {
		t.Fatalf("expected agent push log, got %d log bytes:\n%s", len(logs), logs)
	}
	logaudit.AssertNoRowData(t, logs, canaryRow, canaryToken, canaryPassword)
}

func TestM4Security_LogAudit_Pull(t *testing.T) {
	hubPool := newCanaryDB(t, "hub")
	spokePool := newCanaryDB(t, "store1")
	cap, logger := newCaptureLogger()
	ctx := context.Background()

	execSQL(t, hubPool, productDDL)
	execSQL(t, spokePool, productDDL)
	registerTable(t, hubPool, "public.product", "catalog")
	registerTable(t, spokePool, "public.product", "catalog")
	execSQL(t, hubPool, `INSERT INTO hs_route (table_name, from_group, to_group, enabled)
		VALUES ('public.product', 'hub', 'store', true)`)
	registerStoreNode(t, hubPool, "store1", "active")
	if err := admin.NewCaptureInstaller(hubPool).Install(ctx, "public.product"); err != nil {
		t.Fatalf("install hub capture: %v", err)
	}
	execSQL(t, hubPool, `INSERT INTO public.product (id, note) VALUES (1, $1)`, canaryRow)

	h := startHubWithLogger(t, hubPool, logger)
	a := newAgentRunner(t, h.url, "store1", canaryToken, spokePool, logger)
	applied, err := a.PullChannel(ctx, "catalog")
	if err != nil {
		t.Fatalf("PullChannel: %v", err)
	}
	if applied < 1 {
		t.Fatalf("PullChannel applied %d batches, want >= 1", applied)
	}
	var note string
	if err := spokePool.QueryRow(ctx, `SELECT note FROM public.product WHERE id = 1`).Scan(&note); err != nil {
		t.Fatalf("read pulled row: %v", err)
	}
	if note != canaryRow {
		t.Fatalf("pulled note = %q, want canary row", note)
	}
	logs := cap.String()
	if !strings.Contains(logs, "batch pulled") {
		t.Fatalf("expected agent pull log, got %d log bytes", len(logs))
	}
	logaudit.AssertNoRowData(t, logs, canaryRow, canaryToken, canaryPassword)
}

func TestM4Security_LogAudit_Load(t *testing.T) {
	hubPool := newCanaryDB(t, "hub")
	spokePool := newCanaryDB(t, "store1")
	cap, logger := newCaptureLogger()
	ctx := context.Background()

	execSQL(t, hubPool, productDDL)
	execSQL(t, spokePool, productDDL)
	registerTable(t, hubPool, "public.product", "catalog")
	registerTable(t, spokePool, "public.product", "catalog")
	execSQL(t, hubPool, `INSERT INTO hs_route (table_name, from_group, to_group, enabled)
		VALUES ('public.product', 'hub', 'store', true)`)
	// Mirrors the synced spoke config (the load locks the tables its local
	// routes say the hub will return).
	execSQL(t, spokePool, `INSERT INTO hs_route (table_name, from_group, to_group, enabled)
		VALUES ('public.product', 'hub', 'store', true)`)
	registerStoreNode(t, hubPool, "store1", "needs_load")
	execSQL(t, spokePool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'needs_load')
		ON CONFLICT (node_id) DO NOTHING`)
	execSQL(t, hubPool, `INSERT INTO public.product (id, note) VALUES (1, $1)`, canaryRow)

	h := startHubWithLogger(t, hubPool, logger)
	a := newAgentRunner(t, h.url, "store1", canaryToken, spokePool, logger)
	if err := a.Load(ctx); err != nil {
		t.Fatalf("Load: %v", err)
	}
	var note string
	if err := spokePool.QueryRow(ctx, `SELECT note FROM public.product WHERE id = 1`).Scan(&note); err != nil {
		t.Fatalf("read loaded row: %v", err)
	}
	if note != canaryRow {
		t.Fatalf("loaded note = %q, want canary row", note)
	}
	logs := cap.String()
	if !strings.Contains(logs, "load complete") {
		t.Fatalf("expected agent load log, got %d log bytes", len(logs))
	}
	logaudit.AssertNoRowData(t, logs, canaryRow, canaryToken, canaryPassword)
}

func TestM4Security_LogAudit_ApplyFailureCheckViolation(t *testing.T) {
	hubPool := newCanaryDB(t, "hub")
	spokePool := newCanaryDB(t, "store1")
	cap, logger := newCaptureLogger()
	ctx := context.Background()

	execSQL(t, spokePool, saleDDL)
	// The CHECK constraint makes the canary row value fail at apply time.
	execSQL(t, hubPool, `CREATE TABLE public.sale (id int PRIMARY KEY, note text NOT NULL CHECK (note <> '`+canaryRow+`'))`)
	registerTable(t, hubPool, "public.sale", "trading")
	registerTable(t, spokePool, "public.sale", "trading")
	routeToHub(t, hubPool, "public.sale")
	if err := admin.NewCaptureInstaller(spokePool).Install(ctx, "public.sale"); err != nil {
		t.Fatalf("install spoke capture: %v", err)
	}
	registerStoreNode(t, hubPool, "store1", "active")
	execSQL(t, spokePool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')
		ON CONFLICT (node_id) DO NOTHING`)

	h := startHubWithLogger(t, hubPool, logger)
	startAgentRun(t, newAgentRunner(t, h.url, "store1", canaryToken, spokePool, logger))
	execSQL(t, spokePool, `INSERT INTO public.sale (id, note) VALUES (1, $1)`, canaryRow)

	waitFor(t, 20*time.Second, "failed push batch and push failure log", func() bool {
		var status string
		err := spokePool.QueryRow(ctx,
			`SELECT status FROM hs_batch WHERE peer = 'hub' AND channel = 'trading' ORDER BY created_at DESC LIMIT 1`).Scan(&status)
		return err == nil && status == "failed" && strings.Contains(cap.String(), "push failed")
	})
	var deadLetters int
	if err := hubPool.QueryRow(ctx, `SELECT count(*) FROM hs_dead_letter`).Scan(&deadLetters); err != nil {
		t.Fatalf("count dead letters: %v", err)
	}
	if deadLetters != 0 {
		t.Fatalf("dead letter rows = %d, want 0 (on_row_error defaults to block)", deadLetters)
	}
	logs := cap.String()
	if !strings.Contains(logs, "push failed") {
		t.Fatalf("expected push failed log, got %d log bytes", len(logs))
	}
	if strings.Contains(logs, "23514") == false {
		// The SQLSTATE class is allowed; the row value is not.
		t.Logf("logs did not mention SQLSTATE 23514")
	}
	logaudit.AssertNoRowData(t, logs, canaryRow, canaryToken, canaryPassword)
}

func TestM4Security_LogAudit_AdminPlanApplyErrors(t *testing.T) {
	pool := newCanaryDB(t, "hub")
	ctx := context.Background()
	cap, logger := newCaptureLogger()
	oldDefault := slog.Default()
	slog.SetDefault(logger)
	defer slog.SetDefault(oldDefault)

	execSQL(t, pool, `CREATE TABLE public.no_pk (note text NOT NULL)`)
	execSQL(t, pool, `INSERT INTO public.no_pk (note) VALUES ($1)`, canaryRow)

	doc := `version: 1
channels:
  catalog: {}
tables:
  public.no_pk:
    channel: catalog
routes:
  - tables: [public.no_pk]
    flows: [store->hub]
`
	f, err := syncconf.Parse([]byte(doc))
	if err != nil {
		t.Fatalf("syncconf.Parse: %v", err)
	}
	if _, err := admin.Plan(ctx, pool, f); err != nil {
		t.Fatalf("admin.Plan: %v", err)
	}
	// An invalid file is rejected before touching the database.
	if _, err := admin.Plan(ctx, pool, &syncconf.File{Version: 2}); err == nil {
		t.Fatal("admin.Plan invalid file = nil error, want error")
	}
	_, applyErr := admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
	if applyErr == nil {
		t.Fatal("admin.Apply on table without primary key = nil error, want error")
	}
	if !errors.Is(applyErr, admin.ErrPlanErrors) {
		t.Fatalf("admin.Apply err = %v, want ErrPlanErrors", applyErr)
	}
	logs := cap.String() + "\n" + applyErr.Error()
	logaudit.AssertNoRowData(t, logs, canaryRow, canaryToken, canaryPassword)
}

func TestM4Security_LogAudit_JanitorPurge(t *testing.T) {
	pool := newCanaryDB(t, "hub")
	ctx := context.Background()
	cap, logger := newCaptureLogger()

	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	fake := &clock.Fake{T: t0}
	j, err := janitor.New(janitor.Options{
		Pool:         pool,
		Clock:        fake,
		Logger:       logger,
		LocalGroup:   "hub",
		MaxOutboxAge: 168 * time.Hour,
	})
	if err != nil {
		t.Fatalf("janitor.New: %v", err)
	}
	if _, err := j.RunOnce(ctx); err != nil {
		t.Fatalf("janitor RunOnce initial: %v", err)
	}

	// Seed a row for the old day with canary row_data, plus an old node that
	// the next pass marks offline (which emits a log line).
	day := t0.Format("2006-01-02")
	execSQL(t, pool, `INSERT INTO hs_node (node_id, node_group, status, last_seen)
		VALUES ('store-old', 'store', 'active', $1)`, t0)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (day, txid, channel, commit_no, row_count)
		VALUES ($1::date, pg_current_xact_id(), 'trading', 1, 1)`, day); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("seed hs_txn: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO hs_outbox (day, seq, txid, channel, origin, table_name, op, pk, row_data)
		VALUES ($1::date, nextval('hs_outbox_seq'), pg_current_xact_id(), 'trading', 'hub', 'public.product', 'I',
		        jsonb_build_object('id', 1), jsonb_build_object('id', 1, 'note', $2::text))`, day, canaryRow); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("seed hs_outbox: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed: %v", err)
	}

	fake.T = t0.AddDate(0, 0, 10)
	j2, err := janitor.New(janitor.Options{
		Pool:         pool,
		Clock:        fake,
		Logger:       logger,
		LocalGroup:   "hub",
		MaxOutboxAge: 168 * time.Hour,
	})
	if err != nil {
		t.Fatalf("janitor.New second: %v", err)
	}
	res, err := j2.RunOnce(ctx)
	if err != nil {
		t.Fatalf("janitor RunOnce purge: %v", err)
	}
	if len(res.Dropped) == 0 {
		t.Fatalf("janitor dropped no partitions; result=%+v", res)
	}
	logs := cap.String()
	if logs == "" {
		t.Fatal("expected janitor log output at DEBUG, got none")
	}
	logaudit.AssertNoRowData(t, logs, canaryRow, canaryToken, canaryPassword)
}

func moduleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found above test directory")
		}
		dir = parent
	}
}

func TestM4Security_LogAudit_CLIHelpAndStartupConfig(t *testing.T) {
	cap, logger := newCaptureLogger()
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenPath, []byte(canaryToken+"\n"), 0o400); err != nil {
		t.Fatalf("write token file: %v", err)
	}
	if err := os.Chmod(tokenPath, 0o400); err != nil {
		t.Fatalf("chmod token file: %v", err)
	}
	hubCfgPath := filepath.Join(dir, "hub.yaml")
	hubYAML := `node_id: hub
role: hub
database_url: postgres://postgres:` + canaryPassword + `@127.0.0.1:1/postgres?sslmode=disable&connect_timeout=1
log: { level: debug, format: json }
compression: zstd
hub:
  listen: 127.0.0.1:0
  admin_listen: 127.0.0.1:0
  insecure_plaintext: true
`
	if err := os.WriteFile(hubCfgPath, []byte(hubYAML), 0o600); err != nil {
		t.Fatalf("write hub config: %v", err)
	}
	agentCfgPath := filepath.Join(dir, "agent.yaml")
	agentYAML := `node_id: store1
role: agent
database_url: postgres://postgres:` + canaryPassword + `@127.0.0.1:1/postgres?sslmode=disable&connect_timeout=1
log: { level: debug, format: json }
compression: zstd
agent:
  hub_url: https://127.0.0.1:1
  token_file: ` + tokenPath + `
  admin_listen: 127.0.0.1:0
`
	if err := os.WriteFile(agentCfgPath, []byte(agentYAML), 0o600); err != nil {
		t.Fatalf("write agent config: %v", err)
	}

	// Config logging must redact the token and DSN password.
	cfg, err := config.Load(agentCfgPath, nil)
	if err != nil {
		t.Fatalf("config.Load agent: %v", err)
	}
	logger.Info("startup config", "config", cfg)
	if s := cfg.String(); strings.Contains(s, canaryToken) || strings.Contains(s, canaryPassword) {
		t.Fatalf("Config.String leaked a canary: %s", s)
	}
	logaudit.AssertNoRowData(t, cap.String(), canaryToken, canaryPassword)

	root := moduleRoot(t)
	bin := filepath.Join(dir, "hubsync-test")
	buildCtx, buildCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer buildCancel()
	build := exec.CommandContext(buildCtx, "go", "build", "-o", bin, "./cmd/hubsync") //nolint:gosec // test builds local CLI
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build hubsync: %v\n%s", err, out)
	}

	run := func(name string, args ...string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, bin, args...) //nolint:gosec // test runs local CLI binary
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"HUBSYNC_AGENT__TOKEN_FILE="+tokenPath,
		)
		out, err := cmd.CombinedOutput()
		if ctx.Err() != nil {
			t.Fatalf("%s timed out: %v\n%s", name, err, out)
		}
		return string(out) + "\n" + func() string {
			if err != nil {
				return err.Error()
			}
			return ""
		}()
	}

	helpOut := run("--help", "--help")
	logaudit.AssertNoRowData(t, helpOut, canaryRow, canaryToken, canaryPassword)
	hubOut := run("hub startup", "hub", "--config", hubCfgPath)
	logaudit.AssertNoRowData(t, hubOut, canaryRow, canaryToken, canaryPassword)
	agentOut := run("agent startup", "agent", "--config", agentCfgPath)
	logaudit.AssertNoRowData(t, agentOut, canaryRow, canaryToken, canaryPassword)
}

func TestM4Security_LogAudit_ConsoleAuditEventsNoSecrets(t *testing.T) {
	pool := newCanaryDB(t, "hub")
	cap, logger := newCaptureLogger()
	op := ops.New(pool, ops.Options{
		Clock: &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)},
		Log:   logger,
	})
	ctx := context.Background()
	created, err := op.CreateSpoke(ctx, "CANARY-ACTOR", dto.NewSpokeRequest{ID: "store-a"}, "")
	if err != nil {
		t.Fatalf("CreateSpoke: %v", err)
	}
	rotated, err := op.RotateToken(ctx, "CANARY-ACTOR", "store-a")
	if err != nil {
		t.Fatalf("RotateToken: %v", err)
	}
	if err := op.PauseSpoke(ctx, "CANARY-ACTOR", "store-a"); err != nil {
		t.Fatalf("PauseSpoke: %v", err)
	}
	if err := op.ResumeSpoke(ctx, "CANARY-ACTOR", "store-a"); err != nil {
		t.Fatalf("ResumeSpoke: %v", err)
	}
	if err := op.ReloadSpoke(ctx, "CANARY-ACTOR", "store-a"); err != nil {
		t.Fatalf("ReloadSpoke: %v", err)
	}
	if err := op.RemoveSpoke(ctx, "CANARY-ACTOR", "store-a", true); err != nil {
		t.Fatalf("RemoveSpoke: %v", err)
	}

	logs := cap.String()
	for _, want := range []string{
		`"msg":"audit event"`, `"audit":true`, `"actor":"CANARY-ACTOR"`,
		`"action":"spoke.create"`, `"action":"node.token.rotate"`, `"action":"spoke.pause"`,
		`"action":"spoke.resume"`, `"action":"spoke.reload"`, `"action":"spoke.remove"`,
		`"target":"store-a"`,
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("audit logs missing %q:\n%s", want, logs)
		}
	}
	logaudit.AssertNoRowData(t, logs, canaryRow, canaryToken, canaryPassword, created.Token, rotated.Token)
	logaudit.AssertNoCredentials(t, logs)
}
