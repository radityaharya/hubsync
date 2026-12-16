//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hubsync/internal/admin"
	"hubsync/internal/config"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
)

func dxRunRoot(t *testing.T, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	root := newRootCmd()
	var out, errOut bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&errOut)
	root.SetArgs(args)
	err = root.ExecuteContext(context.Background())
	return out.String(), errOut.String(), err
}

func dxHubConfig(t *testing.T, dsn string) string {
	t.Helper()
	return writeCLIConfigFile(t, "hub.yaml", "node_id: hub\nrole: hub\ndatabase_url: "+dsn+"\nhub:\n  insecure_plaintext: true\n  listen: 127.0.0.1:0\n  admin_listen: 127.0.0.1:0\n")
}

func TestDX1_StatusCmd_Integration(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil {
		t.Fatal(err)
	}
	cfg := dxHubConfig(t, testutil.DSN(t, pool))

	// no spokes: healthy, friendly empty state
	out, _, err := dxRunRoot(t, "status", "--config", cfg)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if !strings.Contains(out, "no spokes registered") {
		t.Errorf("empty status:\n%s", out)
	}

	// one spoke that never said hello is disconnected -> exit code 1 by contract
	if err := admin.RegisterNodeWithToken(ctx, pool, "store-1", "store", "tok"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE hs_node SET status = 'active' WHERE node_id = 'store-1'`); err != nil {
		t.Fatal(err)
	}
	cfgLoaded, err := config.Load(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	code, err := runStatus(ctx, cfgLoaded, statusFlags{json: true}, &buf, realStatusDeps())
	if err != nil {
		t.Fatalf("runStatus: %v", err)
	}
	if code != 1 {
		t.Errorf("exit code = %d, want 1 (disconnected)", code)
	}
	var rep struct {
		FormatVersion int `json:"format_version"`
		Hub           struct {
			CLIVersion string `json:"cli_version"`
		} `json:"hub"`
		Spokes []struct {
			ID, State string
		} `json:"spokes"`
		Health   string `json:"health"`
		ExitCode int    `json:"exit_code"`
	}
	if err := json.Unmarshal(buf.Bytes(), &rep); err != nil {
		t.Fatalf("decode: %v\n%s", err, buf.String())
	}
	if rep.FormatVersion != 1 || len(rep.Spokes) != 1 || rep.Spokes[0].State != "disconnected" || rep.Health != "degraded" || rep.ExitCode != 1 {
		t.Errorf("report = %+v", rep)
	}

	// seen just now and caught up: healthy -> exit 0
	if _, err := pool.Exec(ctx, `UPDATE hs_node SET last_seen = now() WHERE node_id = 'store-1'`); err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	code, err = runStatus(ctx, cfgLoaded, statusFlags{}, &buf, realStatusDeps())
	if err != nil || code != 0 {
		t.Fatalf("code = %d err = %v\n%s", code, err, buf.String())
	}
	if !strings.Contains(buf.String(), "store-1") || !strings.Contains(buf.String(), "in sync") || !strings.Contains(buf.String(), "health: healthy (exit 0)") {
		t.Errorf("healthy status:\n%s", buf.String())
	}
}

func TestDX1_StatusCmd_WatchWithoutTTY_Integration(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	cfgPath := dxHubConfig(t, testutil.DSN(t, pool))
	cfg, err := config.Load(cfgPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	deps := realStatusDeps()
	deps.isTTY = func() bool { return false }
	done := make(chan struct{})
	var buf bytes.Buffer
	go func() {
		defer close(done)
		if _, err := runStatus(context.Background(), cfg, statusFlags{watch: time.Second}, &buf, deps); err != nil {
			t.Errorf("runStatus: %v", err)
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("--watch without a TTY did not return after one snapshot")
	}
	if strings.Contains(buf.String(), "\x1b[") {
		t.Errorf("escape codes without a TTY: %q", buf.String())
	}
}

func TestDX1_StatusCmd_WrongRoleAndHints_Integration(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-1")
	dir := t.TempDir()
	tok := filepath.Join(dir, "token")
	if err := os.WriteFile(tok, []byte("t"), 0o600); err != nil {
		t.Fatal(err)
	}
	agentCfg := writeCLIConfigFile(t, "agent.yaml", "node_id: store-1\nrole: agent\ndatabase_url: "+testutil.DSN(t, pool)+"\nagent:\n  hub_url: https://hub.example.com\n  token_file: "+tok+"\n")
	_, _, err := dxRunRoot(t, "status", "--config", agentCfg)
	if err == nil {
		t.Fatal("status accepted an agent config")
	}
	want := "error: this config has role \"agent\" but the command needs role \"hub\"\n  fix: pass the hub config with --config, or run \"hubsync agent\" to start this agent config"
	if err.Error() != want {
		t.Errorf("error =\n%s\nwant\n%s", err.Error(), want)
	}

	// migrations not applied: the empty database has no hs_ tables
	empty := testutil.NewDB(t)
	cfg := dxHubConfig(t, testutil.DSN(t, empty))
	_, _, err = dxRunRoot(t, "status", "--config", cfg)
	if err == nil {
		t.Fatal("status succeeded on an unmigrated database")
	}
	if !strings.HasPrefix(err.Error(), "error: the hubsync tables are missing in this database (") ||
		!strings.HasSuffix(err.Error(), "\n  fix: run \"hubsync admin migrate up\" first, or \"hubsync admin init\" on a new node") {
		t.Errorf("unmigrated error = %q", err.Error())
	}

	// database unreachable
	dead := writeCLIConfigFile(t, "dead.yaml", "node_id: hub\nrole: hub\ndatabase_url: postgres://hubsync:s3cr3t@127.0.0.1:1/x?sslmode=disable&connect_timeout=2\nhub:\n  insecure_plaintext: true\n")
	_, _, err = dxRunRoot(t, "status", "--config", dead)
	if err == nil {
		t.Fatal("status succeeded without a database")
	}
	if want := "error: cannot connect to the database at 127.0.0.1:1: connection refused\n  fix: check database_url in the config file and that PostgreSQL is running and reachable from this host"; err.Error() != want {
		t.Errorf("unreachable error =\n%s\nwant\n%s", err.Error(), want)
	}
	if strings.Contains(err.Error(), "s3cr3t") {
		t.Errorf("password leaked: %v", err)
	}
}

// TestDX3_InitThenAdminInit_Integration is the whole `hubsync init hub` path:
// the generated file is accepted by the loader and by `admin init`.
func TestDX3_InitThenAdminInit_Integration(t *testing.T) {
	pool := testutil.NewDB(t)
	dsn := testutil.DSN(t, pool)
	dir := t.TempDir()
	if _, _, err := dxRunRoot(t, "init", "hub", "--dir", dir, "--database-url", dsn); err != nil {
		t.Fatalf("init hub: %v", err)
	}
	for _, f := range []string{"tls.crt", "tls.key"} {
		if err := os.WriteFile(filepath.Join(dir, f), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfgPath := filepath.Join(dir, "config.yaml")
	out, _, err := dxRunRoot(t, "admin", "init", "--config", cfgPath)
	if err != nil {
		t.Fatalf("admin init with a generated config: %v", err)
	}
	if !strings.Contains(out, "initialised node hub (group hub)") {
		t.Errorf("admin init output: %q", out)
	}
	out, _, err = dxRunRoot(t, "status", "--config", cfgPath)
	if err != nil || !strings.Contains(out, "health: healthy") {
		t.Errorf("status after init: %v\n%s", err, out)
	}
}

// TestDX2_DiscoverCmdThenPlan_Integration runs discover through the CLI,
// fills the routes and checks the file with the real admin plan.
func TestDX2_DiscoverCmdThenPlan_Integration(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	if _, err := pool.Exec(ctx, `
CREATE TABLE product (id bigint PRIMARY KEY, name text);
CREATE TABLE price (id bigint PRIMARY KEY, product_id bigint REFERENCES product(id) DEFERRABLE INITIALLY IMMEDIATE, amount numeric);
CREATE TABLE sale (store_id int, no bigint, PRIMARY KEY (store_id, no));
CREATE TABLE audit_log (at timestamptz, msg text);`); err != nil {
		t.Fatal(err)
	}
	cfg := dxHubConfig(t, testutil.DSN(t, pool))

	table, _, err := dxRunRoot(t, "admin", "tables", "discover", "--config", cfg)
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	for _, want := range []string{"public.product", "public.price", "public.sale", "not replicated: no primary key", "3 of 4 tables can be replicated in 2 channels"} {
		if !strings.Contains(table, want) {
			t.Errorf("table output lacks %q:\n%s", want, table)
		}
	}

	y, _, err := dxRunRoot(t, "admin", "tables", "discover", "--config", cfg, "--yaml")
	if err != nil {
		t.Fatalf("discover --yaml: %v", err)
	}
	f, err := syncconf.Parse([]byte(y))
	if err != nil {
		t.Fatalf("Parse: %v\n%s", err, y)
	}
	f.Routes = []syncconf.RouteSpec{
		{Tables: []string{"public.product", "public.price"}, Flows: []syncconf.Flow{"hub->store"}},
		{Tables: []string{"public.sale"}, Flows: []syncconf.Flow{"store->hub"}},
	}
	if err := f.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	plan, err := admin.Plan(ctx, pool, f)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	for _, p := range plan.Problems {
		if p.Severity == admin.SeverityError {
			t.Errorf("plan problem: %s", p)
		}
	}
	if plan.Blocked {
		t.Errorf("plan blocked")
	}
}
