//go:build integration

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"

	"hubsync/internal/admin"
	tokenauth "hubsync/internal/auth"
	"hubsync/internal/testutil"
)

func writeCLIConfigFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config %s: %v", name, err)
	}
	return path
}

func cliHubConfig(t *testing.T, dsn string) string {
	t.Helper()
	doc := fmt.Sprintf(`node_id: hub
role: hub
database_url: %s
hub:
  insecure_plaintext: true
  listen: 127.0.0.1:0
  admin_listen: 127.0.0.1:0
log:
  level: error
  format: text
`, dsn)
	return writeCLIConfigFile(t, "hub.yaml", doc)
}

func cliAgentConfig(t *testing.T, dsn, nodeID string) string {
	t.Helper()
	tokenPath := writeCLIConfigFile(t, "token", "cli-token\n")
	if err := os.Chmod(tokenPath, 0o400); err != nil {
		t.Fatalf("chmod token: %v", err)
	}
	doc := fmt.Sprintf(`node_id: %s
role: agent
database_url: %s
agent:
  hub_url: https://hub.example.com
  token_file: %s
log:
  level: error
  format: text
`, nodeID, dsn, tokenPath)
	return writeCLIConfigFile(t, "agent.yaml", doc)
}

func runCLI(t *testing.T, cfgPath string, cmd *cobra.Command, args ...string) (string, string, error) {
	t.Helper()
	if cfgPath != "" {
		t.Setenv("HUBSYNC_CONFIG", cfgPath)
	}
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(args)
	err := cmd.ExecuteContext(context.Background())
	return out.String(), errOut.String(), err
}

func TestPollCover_CLIAdminMigrateAndInit(t *testing.T) {
	t.Run("migrate up status down and unknown target", func(t *testing.T) {
		pool := testutil.NewDB(t)
		cfg := cliHubConfig(t, testutil.DSN(t, pool))
		cmd := newAdminMigrateCmd()
		if _, _, err := runCLI(t, cfg, cmd, "bogus"); err == nil || !strings.Contains(err.Error(), "unknown target") {
			t.Fatalf("migrate bogus err = %v, want unknown target", err)
		}
		if _, _, err := runCLI(t, cfg, newAdminMigrateCmd(), "up"); err != nil {
			t.Fatalf("migrate up: %v", err)
		}
		out, _, err := runCLI(t, cfg, newAdminMigrateCmd(), "status")
		if err != nil {
			t.Fatalf("migrate status: %v", err)
		}
		v, err := strconv.Atoi(strings.TrimSpace(out))
		if err != nil || v < 1 {
			t.Errorf("migrate status output = %q, want positive version number", out)
		}
		if _, _, err := runCLI(t, cfg, newAdminMigrateCmd(), "down"); err != nil {
			t.Fatalf("migrate down: %v", err)
		}
	})

	t.Run("init creates settings meta and self row", func(t *testing.T) {
		pool := testutil.NewDB(t)
		dsn := testutil.DSN(t, pool)
		cfg := cliHubConfig(t, dsn)
		out, errOut, err := runCLI(t, cfg, newAdminInitCmd())
		if err != nil {
			t.Fatalf("admin init: %v (stderr=%s)", err, errOut)
		}
		if out != "initialised node hub (group hub)\n" {
			t.Errorf("admin init output = %q", out)
		}
		ctx := context.Background()
		var metaNode, group, status string
		var schemaVersion int
		if err := pool.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'node_id'`).Scan(&metaNode); err != nil {
			t.Fatalf("read node_id meta: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT value::int FROM hs_meta WHERE key = 'schema_version'`).Scan(&schemaVersion); err != nil {
			t.Fatalf("read schema_version: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT node_group, status FROM hs_node WHERE node_id = 'hub'`).Scan(&group, &status); err != nil {
			t.Fatalf("read hub node: %v", err)
		}
		if metaNode != "hub" || schemaVersion < 1 || group != "hub" || status != "active" {
			t.Errorf("init rows = meta %q schema %d node %q/%q", metaNode, schemaVersion, group, status)
		}
		// Re-running is idempotent.
		if out2, _, err := runCLI(t, cfg, newAdminInitCmd()); err != nil || out2 != out {
			t.Errorf("second admin init = %q, %v; want same output nil error", out2, err)
		}
	})
}

func TestPollCover_CLINodeRegisterReloadAndTokens(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	cfg := cliHubConfig(t, dsn)
	ctx := context.Background()

	// Register validation errors.
	if _, _, err := runCLI(t, cfg, newAdminNodeRegisterCmd()); err == nil || !strings.Contains(err.Error(), "--node is required") {
		t.Fatalf("register missing node err = %v", err)
	}
	if _, _, err := runCLI(t, cfg, newAdminNodeRegisterCmd(), "--node", "store-a"); err == nil || !strings.Contains(err.Error(), "--group is required") {
		t.Fatalf("register missing group err = %v", err)
	}
	if _, _, err := runCLI(t, cfg, newAdminNodeRegisterCmd(), "--node", "store-a", "--group", "store", "--token-file", filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("register missing token file = nil error, want error")
	}

	out, _, err := runCLI(t, cfg, newAdminNodeRegisterCmd(), "--node", "store-a", "--group", "store")
	if err != nil {
		t.Fatalf("register store-a: %v", err)
	}
	storeAToken := strings.TrimSpace(out)
	if len(storeAToken) != tokenauth.TokenLen {
		t.Fatalf("registered token = %q length %d, want %d", storeAToken, len(storeAToken), tokenauth.TokenLen)
	}
	if _, _, err := runCLI(t, cfg, newAdminNodeRegisterCmd(), "--node", "store-a", "--group", "store"); !errors.Is(err, admin.ErrNodeExists) {
		t.Fatalf("duplicate register err = %v, want ErrNodeExists", err)
	}

	fixedPath := writeCLIConfigFile(t, "fixed-token", "fixed-token\n")
	out, _, err = runCLI(t, cfg, newAdminNodeRegisterCmd(), "--node", "store-b", "--group", "store", "--token-file", fixedPath)
	if err != nil {
		t.Fatalf("register store-b with token file: %v", err)
	}
	if out != "" {
		t.Errorf("register with --token-file printed %q, want empty", out)
	}
	var hashB []byte
	if err := pool.QueryRow(ctx, `SELECT token_hash FROM hs_node WHERE node_id = 'store-b'`).Scan(&hashB); err != nil {
		t.Fatalf("read store-b hash: %v", err)
	}
	if !bytes.Equal(hashB, tokenauth.HashToken("fixed-token")) {
		t.Errorf("store-b token_hash does not equal sha256(fixed-token)")
	}

	out, _, err = runCLI(t, cfg, newAdminNodeRegisterCmd(), "--node", "hub", "--group", "hub")
	if err != nil {
		t.Fatalf("register hub: %v", err)
	}
	if out != "" {
		t.Errorf("register hub printed %q, want empty token output", out)
	}

	// Reload sets needs_load and deletes unacked batches and cursors.
	if _, err := pool.Exec(ctx, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store-a', 'trading', 3) ON CONFLICT DO NOTHING`); err != nil {
		t.Fatalf("seed cursor: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status)
		VALUES ($1, 'store-a', 'trading', 0, 3, 1, 1, 'ready')`, uuid.New()); err != nil {
		t.Fatalf("seed batch: %v", err)
	}
	if _, _, err := runCLI(t, cfg, newAdminNodeReloadCmd()); err == nil || !strings.Contains(err.Error(), "--node is required") {
		t.Fatalf("reload missing node err = %v", err)
	}
	out, _, err = runCLI(t, cfg, newAdminNodeReloadCmd(), "--node", "store-a")
	if err != nil {
		t.Fatalf("reload store-a: %v", err)
	}
	if out != "node store-a set to needs_load\n" {
		t.Errorf("reload output = %q", out)
	}
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM hs_node WHERE node_id = 'store-a'`).Scan(&status); err != nil {
		t.Fatalf("read store-a status: %v", err)
	}
	var cursorCount, batchCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_cursor WHERE peer = 'store-a'`).Scan(&cursorCount); err != nil {
		t.Fatalf("count cursors: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_batch WHERE peer = 'store-a'`).Scan(&batchCount); err != nil {
		t.Fatalf("count batches: %v", err)
	}
	if status != "needs_load" || cursorCount != 0 || batchCount != 0 {
		t.Errorf("after reload = status %q cursors %d batches %d", status, cursorCount, batchCount)
	}
	if _, _, err := runCLI(t, cfg, newAdminNodeReloadCmd(), "--node", "missing"); !errors.Is(err, admin.ErrNodeNotFound) {
		t.Errorf("reload missing err = %v, want ErrNodeNotFound", err)
	}
	if _, _, err := runCLI(t, cfg, newAdminNodeReloadCmd(), "--node", "hub"); !errors.Is(err, admin.ErrReloadHub) {
		t.Errorf("reload hub err = %v, want ErrReloadHub", err)
	}

	// Token rotate/show success and validation.
	if _, _, err := runCLI(t, cfg, newAdminNodeTokenRotateCmd()); err == nil || !strings.Contains(err.Error(), "--node is required") {
		t.Fatalf("rotate missing node err = %v", err)
	}
	if _, _, err := runCLI(t, cfg, newAdminNodeTokenRotateCmd(), "--node", "store-a", "--grace", "-1s"); err == nil {
		t.Fatal("rotate negative grace = nil error, want error")
	}
	out, _, err = runCLI(t, cfg, newAdminNodeTokenRotateCmd(), "--node", "store-a", "--grace", "1h")
	if err != nil {
		t.Fatalf("rotate store-a: %v", err)
	}
	rotated := strings.TrimSpace(out)
	if len(rotated) != tokenauth.TokenLen || rotated == storeAToken {
		t.Errorf("rotated token = %q, want fresh token", rotated)
	}
	var prev string
	if err := pool.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'token_prev:store-a'`).Scan(&prev); err != nil {
		t.Fatalf("read token_prev: %v", err)
	}
	if !strings.Contains(prev, "|") {
		t.Errorf("token_prev value = %q, want formatted previous entry", prev)
	}
	if _, _, err := runCLI(t, cfg, newAdminNodeTokenRotateCmd(), "--node", "store-a", "--grace", "1h"); err != nil {
		t.Fatalf("second rotate: %v", err)
	}

	tokenOut := filepath.Join(t.TempDir(), "new-token")
	out, _, err = runCLI(t, cfg, newAdminNodeTokenRotateCmd(), "--node", "store-b", "--grace", "1h", "--token-file", tokenOut)
	if err != nil {
		t.Fatalf("rotate store-b to file: %v", err)
	}
	if out != tokenOut+"\n" {
		t.Errorf("rotate --token-file stdout = %q, want path only", out)
	}
	info, err := os.Stat(tokenOut)
	if err != nil {
		t.Fatalf("stat rotated token file: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o400 {
		t.Errorf("rotated token file mode = %04o, want 0400", perm)
	}
	data, err := os.ReadFile(tokenOut)
	if err != nil {
		t.Fatalf("read rotated token file: %v", err)
	}
	if tok := strings.TrimSpace(string(data)); len(tok) != tokenauth.TokenLen {
		t.Errorf("rotated token file token length = %d, want %d", len(tok), tokenauth.TokenLen)
	}

	// A token-file destination that cannot be written is rejected before
	// RotateToken commits, so the node keeps its current hash and rotation time.
	if os.Geteuid() != 0 {
		badDir := t.TempDir()
		if err := os.Chmod(badDir, 0o500); err != nil { //nolint:gosec // deliberately unwritable directory for the test
			t.Fatalf("chmod unwritable token dir: %v", err)
		}
		defer func() { _ = os.Chmod(badDir, 0o700) }() //nolint:gosec // restore directory mode for cleanup
		var beforeHash []byte
		if err := pool.QueryRow(ctx, `SELECT token_hash FROM hs_node WHERE node_id = 'store-b'`).Scan(&beforeHash); err != nil {
			t.Fatalf("read store-b hash before failed rotate: %v", err)
		}
		var beforeRotated string
		if err := pool.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'token_rotated:store-b'`).Scan(&beforeRotated); err != nil {
			t.Fatalf("read store-b rotated time before failed rotate: %v", err)
		}
		_, _, err = runCLI(t, cfg, newAdminNodeTokenRotateCmd(), "--node", "store-b", "--grace", "1h", "--token-file", filepath.Join(badDir, "token"))
		if err == nil || !strings.Contains(err.Error(), "create token file") {
			t.Fatalf("rotate store-b into unwritable dir err = %v, want token file error", err)
		}
		var afterHash []byte
		if err := pool.QueryRow(ctx, `SELECT token_hash FROM hs_node WHERE node_id = 'store-b'`).Scan(&afterHash); err != nil {
			t.Fatalf("read store-b hash after failed rotate: %v", err)
		}
		if !bytes.Equal(beforeHash, afterHash) {
			t.Error("token_hash changed after a failed --token-file preflight, want unchanged")
		}
		var afterRotated string
		if err := pool.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'token_rotated:store-b'`).Scan(&afterRotated); err != nil {
			t.Fatalf("read store-b rotated time after failed rotate: %v", err)
		}
		if afterRotated != beforeRotated {
			t.Errorf("token_rotated changed from %q to %q after failed --token-file preflight", beforeRotated, afterRotated)
		}
	}

	if _, _, err := runCLI(t, cfg, newAdminNodeTokenRotateCmd(), "--node", "missing", "--grace", "1h"); !errors.Is(err, admin.ErrNodeNotFound) {
		t.Errorf("rotate missing err = %v, want ErrNodeNotFound", err)
	}
	if _, _, err := runCLI(t, cfg, newAdminNodeTokenRotateCmd(), "--node", "hub", "--grace", "1h"); !errors.Is(err, admin.ErrTokenHubNode) {
		t.Errorf("rotate hub err = %v, want ErrTokenHubNode", err)
	}

	if _, _, err := runCLI(t, cfg, newAdminNodeTokenShowCmd()); err == nil || !strings.Contains(err.Error(), "--node is required") {
		t.Fatalf("token show missing node err = %v", err)
	}
	out, _, err = runCLI(t, cfg, newAdminNodeTokenShowCmd(), "--node", "store-a")
	if err != nil {
		t.Fatalf("token show store-a: %v", err)
	}
	if !strings.HasPrefix(out, "previous token: ") {
		t.Errorf("token show output = %q, want previous token status", out)
	}
	if _, _, err := runCLI(t, cfg, newAdminNodeTokenShowCmd(), "--node", "hub"); !errors.Is(err, admin.ErrTokenHubNode) {
		t.Errorf("token show hub err = %v, want ErrTokenHubNode", err)
	}
}

func TestPollCover_CLISecurityAndOwnership(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	cfg := cliHubConfig(t, dsn)
	ctx := context.Background()

	out, errOut, err := runCLI(t, cfg, newAdminSecurityCheckCmd())
	if err != nil {
		t.Fatalf("security check clean: %v (stderr=%s)", err, errOut)
	}
	if out != "" {
		t.Errorf("security check clean output = %q, want empty", out)
	}

	// A table with no enabled route is informational and exits 0.
	if _, err := pool.Exec(ctx, `CREATE TABLE public.cli_own (id int PRIMARY KEY)`); err != nil {
		t.Fatalf("create cli_own: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO hs_channel (channel) VALUES ('trading')`); err != nil {
		t.Fatalf("insert channel: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.cli_own', 'trading', 'row', ARRAY['id'])`); err != nil {
		t.Fatalf("insert hs_table: %v", err)
	}
	out, _, err = runCLI(t, cfg, newAdminOwnershipCheckCmd())
	if err != nil {
		t.Fatalf("ownership check: %v", err)
	}
	if !strings.Contains(out, "public.cli_own: no_route: table has no enabled route") {
		t.Errorf("ownership check output = %q, want no_route info", out)
	}
	if _, _, err := runCLI(t, cfg, newAdminOwnershipCheckCmd(), "--group", "branch"); err == nil ||
		!strings.Contains(err.Error(), "invalid --group") {
		t.Errorf("ownership check invalid group err = %v", err)
	}
}

func TestPollCover_CLIPlanAndApply(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	cfg := cliHubConfig(t, dsn)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE TABLE public.cli_sync (id int PRIMARY KEY, v text)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	syncPath := writeCLIConfigFile(t, "sync.yaml", `version: 1
channels:
  trading:
    priority: 20
    reserved_workers: 1
tables:
  public.cli_sync:
    channel: trading
routes:
  - tables: [public.cli_sync]
    flows: [hub->store]
`)

	if _, _, err := runCLI(t, cfg, newAdminPlanCmd()); err == nil || !strings.Contains(err.Error(), "--file") {
		t.Fatalf("plan missing file err = %v", err)
	}
	if _, _, err := runCLI(t, cfg, newAdminApplyCmd()); err == nil || !strings.Contains(err.Error(), "--file") {
		t.Fatalf("apply missing file err = %v", err)
	}
	if _, _, err := runCLI(t, cfg, newAdminPlanCmd(), "-f", filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Fatal("plan missing sync file = nil error, want error")
	}

	out, _, err := runCLI(t, cfg, newAdminPlanCmd(), "-f", syncPath)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	for _, want := range []string{"config hash:", "changes", "need --confirm", "public.cli_sync"} {
		if !strings.Contains(out, want) {
			t.Errorf("plan output missing %q:\n%s", want, out)
		}
	}

	// Apply without --confirm is refused for the store-targeting route.
	if _, _, err := runCLI(t, cfg, newAdminApplyCmd(), "-f", syncPath); err == nil ||
		!strings.Contains(err.Error(), "--confirm") {
		t.Fatalf("apply without confirm err = %v, want confirmation error", err)
	}
	if _, err := admin.ReadCurrent(ctx, pool); err != nil {
		t.Fatalf("ReadCurrent after refused apply: %v", err)
	}
	var versions int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_meta WHERE key = 'config_version'`).Scan(&versions); err != nil {
		t.Fatalf("count config_version: %v", err)
	}
	if versions != 0 {
		t.Errorf("refused apply wrote %d config_version rows, want 0", versions)
	}

	out, _, err = runCLI(t, cfg, newAdminApplyCmd(), "-f", syncPath, "--confirm")
	if err != nil {
		t.Fatalf("apply confirm: %v", err)
	}
	if !strings.HasPrefix(out, "applied config_version 1 (+") {
		t.Errorf("apply output = %q, want applied config_version 1", out)
	}
	out, _, err = runCLI(t, cfg, newAdminApplyCmd(), "-f", syncPath, "--confirm")
	if err != nil {
		t.Fatalf("apply idempotent: %v", err)
	}
	if out != "no changes\n" {
		t.Errorf("second apply output = %q, want no changes", out)
	}
	out, _, err = runCLI(t, cfg, newAdminPlanCmd(), "-f", syncPath)
	if err != nil {
		t.Fatalf("plan after apply: %v", err)
	}
	if !strings.Contains(out, "no changes") {
		t.Errorf("plan after apply output = %q, want no changes", out)
	}
}

func TestPollCover_CLIBackfillAndCapture(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	cfg := cliHubConfig(t, dsn)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE TABLE public.cli_bf (id int PRIMARY KEY, v text)`); err != nil {
		t.Fatalf("create cli_bf: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO public.cli_bf VALUES (1, 'a'), (2, 'b'), (3, 'c')`); err != nil {
		t.Fatalf("insert cli_bf: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO hs_channel (channel) VALUES ('trading')`); err != nil {
		t.Fatalf("insert channel: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.cli_bf', 'trading', 'row', ARRAY['id'])`); err != nil {
		t.Fatalf("insert hs_table: %v", err)
	}

	if _, _, err := runCLI(t, cfg, newAdminBackfillCmd()); err == nil || !strings.Contains(err.Error(), "--table") {
		t.Fatalf("backfill missing table err = %v", err)
	}
	if _, _, err := runCLI(t, cfg, newAdminBackfillCmd(), "--table", "public.cli_bf", "--chunk-rows", "0"); err == nil ||
		!strings.Contains(err.Error(), "must be positive") {
		t.Fatalf("backfill zero chunk err = %v", err)
	}
	out, _, err := runCLI(t, cfg, newAdminBackfillCmd(), "--table", "public.cli_bf", "--chunk-rows", "2")
	if err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if out != "backfilled public.cli_bf: 3 rows in 2 chunks\n" {
		t.Errorf("backfill output = %q, want 3 rows in 2 chunks", out)
	}
	if _, _, err := runCLI(t, cfg, newAdminBackfillCmd(), "--table", "public.unregistered"); err == nil ||
		!strings.Contains(err.Error(), "not registered") {
		t.Errorf("backfill unregistered err = %v", err)
	}

	// Capture CLI install --all, verify and remove.
	if _, _, err := runCLI(t, cfg, newAdminCaptureInstallCmd()); err == nil || !strings.Contains(err.Error(), "--table or --all") {
		t.Fatalf("capture install no flags err = %v", err)
	}
	if _, _, err := runCLI(t, cfg, newAdminCaptureInstallCmd(), "--table", "public.cli_bf", "--all"); err == nil {
		t.Fatal("capture install both flags = nil error, want error")
	}
	if _, _, err := runCLI(t, cfg, newAdminCaptureRemoveCmd()); err == nil || !strings.Contains(err.Error(), "--table is required") {
		t.Fatalf("capture remove missing table err = %v", err)
	}
	if _, _, err := runCLI(t, cfg, newAdminCaptureInstallCmd(), "--all"); err != nil {
		t.Fatalf("capture install --all: %v", err)
	}
	out, _, err = runCLI(t, cfg, newAdminCaptureVerifyCmd())
	if err != nil {
		t.Fatalf("capture verify: %v", err)
	}
	if out != "capture ok\n" {
		t.Errorf("capture verify output = %q, want capture ok", out)
	}
	if _, _, err := runCLI(t, cfg, newAdminCaptureInstallCmd(), "--table", "public.cli_cap_one"); err == nil ||
		!strings.Contains(err.Error(), "not registered") {
		t.Errorf("capture install unregistered err = %v", err)
	}
	if _, _, err := runCLI(t, cfg, newAdminCaptureRemoveCmd(), "--table", "public.cli_bf"); err != nil {
		t.Fatalf("capture remove: %v", err)
	}
	var triggers int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_trigger WHERE tgrelid = 'public.cli_bf'::regclass AND NOT tgisinternal`).Scan(&triggers); err != nil {
		t.Fatalf("count triggers after remove: %v", err)
	}
	if triggers != 0 {
		t.Errorf("triggers after capture remove = %d, want 0", triggers)
	}

	// An orphan table removed from hs_table can still be cleaned up by CLI.
	if _, _, err := runCLI(t, cfg, newAdminCaptureInstallCmd(), "--table", "public.cli_bf"); err != nil {
		t.Fatalf("capture reinstall: %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM hs_table WHERE table_name = 'public.cli_bf'`); err != nil {
		t.Fatalf("delete hs_table row: %v", err)
	}
	out, _, err = runCLI(t, cfg, newAdminCaptureVerifyCmd())
	if err == nil || !strings.Contains(out, "orphan_trigger") {
		t.Fatalf("capture verify orphan err=%v out=%q, want orphan_trigger drift", err, out)
	}
	if _, _, err := runCLI(t, cfg, newAdminCaptureRemoveCmd(), "--table", "public.cli_bf"); err != nil {
		t.Fatalf("capture remove orphan: %v", err)
	}
	out, _, err = runCLI(t, cfg, newAdminCaptureVerifyCmd())
	if err != nil || out != "capture ok\n" {
		t.Fatalf("capture verify after orphan remove err=%v out=%q, want capture ok", err, out)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_trigger WHERE tgrelid = 'public.cli_bf'::regclass AND NOT tgisinternal`).Scan(&triggers); err != nil {
		t.Fatalf("count triggers after orphan remove: %v", err)
	}
	if triggers != 0 {
		t.Errorf("triggers after orphan capture remove = %d, want 0", triggers)
	}
}

func TestPollCover_CLIBatchAndDeadLetter(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	cfg := cliHubConfig(t, dsn)
	ctx := context.Background()

	b1, b2 := uuid.New(), uuid.New()
	if _, err := pool.Exec(ctx, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, last_error)
		VALUES ($1, 'store-a', 'trading', 0, 5, 1, 2, 'failed', 2, 'apply: boom'),
		       ($2, 'store-a', 'catalog', 0, 7, 1, 3, 'failed', 1, 'apply: poison')`, b1, b2); err != nil {
		t.Fatalf("insert batches: %v", err)
	}

	out, _, err := runCLI(t, cfg, newAdminBatchListCmd(), "--status", "failed", "--peer", "store-a", "--limit", "10")
	if err != nil {
		t.Fatalf("batch list: %v", err)
	}
	if !strings.Contains(out, b1.String()) || !strings.Contains(out, b2.String()) || !strings.Contains(out, "apply: boom") {
		t.Errorf("batch list output = %q", out)
	}

	if _, _, err := runCLI(t, cfg, newAdminBatchRetryCmd(), "bad-uuid"); err == nil ||
		!strings.Contains(err.Error(), "invalid batch id") {
		t.Fatalf("batch retry bad id err = %v", err)
	}
	out, _, err = runCLI(t, cfg, newAdminBatchRetryCmd(), b1.String(), "--by", "alice")
	if err != nil {
		t.Fatalf("batch retry: %v", err)
	}
	if out != fmt.Sprintf("batch %s set to ready for retry\n", b1) {
		t.Errorf("batch retry output = %q", out)
	}
	if _, _, err := runCLI(t, cfg, newAdminBatchRetryCmd(), uuid.New().String()); !errors.Is(err, admin.ErrBatchNotFound) {
		t.Errorf("batch retry unknown err = %v, want ErrBatchNotFound", err)
	}
	if _, _, err := runCLI(t, cfg, newAdminBatchRetryCmd(), b1.String()); !errors.Is(err, admin.ErrBatchNotFailed) {
		t.Errorf("batch retry non-failed err = %v, want ErrBatchNotFailed", err)
	}

	if _, _, err := runCLI(t, cfg, newAdminBatchSkipCmd(), "bad-uuid", "--confirm"); err == nil ||
		!strings.Contains(err.Error(), "invalid batch id") {
		t.Fatalf("batch skip bad id err = %v", err)
	}
	out, _, err = runCLI(t, cfg, newAdminBatchSkipCmd(), b2.String(), "--confirm", "--by", "bob")
	if err != nil {
		t.Fatalf("batch skip: %v", err)
	}
	if out != fmt.Sprintf("batch %s skipped (acked), cursor advanced\n", b2) {
		t.Errorf("batch skip output = %q", out)
	}
	var ackedNo int64
	if err := pool.QueryRow(ctx, `SELECT acked_no FROM hs_cursor WHERE peer = 'store-a' AND channel = 'catalog'`).Scan(&ackedNo); err != nil {
		t.Fatalf("read skip cursor: %v", err)
	}
	if ackedNo != 7 {
		t.Errorf("skip cursor acked_no = %d, want 7", ackedNo)
	}

	var dlID int64
	if _, err := pool.Exec(ctx, `INSERT INTO hs_applied_batch (peer, batch_id) VALUES ('store-a', $1)`, b2); err != nil {
		t.Fatalf("insert applied batch: %v", err)
	}
	if err := pool.QueryRow(ctx, `
		INSERT INTO hs_dead_letter (batch_id, commit_no, error, rows)
		VALUES ($1, 7, 'whole txn failed', '[{"t":"public.t","op":"I","pk":{"id":1}}]'::jsonb)
		RETURNING id`, b2).Scan(&dlID); err != nil {
		t.Fatalf("insert dead letter: %v", err)
	}
	out, _, err = runCLI(t, cfg, newAdminDeadletterListCmd(), "--limit", "10")
	if err != nil {
		t.Fatalf("deadletter list: %v", err)
	}
	if !strings.Contains(out, b2.String()) || !strings.Contains(out, "store-a") || !strings.Contains(out, "public.t") {
		t.Errorf("deadletter list output = %q", out)
	}
	out, _, err = runCLI(t, cfg, newAdminDeadletterShowCmd(), strconv.FormatInt(dlID, 10))
	if err != nil {
		t.Fatalf("deadletter show: %v", err)
	}
	if !strings.Contains(out, `public.t I {"id": 1}`) || strings.Contains(out, "SECRET") {
		t.Errorf("deadletter show output = %q", out)
	}
	out, errOut, err := runCLI(t, cfg, newAdminDeadletterShowCmd(), strconv.FormatInt(dlID, 10), "--rows")
	if err != nil {
		t.Fatalf("deadletter show --rows: %v", err)
	}
	if !strings.Contains(out, "public.t") || !strings.Contains(errOut, "business data") {
		t.Errorf("deadletter show --rows out=%q err=%q", out, errOut)
	}
	if _, _, err := runCLI(t, cfg, newAdminDeadletterShowCmd(), "not-an-id"); err == nil ||
		!strings.Contains(err.Error(), "invalid id") {
		t.Fatalf("deadletter show bad id err = %v", err)
	}
	if _, _, err := runCLI(t, cfg, newAdminDeadletterShowCmd(), "999999"); !errors.Is(err, admin.ErrDeadLetterNotFound) {
		t.Errorf("deadletter show missing err = %v, want ErrDeadLetterNotFound", err)
	}
}

func TestPollCover_CLIRewindNodeAndLocal(t *testing.T) {
	t.Run("hub node rewind", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, "hub")
		dsn := testutil.DSN(t, pool)
		cfg := cliHubConfig(t, dsn)
		ctx := context.Background()
		if _, err := admin.RegisterNode(ctx, pool, "store-rw", "store", bytes.NewReader(make([]byte, 32))); err != nil {
			t.Fatalf("register node: %v", err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store-rw', 'trading', 5)`); err != nil {
			t.Fatalf("insert cursor: %v", err)
		}
		now := time.Now().UTC().Truncate(time.Second)
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin seed: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', '3', true)`); err != nil {
			t.Fatalf("set commit_no: %v", err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (channel, commit_no, started_at) VALUES ('trading', 3, $1)`, now.Add(-2*time.Hour)); err != nil {
			t.Fatalf("insert hs_txn: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit seed: %v", err)
		}
		to := now.Add(-3 * time.Hour).Format(time.RFC3339)
		out, _, err := runCLI(t, cfg, newAdminRewindCmd(), "--node", "store-rw", "--to", to)
		if err != nil {
			t.Fatalf("rewind --node: %v", err)
		}
		if !strings.Contains(out, "channel trading: acked_no 5 -> 2\n") || !strings.Contains(out, "0 batches reset\n") {
			t.Errorf("rewind --node output = %q", out)
		}
		var ackedNo int64
		if err := pool.QueryRow(ctx, `SELECT acked_no FROM hs_cursor WHERE peer = 'store-rw' AND channel = 'trading'`).Scan(&ackedNo); err != nil {
			t.Fatalf("read rewound cursor: %v", err)
		}
		if ackedNo != 2 {
			t.Errorf("cursor after rewind = %d, want 2", ackedNo)
		}
	})

	t.Run("spoke local rewind", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, "store-rw")
		dsn := testutil.DSN(t, pool)
		cfg := cliAgentConfig(t, dsn, "store-rw")
		ctx := context.Background()
		if _, err := pool.Exec(ctx, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('store-rw', 'store', 'active')`); err != nil {
			t.Fatalf("insert local node: %v", err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('hub', 'trading', 5)`); err != nil {
			t.Fatalf("insert hub cursor: %v", err)
		}
		now := time.Now().UTC().Truncate(time.Second)
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin seed: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', '3', true)`); err != nil {
			t.Fatalf("set commit_no: %v", err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (channel, commit_no, started_at) VALUES ('trading', 3, $1)`, now.Add(-2*time.Hour)); err != nil {
			t.Fatalf("insert hs_txn: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit seed: %v", err)
		}
		to := now.Add(-3 * time.Hour).Format(time.RFC3339)
		out, _, err := runCLI(t, cfg, newAdminRewindCmd(), "--local", "--to", to)
		if err != nil {
			t.Fatalf("rewind --local: %v", err)
		}
		if !strings.Contains(out, "channel trading: acked_no 5 -> 2\n") {
			t.Errorf("rewind --local output = %q", out)
		}
		var ackedNo int64
		if err := pool.QueryRow(ctx, `SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = 'trading'`).Scan(&ackedNo); err != nil {
			t.Fatalf("read local cursor: %v", err)
		}
		if ackedNo != 2 {
			t.Errorf("local cursor after rewind = %d, want 2", ackedNo)
		}
	})
}

func TestPollCover_CLIVerifyOpenFailure(t *testing.T) {
	cmd := newAdminVerifyCmd()
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs([]string{"--hub-dsn", "postgres://%zz", "--node-dsn", "postgres://%zz", "--table", "public.t"})
	if err := cmd.Execute(); err == nil || !strings.Contains(err.Error(), "open hub database") {
		t.Fatalf("verify bad DSN err = %v, want open hub database error", err)
	}
}

func TestPollCover_CLIRootAndConfigErrors(t *testing.T) {
	root := newRootCmd()
	if root.Use != "hubsync" || root.Version != version {
		t.Errorf("rootcmd = Use %q Version %q, want hubsync/%q", root.Use, root.Version, version)
	}
	for _, sub := range []string{"hub", "agent", "admin"} {
		if _, _, err := root.Find([]string{sub}); err != nil {
			t.Errorf("root missing subcommand %s: %v", sub, err)
		}
	}
	// Missing config file surfaces from loadConfig through a command.
	missing := filepath.Join(t.TempDir(), "missing.yaml")
	if _, _, err := runCLI(t, missing, newAdminNodeReloadCmd(), "--node", "store-a"); err == nil ||
		!strings.Contains(err.Error(), "load config") {
		t.Errorf("missing config err = %v, want load config error", err)
	}
	// openAdminPool surfaces invalid database DSN.
	bad := writeCLIConfigFile(t, "bad.yaml", `node_id: hub
role: hub
database_url: "postgres://%zz"
hub:
  insecure_plaintext: true
  listen: 127.0.0.1:0
  admin_listen: 127.0.0.1:0
`)
	if _, _, err := runCLI(t, bad, newAdminMigrateCmd(), "up"); err == nil ||
		!strings.Contains(err.Error(), "admin: open database") {
		t.Errorf("bad DSN migrate err = %v, want open database error", err)
	}
}
