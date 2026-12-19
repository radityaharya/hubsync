//go:build integration

package main

import (
	"context"
	"net/url"
	"strings"
	"testing"

	"hubsync/internal/testutil"
)

func readOnlyDSN(t *testing.T, dsn string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	q := u.Query()
	q.Set("options", "-c default_transaction_read_only=on")
	u.RawQuery = strings.ReplaceAll(q.Encode(), "+", "%20")
	return u.String()
}

// TestReadOnlyCommands_WorkOnReadOnlyConnection runs the CLI commands that
// only inspect state against a connection whose default_transaction_read_only
// is on. They must not create the apply temp table hs_stage on connect, which
// PostgreSQL refuses in a read-only transaction.
func TestReadOnlyCommands_WorkOnReadOnlyConnection(t *testing.T) {
	ctx := context.Background()
	hubPool := testutil.NewMigratedDB(t, "hub")
	nodePool := testutil.NewMigratedDB(t, "store-1")
	if _, err := hubPool.Exec(ctx, `CREATE TABLE public.ro_item (id bigint PRIMARY KEY)`); err != nil {
		t.Fatalf("create hub table: %v", err)
	}
	if _, err := hubPool.Exec(ctx, `INSERT INTO public.ro_item VALUES (1)`); err != nil {
		t.Fatalf("insert hub row: %v", err)
	}
	if _, err := nodePool.Exec(ctx, `CREATE TABLE public.ro_item (id bigint PRIMARY KEY)`); err != nil {
		t.Fatalf("create node table: %v", err)
	}
	if _, err := nodePool.Exec(ctx, `INSERT INTO public.ro_item VALUES (1)`); err != nil {
		t.Fatalf("insert node row: %v", err)
	}
	hubRO := readOnlyDSN(t, testutil.DSN(t, hubPool))
	nodeRO := readOnlyDSN(t, testutil.DSN(t, nodePool))
	cfg := cliHubConfig(t, hubRO)
	syncPath := writeCLIConfigFile(t, "sync.yaml", `version: 1
channels:
  c: {}
tables:
  public.ro_item:
    channel: c
routes:
  - tables: [public.ro_item]
    flows: [store->hub]
`)

	tests := []struct {
		name string
		args []string
	}{
		{"status", []string{"status", "--json"}},
		{"discover", []string{"admin", "tables", "discover"}},
		{"plan", []string{"admin", "plan", "-f", syncPath}},
		{"verify", []string{"admin", "verify", "--table", "public.ro_item", "--hub-dsn", hubRO, "--node-dsn", nodeRO}},
		{"migrate status", []string{"admin", "migrate", "status"}},
		{"capture verify", []string{"admin", "capture", "verify"}},
		{"ownership check", []string{"admin", "ownership", "check"}},
		{"security check", []string{"admin", "security", "check"}},
		{"token list", []string{"admin", "node", "token", "list"}},
		{"batch list", []string{"admin", "batch", "list"}},
		{"deadletter list", []string{"admin", "deadletter", "list"}},
		{"conflicts list", []string{"admin", "conflicts", "list"}},
		{"purge-tombstones dry run", []string{"admin", "lww", "purge-tombstones", "--older-than", "720h"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			out, errOut, err := runCLI(t, cfg, newRootCmd(), tc.args...)
			if err != nil {
				t.Fatalf("%v failed on read-only connection: %v\nstdout:\n%s\nstderr:\n%s", tc.args, err, out, errOut)
			}
		})
	}
}

// TestReadOnlyMigrateStatus_UnmigratedDB: `admin migrate status` must report
// 0 on a fresh database without creating goose_db_version. Reading the version
// through goose's provider used to run CREATE TABLE goose_db_version, which
// fails on a read-only connection and leaves a migration table behind on a
// writable one.
func TestReadOnlyMigrateStatus_UnmigratedDB(t *testing.T) {
	pool := testutil.NewDB(t)
	cfg := cliHubConfig(t, readOnlyDSN(t, testutil.DSN(t, pool)))
	out, errOut, err := runCLI(t, cfg, newRootCmd(), "admin", "migrate", "status")
	if err != nil {
		t.Fatalf("migrate status on read-only unmigrated database failed: %v\nstdout:\n%s\nstderr:\n%s", err, out, errOut)
	}
	if got := strings.TrimSpace(out); got != "0" {
		t.Fatalf("migrate status output = %q, want 0", got)
	}
}
