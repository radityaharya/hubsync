//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"hubsync/internal/admin"
	"hubsync/internal/testutil"
)

func writeTempConfig(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestDoctorCmdIntegration_HubAllOK(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	path := writeTempConfig(t, `node_id: hub
role: hub
database_url: `+dsn+`
hub:
  insecure_plaintext: true
`)
	var out bytes.Buffer
	code, err := runDoctor(context.Background(), path, []string{}, false, &out, realDoctorDeps())
	if err != nil {
		t.Fatalf("runDoctor: %v", err)
	}
	if code != 0 {
		t.Fatalf("exit code = %d, want 0; output:\n%s", code, out.String())
	}
	for _, want := range []string{
		"[OK", "config:", "role:", "database:", "server_version:", "privileges:",
		"schema:", "capture:", "capture_functions:", "max_connections:",
		"track_functions:", "timeouts:", "pg_stat_statements:", "console:",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output missing %q:\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), "[FAIL") || strings.Contains(out.String(), "[WARN") {
		t.Errorf("healthy hub output has warnings or failures:\n%s", out.String())
	}
	if strings.Contains(out.String(), dsn) {
		t.Errorf("output leaked database DSN:\n%s", out.String())
	}
}

func TestDoctorCmdIntegration_AgentAgainstRealHub(t *testing.T) {
	hub := testutil.StartHub(t)
	token, err := admin.RegisterNode(context.Background(), hub.Pool, "store1", "store", rand.Reader)
	if err != nil {
		t.Fatalf("register node: %v", err)
	}
	spoke := testutil.NewMigratedDB(t, "store1")
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenPath, []byte(token), 0o400); err != nil {
		t.Fatal(err)
	}
	path := writeTempConfig(t, `node_id: store1
role: agent
database_url: `+testutil.DSN(t, spoke)+`
agent:
  hub_url: `+hub.URL+`
  token_file: `+tokenPath+`
  insecure_plaintext: true
  poll_interval: 5s
  max_parallel_channels: 2
  max_attempts: 10
`)
	var out bytes.Buffer
	code, err := runDoctor(context.Background(), path, []string{}, false, &out, realDoctorDeps())
	if err != nil {
		t.Fatalf("runDoctor: %v", err)
	}
	if code != 0 {
		t.Fatalf("exit code = %d, want 0; output:\n%s", code, out.String())
	}
	for _, want := range []string{
		"hub_reachability:", "clock_skew:", "token_file:", "token_auth:", "disk_free:",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output missing %q:\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), token) {
		t.Errorf("output leaked API token:\n%s", out.String())
	}
}

func TestDoctorCmdIntegration_WarnExits1(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	var dbName string
	if err := pool.QueryRow(context.Background(), `SELECT current_database()`).Scan(&dbName); err != nil {
		t.Fatalf("current_database: %v", err)
	}
	if _, err := pool.Exec(context.Background(), `ALTER DATABASE "`+strings.ReplaceAll(dbName, `"`, `""`)+`" SET idle_in_transaction_session_timeout = '5s'`); err != nil {
		t.Fatalf("alter database: %v", err)
	}
	dsn := testutil.DSN(t, pool)
	path := writeTempConfig(t, `node_id: hub
role: hub
database_url: `+dsn+`
hub:
  insecure_plaintext: true
`)
	var out bytes.Buffer
	code, err := runDoctor(context.Background(), path, []string{}, false, &out, realDoctorDeps())
	if err != nil {
		t.Fatalf("runDoctor: %v", err)
	}
	if code != 1 {
		t.Fatalf("exit code = %d, want 1; output:\n%s", code, out.String())
	}
	if !strings.Contains(out.String(), "[WARN") || !strings.Contains(out.String(), "idle_in_transaction_session_timeout") {
		t.Errorf("output missing warning:\n%s", out.String())
	}
}
