//go:build integration

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hubsync/internal/clock"
	"hubsync/internal/console/auth"
	"hubsync/internal/console/dto"
	"hubsync/internal/testutil"
)

func discardSlog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestConsoleWire_AdminConsoleResetPasswordWithDB(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")

	a0, err := auth.New(pool, auth.Options{Clock: clock.Real{}, Log: discardSlog()})
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	created, err := a0.EnsureCredentials(ctx)
	if err != nil {
		t.Fatalf("EnsureCredentials: %v", err)
	}
	if !created.Created || created.Password == "" {
		t.Fatalf("EnsureCredentials = %+v, want created credentials", created)
	}

	dsn := testutil.DSN(t, pool)
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	doc := fmt.Sprintf("node_id: hub\nrole: hub\ndatabase_url: %s\nhub:\n  insecure_plaintext: true\n", dsn)
	if err := os.WriteFile(cfgPath, []byte(doc), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	t.Setenv("HUBSYNC_CONFIG", cfgPath)

	cmd := newAdminConsoleResetPasswordCmd()
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(nil)
	ctxRun, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := cmd.ExecuteContext(ctxRun); err != nil {
		t.Fatalf("Execute reset-password: %v (stderr=%s)", err, errOut.String())
	}

	stdout := out.String()
	if strings.Count(stdout, "\n") != 1 {
		t.Fatalf("stdout = %q, want exactly one line", stdout)
	}
	fields := strings.Fields(strings.TrimSpace(stdout))
	if len(fields) != 2 {
		t.Fatalf("stdout fields = %v, want username and password", fields)
	}
	user, pass := fields[0], fields[1]
	if user != created.Username {
		t.Errorf("username = %q, want %q", user, created.Username)
	}
	if pass == "" || pass == created.Password {
		t.Errorf("new password = %q, want a fresh password different from the initial one", pass)
	}
	if strings.Count(stdout, pass) != 1 {
		t.Errorf("stdout prints the new password %d times, want 1", strings.Count(stdout, pass))
	}
	// stderr carries only the structured audit event for the reset (actor,
	// action, target); never the password.
	for _, line := range strings.Split(strings.TrimSpace(errOut.String()), "\n") {
		if line == "" {
			continue
		}
		if !strings.Contains(line, `"msg":"audit event"`) || !strings.Contains(line, `"action":"console.password.reset"`) {
			t.Errorf("stderr line = %q, want only the console.password.reset audit event", line)
		}
	}
	if strings.Contains(errOut.String(), pass) {
		t.Errorf("stderr leaked the new password")
	}

	a1, err := auth.New(pool, auth.Options{Clock: clock.Real{}, Log: discardSlog()})
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	login := func(password string) error {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/console/api/login", nil)
		req.RemoteAddr = "203.0.113.9:4321"
		return a1.Login(context.Background(), rec, req, dto.LoginRequest{Username: user, Password: password})
	}
	if err := login(created.Password); !errors.Is(err, dto.ErrUnauthorized) {
		t.Errorf("login with old password err = %v, want ErrUnauthorized", err)
	}
	if err := login(pass); err != nil {
		t.Errorf("login with reset password err = %v, want nil", err)
	}

	var initial string
	if err := pool.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'console_admin_initial'`).Scan(&initial); err != nil {
		t.Fatalf("read console_admin_initial: %v", err)
	}
	if initial != "1" {
		t.Errorf("console_admin_initial = %q, want 1 after reset", initial)
	}
}
