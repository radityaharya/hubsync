//go:build integration

package main

import (
	"context"
	"strings"
	"testing"

	"hubsync/internal/testutil"
)

func TestD035_PlanCmdWarningsPrintedOnce(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)
	cfg := cliHubConfig(t, dsn)
	if _, err := pool.Exec(context.Background(),
		`CREATE UNLOGGED TABLE public.plan_cache (id int PRIMARY KEY)`); err != nil {
		t.Fatalf("create unlogged table: %v", err)
	}
	syncPath := writeCLIConfigFile(t, "sync.yaml", `version: 1
channels:
  c: {}
tables:
  public.plan_cache:
    channel: c
routes:
  - tables: [public.plan_cache]
    flows: [store->hub]
`)

	out, errOut, err := runCLI(t, cfg, newAdminPlanCmd(), "-f", syncPath)
	if err != nil {
		t.Fatalf("plan: %v (stderr=%s)", err, errOut)
	}
	if strings.Contains(out, "table_unlogged") {
		t.Errorf("stdout includes eligibility warning:\n%s", out)
	}
	if got := strings.Count(errOut, "table_unlogged"); got != 1 {
		t.Errorf("stderr has %d table_unlogged lines, want 1:\n%s", got, errOut)
	}
	if !strings.Contains(errOut, "warning public.plan_cache table_unlogged:") {
		t.Errorf("stderr = %q, want the one warning line", errOut)
	}

	// The test database role owns the table, so admin plan also reports the
	// ownership warning owner_not_hubsync (stdout); --strict counts both, and
	// the eligibility warning is still counted once.
	if !strings.Contains(out, "owner_not_hubsync") {
		t.Errorf("stdout lacks the ownership warning:\n%s", out)
	}
	_, strictErrOut, err := runCLI(t, cfg, newAdminPlanCmd(), "-f", syncPath, "--strict")
	if err == nil || !strings.Contains(err.Error(), "--strict: 2 warning(s)") {
		t.Errorf("--strict error = %v, want two warnings counted (table_unlogged once, owner_not_hubsync)", err)
	}
	if got := strings.Count(strictErrOut, "table_unlogged"); got != 1 {
		t.Errorf("--strict stderr has %d table_unlogged lines, want 1:\n%s", got, strictErrOut)
	}
}
