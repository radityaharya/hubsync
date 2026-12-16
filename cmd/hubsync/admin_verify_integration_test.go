//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/testutil"
	"hubsync/internal/verify"
)

func cliPair(t *testing.T) (hub, node *pgxpool.Pool) {
	t.Helper()
	hub = testutil.NewMigratedDB(t, "hub")
	node = testutil.NewMigratedDB(t, "store-017")
	ctx := context.Background()
	for _, p := range []*pgxpool.Pool{hub, node} {
		if _, err := p.Exec(ctx, `CREATE TABLE public.cli_items (id int PRIMARY KEY, v text NOT NULL)`); err != nil {
			t.Fatalf("create table: %v", err)
		}
		if _, err := p.Exec(ctx, `INSERT INTO public.cli_items (id, v)
			SELECT g, 'v-' || g FROM generate_series(1, 100) g`); err != nil {
			t.Fatalf("insert rows: %v", err)
		}
	}
	return hub, node
}

func TestM4VerifyCmd_CobraEqualAndJSON(t *testing.T) {
	hub, node := cliPair(t)
	hubDSN := testutil.DSN(t, hub)
	nodeDSN := testutil.DSN(t, node)

	t.Run("text equal exits nil", func(t *testing.T) {
		cmd := newAdminVerifyCmd()
		var out, errOut bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(&errOut)
		cmd.SetArgs([]string{
			"--hub-dsn", hubDSN, "--node-dsn", nodeDSN,
			"--node", "store-017", "--table", "public.cli_items", "--ranges", "8",
		})
		if err := cmd.Execute(); err != nil {
			t.Fatalf("Execute: %v (stderr=%s)", err, errOut.String())
		}
		if !strings.Contains(out.String(), "public.cli_items") || !strings.Contains(out.String(), "OK") {
			t.Errorf("text output = %q, want table and OK", out.String())
		}
		if strings.Contains(out.String(), hubDSN) || strings.Contains(out.String(), nodeDSN) {
			t.Errorf("output leaked DSN: %q", out.String())
		}
	})

	t.Run("json equal", func(t *testing.T) {
		cmd := newAdminVerifyCmd()
		var out, errOut bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(&errOut)
		cmd.SetArgs([]string{
			"--hub-dsn", hubDSN, "--node-dsn", nodeDSN,
			"--node", "store-017", "--table", "public.cli_items", "--ranges", "8", "--json",
		})
		if err := cmd.Execute(); err != nil {
			t.Fatalf("Execute --json: %v (stderr=%s)", err, errOut.String())
		}
		var rep verify.Report
		if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
			t.Fatalf("decode JSON output %q: %v", out.String(), err)
		}
		if rep.Node != "store-017" || len(rep.Tables) != 1 || !rep.Tables[0].Equal {
			t.Errorf("JSON report = %+v, want node store-017 with one equal table", rep)
		}
		if rep.Tables[0].RowsA != 100 || rep.Tables[0].RowsB != 100 {
			t.Errorf("JSON rows = %d/%d, want 100/100", rep.Tables[0].RowsA, rep.Tables[0].RowsB)
		}
	})
}

func TestM4VerifyCmd_CobraError(t *testing.T) {
	cmd := newAdminVerifyCmd()
	t.Setenv("HUBSYNC_VERIFY_HUB_DSN", "")
	t.Setenv("HUBSYNC_VERIFY_NODE_DSN", "")
	cmd.SetArgs([]string{"--node", "store-017"})
	if err := cmd.Execute(); err == nil {
		t.Fatal("Execute without DSNs = nil, want error")
	}
}

func TestM4VerifyCmd_SubprocessHelper(t *testing.T) {
	if os.Getenv("HS_VERIFY_HELPER") != "1" {
		t.Skip("subprocess helper")
	}
	cmd := newAdminVerifyCmd()
	cmd.SetOut(os.Stdout)
	cmd.SetErr(os.Stderr)
	cmd.SetArgs([]string{
		"--node", os.Getenv("HS_VERIFY_NODE"),
		"--table", os.Getenv("HS_VERIFY_TABLE"),
		"--ranges", "8",
	})
	// HUBSYNC_VERIFY_HUB_DSN and HUBSYNC_VERIFY_NODE_DSN come from the env.
	if err := cmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}

func TestM4VerifyCmd_CobraExit3OnDifference(t *testing.T) {
	hub, node := cliPair(t)
	if _, err := node.Exec(context.Background(),
		`UPDATE public.cli_items SET v = 'changed' WHERE id = 42`); err != nil {
		t.Fatalf("update node row: %v", err)
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestM4VerifyCmd_SubprocessHelper$") //nolint:gosec // re-exec this test binary with fixed args
	cmd.Env = append(os.Environ(),
		"HS_VERIFY_HELPER=1",
		"HS_VERIFY_NODE=store-017",
		"HS_VERIFY_TABLE=public.cli_items",
		"HUBSYNC_VERIFY_HUB_DSN="+testutil.DSN(t, hub),
		"HUBSYNC_VERIFY_NODE_DSN="+testutil.DSN(t, node),
	)
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("subprocess error = %v, output = %s; want exit status 3", err, out)
	}
	if got := exitErr.ExitCode(); got != 3 {
		t.Fatalf("exit code = %d, want 3; output = %s", got, out)
	}
	if !strings.Contains(string(out), "public.cli_items") || !strings.Contains(string(out), "DIFF") {
		t.Errorf("subprocess output = %q, want table and DIFF", out)
	}
}
