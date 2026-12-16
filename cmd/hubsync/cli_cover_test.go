package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"hubsync/internal/admin"
)

func writeUnitCoverConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func runUnitCoverCmd(t *testing.T, cfgPath string, cmd *cobra.Command, args ...string) (string, string, error) {
	t.Helper()
	if cfgPath != "" {
		t.Setenv("HUBSYNC_CONFIG", cfgPath)
	}
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), errOut.String(), err
}

func TestCoverUnit_CommandTreeAndEarlyErrors(t *testing.T) {
	adminCmd := newAdminCmd()
	for _, path := range [][]string{
		{"migrate"}, {"init"}, {"node", "register"}, {"node", "reload"}, {"node", "token", "rotate"},
		{"node", "token", "show"}, {"capture", "install"}, {"capture", "verify"}, {"capture", "remove"},
		{"plan"}, {"apply"}, {"batch", "list"}, {"batch", "retry"}, {"batch", "skip"},
		{"deadletter", "list"}, {"deadletter", "show"}, {"backfill"}, {"ownership", "check"},
		{"rewind"}, {"verify"}, {"security", "check"}, {"console", "reset-password"},
	} {
		if _, _, err := adminCmd.Find(path); err != nil {
			t.Errorf("admin command tree missing %v: %v", path, err)
		}
	}

	errCases := []struct {
		name    string
		cmd     *cobra.Command
		args    []string
		wantSub string
	}{
		{name: "migrate unknown target", cmd: newAdminMigrateCmd(), args: []string{"sideways"}, wantSub: "unknown target"},
		{name: "node register missing node", cmd: newAdminNodeRegisterCmd(), wantSub: "--node is required"},
		{name: "node register missing group", cmd: newAdminNodeRegisterCmd(), args: []string{"--node", "store1"}, wantSub: "--group is required"},
		{name: "node reload missing node", cmd: newAdminNodeReloadCmd(), wantSub: "--node is required"},
		{name: "token rotate missing node", cmd: newAdminNodeTokenRotateCmd(), wantSub: "--node is required"},
		{name: "token show missing node", cmd: newAdminNodeTokenShowCmd(), wantSub: "--node is required"},
		{name: "plan missing file", cmd: newAdminPlanCmd(), wantSub: "--file"},
		{name: "apply missing file", cmd: newAdminApplyCmd(), wantSub: "--file"},
		{name: "backfill missing table", cmd: newAdminBackfillCmd(), wantSub: "--table is required"},
		{name: "backfill non-positive chunk", cmd: newAdminBackfillCmd(), args: []string{"--table", "public.t", "--chunk-rows", "0"}, wantSub: "must be positive"},
		{name: "capture install missing flags", cmd: newAdminCaptureInstallCmd(), wantSub: "--table or --all"},
		{name: "capture install both flags", cmd: newAdminCaptureInstallCmd(), args: []string{"--table", "public.t", "--all"}, wantSub: "not both"},
		{name: "capture remove missing table", cmd: newAdminCaptureRemoveCmd(), wantSub: "--table is required"},
		{name: "batch retry invalid id", cmd: newAdminBatchRetryCmd(), args: []string{"not-a-uuid"}, wantSub: "invalid batch id"},
		{name: "batch skip invalid id", cmd: newAdminBatchSkipCmd(), args: []string{"not-a-uuid", "--confirm"}, wantSub: "invalid batch id"},
		{name: "deadletter show invalid id", cmd: newAdminDeadletterShowCmd(), args: []string{"not-an-id"}, wantSub: "invalid id"},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := runUnitCoverCmd(t, "", tc.cmd, tc.args...)
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("%s err = %v, want substring %q", tc.name, err, tc.wantSub)
			}
		})
	}
}

func TestCoverUnit_ConfigAndTokenGraceErrors(t *testing.T) {
	cfg := writeUnitCoverConfig(t, `node_id: hub
role: hub
database_url: "postgres://postgres@127.0.0.1:1/postgres?sslmode=disable"
hub:
  insecure_plaintext: true
`)
	if _, _, err := runUnitCoverCmd(t, cfg, newAdminNodeTokenRotateCmd(), "--node", "store1", "--grace", "-1s"); err == nil ||
		!strings.Contains(err.Error(), "must not be negative") {
		t.Errorf("negative grace err = %v, want negative error", err)
	}

	missing := filepath.Join(t.TempDir(), "missing.yaml")
	if _, _, err := runUnitCoverCmd(t, missing, newAdminNodeReloadCmd(), "--node", "store1"); err == nil ||
		!strings.Contains(err.Error(), "load config") {
		t.Errorf("missing config err = %v, want load config error", err)
	}

	// adminConfigPath prefers the persistent --config flag over the environment.
	root := &cobra.Command{Use: "root"}
	root.PersistentFlags().String("config", "", "")
	child := &cobra.Command{Use: "child"}
	root.AddCommand(child)
	if err := root.PersistentFlags().Set("config", "/flag/config.yaml"); err != nil {
		t.Fatalf("set config flag: %v", err)
	}
	t.Setenv("HUBSYNC_CONFIG", "/env/config.yaml")
	if got := adminConfigPath(child); got != "/flag/config.yaml" {
		t.Errorf("adminConfigPath with flag = %q, want /flag/config.yaml", got)
	}
	if got := adminConfigPath(nil); got != "/env/config.yaml" {
		t.Errorf("adminConfigPath(nil) = %q, want /env/config.yaml", got)
	}
}

func TestCoverUnit_CurrentOperatorAndDeadLetterShowErrors(t *testing.T) {
	t.Setenv("USER", "")
	t.Setenv("LOGNAME", "")
	if got := currentOperator(); got != "unknown" {
		t.Errorf("currentOperator empty = %q, want unknown", got)
	}
	t.Setenv("LOGNAME", "logname-user")
	if got := currentOperator(); got != "logname-user" {
		t.Errorf("currentOperator LOGNAME = %q, want logname-user", got)
	}
	t.Setenv("USER", "user-name")
	if got := currentOperator(); got != "user-name" {
		t.Errorf("currentOperator USER = %q, want user-name", got)
	}

	bad := admin.DeadLetterRow{
		ID: 1, CommitNo: 1,
		Rows: json.RawMessage(`{bad`),
	}
	var out, errOut bytes.Buffer
	if err := formatDeadLetterShow(&out, &errOut, bad, false); err == nil ||
		!strings.Contains(err.Error(), "parse rows") {
		t.Errorf("formatDeadLetterShow invalid rows err = %v, want parse rows error", err)
	}

	// Root command exposes the persistent config flag.
	root := newRootCmd()
	if f := root.PersistentFlags().Lookup("config"); f == nil || f.DefValue != "" {
		t.Errorf("root --config flag = %v, want defined empty default", f)
	}
}
