package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"hubsync/internal/admin"
	"hubsync/internal/syncconf"
)

func writeTempFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

func TestAdminSyncCmd_Flags(t *testing.T) {
	adminCmd := newAdminCmd()
	for _, name := range []string{"plan", "apply"} {
		sub, _, err := adminCmd.Find([]string{name})
		if err != nil {
			t.Fatalf("find admin subcommand %s: %v", name, err)
		}
		if sub.Name() != name {
			t.Errorf("subcommand = %q, want %q", sub.Name(), name)
		}
	}

	plan := newAdminPlanCmd()
	fileFlag := plan.Flags().Lookup("file")
	if fileFlag == nil {
		t.Fatal("plan --file flag is not defined")
	}
	if fileFlag.Shorthand != "f" {
		t.Errorf("plan --file shorthand = %q, want f", fileFlag.Shorthand)
	}
	if fileFlag.DefValue != "" {
		t.Errorf("plan --file default = %q, want empty", fileFlag.DefValue)
	}
	if err := plan.ParseFlags([]string{"-f", "sync.yaml"}); err != nil {
		t.Fatalf("parse plan flags: %v", err)
	}
	if got, err := plan.Flags().GetString("file"); err != nil || got != "sync.yaml" {
		t.Errorf("plan --file = %q, %v; want sync.yaml", got, err)
	}

	strict := plan.Flags().Lookup("strict")
	if strict == nil || strict.DefValue != "false" {
		t.Fatalf("plan --strict flag = %+v, want defined with false default", strict)
	}

	apply := newAdminApplyCmd()
	applyFile := apply.Flags().Lookup("file")
	if applyFile == nil || applyFile.Shorthand != "f" || applyFile.DefValue != "" {
		t.Fatalf("apply --file flag = %+v, want shorthand f with empty default", applyFile)
	}
	confirm := apply.Flags().Lookup("confirm")
	if confirm == nil {
		t.Fatal("apply --confirm flag is not defined")
	}
	if confirm.DefValue != "false" {
		t.Errorf("apply --confirm default = %q, want false", confirm.DefValue)
	}
	if err := apply.ParseFlags([]string{"-f", "sync.yaml", "--confirm"}); err != nil {
		t.Fatalf("parse apply flags: %v", err)
	}
	if got, err := apply.Flags().GetBool("confirm"); err != nil || !got {
		t.Errorf("apply --confirm = %v, %v; want true", got, err)
	}
}

func TestAdminSync_FormatPlan_Golden(t *testing.T) {
	tests := []struct {
		name string
		res  admin.PlanResult
		want string
	}{
		{
			name: "mixed changes with backfill warning and blocked",
			res: admin.PlanResult{
				Changes: []syncconf.Change{
					{Kind: syncconf.Add, Object: "channel", Key: "catalog", Risk: syncconf.RiskNone},
					{Kind: syncconf.Modify, Object: "channel", Key: "trading", Field: "priority",
						Old: "20", New: "25", Risk: syncconf.RiskNone},
					{Kind: syncconf.Add, Object: "route", Key: "public.product:hub->store",
						Risk: syncconf.RiskConfirm, Reason: "existing rows are not sent; run admin backfill for the target"},
					{Kind: syncconf.Remove, Object: "table", Key: "public.old",
						Risk: syncconf.RiskConfirm, Reason: "capture stops on every node; outbox history is still delivered"},
					{Kind: syncconf.Modify, Object: "table", Key: "public.moved", Field: "channel",
						Old: "a", New: "b", Risk: syncconf.RiskBlocked, Reason: "moving a table to another channel requires the drain procedure"},
				},
				Warnings:     []string{`channel "unused" is not used by any table`},
				Hash:         "abc123",
				Blocked:      true,
				NeedsConfirm: true,
				Backfills:    []string{"hubsync admin backfill --table public.product --node store"},
			},
			want: "none add channel catalog\n" +
				"none modify channel trading priority: 20 -> 25\n" +
				"confirm add route public.product:hub->store existing rows are not sent; run admin backfill for the target\n" +
				"confirm remove table public.old capture stops on every node; outbox history is still delivered\n" +
				"blocked modify table public.moved channel: a -> b moving a table to another channel requires the drain procedure\n" +
				"hubsync admin backfill --table public.product --node store\n" +
				"warning: channel \"unused\" is not used by any table\n" +
				"config hash: abc123\n" +
				"5 changes, 2 need --confirm, 1 blocked\n",
		},
		{
			name: "no changes",
			res:  admin.PlanResult{Hash: "def456"},
			want: "config hash: def456\nno changes\n",
		},
		{
			name: "problems printed one per line",
			res: admin.PlanResult{
				Problems: []admin.Problem{
					{Severity: admin.SeverityError, Code: "table_missing", Table: "public.missing",
						Message: "table does not exist in the database"},
					{Severity: admin.SeverityWarning, Code: "unique_secondary", Table: "public.uq",
						Message: `unique constraint "uq_code_key" is not the primary key`},
				},
				Warnings: []string{`channel "unused" is not used by any table`},
				Hash:     "abc123",
			},
			want: "error public.missing table_missing: table does not exist in the database\n" +
				"warning public.uq unique_secondary: unique constraint \"uq_code_key\" is not the primary key\n" +
				"warning: channel \"unused\" is not used by any table\n" +
				"config hash: abc123\n" +
				"no changes\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			if err := writePlan(&out, tc.res); err != nil {
				t.Fatalf("writePlan: %v", err)
			}
			if out.String() != tc.want {
				t.Errorf("writePlan output:\n%q\nwant:\n%q", out.String(), tc.want)
			}
		})
	}
}

func TestAdminSync_FormatApply(t *testing.T) {
	tests := []struct {
		name string
		res  admin.ApplyResult
		want string
	}{
		{
			name: "applied",
			res:  admin.ApplyResult{ConfigVersion: 2, Added: 3, Modified: 1, Removed: 2},
			want: "applied config_version 2 (+3 ~1 -2)\n",
		},
		{
			name: "no changes",
			res:  admin.ApplyResult{NoChange: true, ConfigVersion: 2},
			want: "no changes\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			if err := writeApply(&out, tc.res); err != nil {
				t.Fatalf("writeApply: %v", err)
			}
			if out.String() != tc.want {
				t.Errorf("writeApply output = %q, want %q", out.String(), tc.want)
			}
		})
	}
}

func TestAdminSync_ExitCodes(t *testing.T) {
	blockedErr := fmt.Errorf("apply: %w", admin.ErrBlocked)
	needsConfirmErr := fmt.Errorf("apply: %w", admin.ErrNeedsConfirm)
	otherErr := errors.New("parse failed")

	planTests := []struct {
		name string
		res  admin.PlanResult
		err  error
		want int
	}{
		{name: "no changes", res: admin.PlanResult{}, want: 0},
		{name: "changes", res: admin.PlanResult{NeedsConfirm: true}, want: 0},
		{name: "invalid file", err: otherErr, want: 1},
		{name: "blocked", res: admin.PlanResult{Blocked: true}, want: 2},
		{name: "blocked with error still 1", res: admin.PlanResult{Blocked: true}, err: otherErr, want: 1},
		{name: "error problem", res: admin.PlanResult{Problems: []admin.Problem{
			{Severity: admin.SeverityError, Code: "table_missing", Table: "public.missing", Message: "missing"},
		}}, want: 2},
		{name: "warning problem only", res: admin.PlanResult{Problems: []admin.Problem{
			{Severity: admin.SeverityWarning, Code: "table_no_route", Table: "public.t", Message: "no route"},
		}}, want: 0},
	}
	for _, tc := range planTests {
		t.Run("plan/"+tc.name, func(t *testing.T) {
			if got := planExitCode(tc.res, tc.err); got != tc.want {
				t.Errorf("planExitCode = %d, want %d", got, tc.want)
			}
		})
	}

	applyTests := []struct {
		name string
		err  error
		want int
	}{
		{name: "ok", want: 0},
		{name: "needs confirm", err: needsConfirmErr, want: 1},
		{name: "invalid file", err: otherErr, want: 1},
		{name: "blocked", err: blockedErr, want: 2},
		{name: "plan error problems", err: fmt.Errorf("apply: %w", admin.ErrPlanErrors), want: 2},
	}
	for _, tc := range applyTests {
		t.Run("apply/"+tc.name, func(t *testing.T) {
			if got := applyExitCode(tc.err); got != tc.want {
				t.Errorf("applyExitCode = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestAdminSync_NeedsConfirmMessage(t *testing.T) {
	err := fmt.Errorf("admin: changes need --confirm: %w", admin.ErrNeedsConfirm)
	got := needsConfirmMessage(err, "sync.yaml")
	for _, want := range []string{"--confirm", "plan", "sync.yaml"} {
		if !strings.Contains(got, want) {
			t.Errorf("needsConfirmMessage = %q, want substring %q", got, want)
		}
	}
}

func TestAdminSync_LoadFile(t *testing.T) {
	t.Run("valid deploy file", func(t *testing.T) {
		f, err := loadSyncFile("../../deploy/sync.yaml")
		if err != nil {
			t.Fatalf("loadSyncFile: %v", err)
		}
		if f.Version != syncconf.Version {
			t.Errorf("version = %d, want %d", f.Version, syncconf.Version)
		}
	})
	t.Run("unknown field rejected", func(t *testing.T) {
		path := writeTempFile(t, "sync.yaml", "version: 1\nbogus: true\n")
		if _, err := loadSyncFile(path); err == nil {
			t.Fatal("loadSyncFile with unknown field = nil error, want error")
		}
	})
	t.Run("missing file", func(t *testing.T) {
		if _, err := loadSyncFile("../../deploy/does-not-exist.yaml"); err == nil {
			t.Fatal("loadSyncFile missing = nil error, want error")
		}
	})
}

func TestD035_PlanWarnings(t *testing.T) {
	unlogged := admin.Problem{Severity: admin.SeverityWarning, Code: "table_unlogged", Table: "public.cache", Message: "UNLOGGED table; fix: ALTER TABLE public.cache SET LOGGED"}
	t.Run("one stderr line per warning", func(t *testing.T) {
		var buf bytes.Buffer
		if err := writeTableWarnings(&buf, []admin.Problem{unlogged}); err != nil {
			t.Fatal(err)
		}
		want := "warning public.cache table_unlogged: UNLOGGED table; fix: ALTER TABLE public.cache SET LOGGED\n"
		if buf.String() != want {
			t.Errorf("stderr = %q, want %q", buf.String(), want)
		}
	})
	t.Run("--strict", func(t *testing.T) {
		tests := []struct {
			name   string
			res    admin.PlanResult
			tw     []admin.Problem
			strict bool
			want   bool
		}{
			{name: "table warning, strict", tw: []admin.Problem{unlogged}, strict: true, want: true},
			{name: "table warning, not strict", tw: []admin.Problem{unlogged}},
			{name: "clean, strict", strict: true},
			{name: "existing problem warning, strict", res: admin.PlanResult{Problems: []admin.Problem{
				{Severity: admin.SeverityWarning, Code: "table_no_route", Table: "public.t", Message: "no route"}}}, strict: true, want: true},
			{name: "sync.yaml warning, strict", res: admin.PlanResult{Warnings: []string{"unused channel"}}, strict: true, want: true},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				err := planStrictError(tc.res, tc.tw, tc.strict)
				if (err != nil) != tc.want {
					t.Errorf("planStrictError = %v, want failure %v", err, tc.want)
				}
				if err != nil && !strings.Contains(err.Error(), "--strict") {
					t.Errorf("error %q does not mention --strict", err)
				}
			})
		}
	})
}

func TestD035_PlanWarningsAppearOnceInOutput(t *testing.T) {
	unlogged := admin.Problem{Severity: admin.SeverityWarning, Code: "table_unlogged", Table: "public.cache", Message: "UNLOGGED table; fix: ALTER TABLE public.cache SET LOGGED"}
	other := admin.Problem{Severity: admin.SeverityWarning, Code: "unique_secondary", Table: "public.uq", Message: "unique constraint is not the primary key"}
	t.Run("writePlan leaves eligibility warnings to stderr", func(t *testing.T) {
		var buf bytes.Buffer
		res := admin.PlanResult{Problems: []admin.Problem{unlogged, other}, Hash: "abc123"}
		if err := writePlan(&buf, res); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(buf.String(), "table_unlogged") {
			t.Errorf("stdout includes eligibility warning:\n%s", buf.String())
		}
		if !strings.Contains(buf.String(), "unique_secondary") {
			t.Errorf("stdout lost the non-eligibility problem:\n%s", buf.String())
		}
	})
	t.Run("stderr stays one line per warning", func(t *testing.T) {
		var buf bytes.Buffer
		if err := writeTableWarnings(&buf, []admin.Problem{unlogged}); err != nil {
			t.Fatal(err)
		}
		want := "warning public.cache table_unlogged: UNLOGGED table; fix: ALTER TABLE public.cache SET LOGGED\n"
		if buf.String() != want {
			t.Errorf("stderr = %q, want %q", buf.String(), want)
		}
	})
	t.Run("--strict counts an eligibility warning once", func(t *testing.T) {
		res := admin.PlanResult{Problems: []admin.Problem{unlogged}}
		err := planStrictError(res, []admin.Problem{unlogged}, true)
		if err == nil {
			t.Fatal("planStrictError = nil, want failure")
		}
		if !strings.Contains(err.Error(), "--strict: 1 warning(s)") {
			t.Errorf("error = %q, want one warning counted once", err)
		}
	})
	t.Run("warning-only plan exits 0 without strict", func(t *testing.T) {
		res := admin.PlanResult{Problems: []admin.Problem{unlogged}}
		if got := planExitCode(res, nil); got != 0 {
			t.Errorf("planExitCode = %d, want 0", got)
		}
		if err := planStrictError(res, []admin.Problem{unlogged}, false); err != nil {
			t.Errorf("planStrictError without --strict = %v, want nil", err)
		}
	})
}
