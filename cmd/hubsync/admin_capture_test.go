package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"hubsync/internal/admin"
)

type fakeCaptureInstaller struct {
	installs     []string
	removes      []string
	verifyDrifts []admin.Drift
	verifyErr    error
	installErr   error
	removeErr    error
	// installErrFor fails Install for specific tables.
	installErrFor map[string]error
}

func (f *fakeCaptureInstaller) Install(_ context.Context, table string) error {
	if f.installErr != nil {
		return f.installErr
	}
	if err := f.installErrFor[table]; err != nil {
		return err
	}
	f.installs = append(f.installs, table)
	return nil
}

func (f *fakeCaptureInstaller) Verify(context.Context) ([]admin.Drift, error) {
	if f.verifyErr != nil {
		return nil, f.verifyErr
	}
	return f.verifyDrifts, nil
}

func (f *fakeCaptureInstaller) Remove(_ context.Context, table string) error {
	if f.removeErr != nil {
		return f.removeErr
	}
	f.removes = append(f.removes, table)
	return nil
}

func TestAdminCaptureCmd_Flags(t *testing.T) {
	cmd := newAdminCaptureCmd()
	if cmd.Use != "capture" {
		t.Fatalf("capture command Use = %q, want %q", cmd.Use, "capture")
	}
	for _, name := range []string{"install", "verify", "remove"} {
		sub, _, err := cmd.Find([]string{name})
		if err != nil {
			t.Fatalf("find subcommand %s: %v", name, err)
		}
		if sub.Name() != name {
			t.Errorf("subcommand = %q, want %q", sub.Name(), name)
		}
	}

	install, _, err := cmd.Find([]string{"install"})
	if err != nil {
		t.Fatalf("find install: %v", err)
	}
	tableFlag := install.Flags().Lookup("table")
	if tableFlag == nil || tableFlag.DefValue != "" {
		t.Fatalf("install --table flag = %+v, want defined with empty default", tableFlag)
	}
	allFlag := install.Flags().Lookup("all")
	if allFlag == nil || allFlag.DefValue != "false" {
		t.Fatalf("install --all flag = %+v, want defined with false default", allFlag)
	}
	strictFlag := install.Flags().Lookup("strict")
	if strictFlag == nil || strictFlag.DefValue != "false" {
		t.Fatalf("install --strict flag = %+v, want defined with false default", strictFlag)
	}
	if err := install.ParseFlags([]string{"--table", "public.items", "--all"}); err != nil {
		t.Fatalf("parse install flags: %v", err)
	}
	if got, err := install.Flags().GetString("table"); err != nil || got != "public.items" {
		t.Errorf("install --table = %q, %v; want public.items", got, err)
	}
	if got, err := install.Flags().GetBool("all"); err != nil || !got {
		t.Errorf("install --all = %v, %v; want true", got, err)
	}

	remove, _, err := cmd.Find([]string{"remove"})
	if err != nil {
		t.Fatalf("find remove: %v", err)
	}
	removeTable := remove.Flags().Lookup("table")
	if removeTable == nil || removeTable.DefValue != "" {
		t.Fatalf("remove --table flag = %+v, want defined with empty default", removeTable)
	}
	for _, want := range []string{"hs_table", "orphan", "does not exist", "no-op"} {
		if !strings.Contains(remove.Long, want) {
			t.Errorf("remove help = %q, want it to mention %q", remove.Long, want)
		}
	}
}

func TestAdminCapture_InstallValidation(t *testing.T) {
	tests := []struct {
		name    string
		table   string
		all     bool
		wantErr bool
	}{
		{name: "table only", table: "public.items"},
		{name: "all only", all: true},
		{name: "both", table: "public.items", all: true, wantErr: true},
		{name: "neither", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateCaptureInstallFlags(tc.table, tc.all)
			if tc.wantErr && err == nil {
				t.Fatalf("validateCaptureInstallFlags(%q, %v) = nil, want error", tc.table, tc.all)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("validateCaptureInstallFlags(%q, %v) = %v, want nil", tc.table, tc.all, err)
			}
		})
	}
}

func TestAdminCapture_VerifyOutput(t *testing.T) {
	ctx := context.Background()
	t.Run("drift prints lines and fails", func(t *testing.T) {
		fake := &fakeCaptureInstaller{verifyDrifts: []admin.Drift{
			{Table: "public.items", Kind: "missing_trigger", Detail: "hs_cap_row"},
			{Table: "public.other", Kind: "pk_mismatch", Detail: "[name] != [id]"},
		}}
		var out bytes.Buffer
		err := runCaptureVerify(ctx, &out, fake)
		if err == nil {
			t.Fatal("runCaptureVerify with drift = nil, want error")
		}
		if !strings.Contains(err.Error(), "drift") {
			t.Errorf("verify error = %q, want it to mention drift", err.Error())
		}
		want := "public.items: missing_trigger: hs_cap_row\n" +
			"public.other: pk_mismatch: [name] != [id]\n"
		if out.String() != want {
			t.Errorf("verify output = %q, want %q", out.String(), want)
		}
	})
	t.Run("clean prints capture ok", func(t *testing.T) {
		fake := &fakeCaptureInstaller{}
		var out bytes.Buffer
		if err := runCaptureVerify(ctx, &out, fake); err != nil {
			t.Fatalf("runCaptureVerify clean: %v", err)
		}
		if out.String() != "capture ok\n" {
			t.Errorf("verify output = %q, want %q", out.String(), "capture ok\n")
		}
	})
	t.Run("verify error propagated", func(t *testing.T) {
		fake := &fakeCaptureInstaller{verifyErr: errors.New("boom")}
		var out bytes.Buffer
		err := runCaptureVerify(ctx, &out, fake)
		if err == nil || !strings.Contains(err.Error(), "boom") {
			t.Fatalf("runCaptureVerify error = %v, want it to wrap boom", err)
		}
		if out.Len() != 0 {
			t.Errorf("verify output on error = %q, want empty", out.String())
		}
	})
}

func TestAdminCapture_InstallCommand(t *testing.T) {
	ctx := context.Background()
	t.Run("all installs every registered table", func(t *testing.T) {
		fake := &fakeCaptureInstaller{}
		list := func(context.Context) ([]string, error) {
			return []string{"public.a", "public.b"}, nil
		}
		if err := runCaptureInstall(ctx, io.Discard, io.Discard, fake, list, nil, "", true, false); err != nil {
			t.Fatalf("runCaptureInstall --all: %v", err)
		}
		want := []string{"public.a", "public.b"}
		if len(fake.installs) != len(want) {
			t.Fatalf("installs = %v, want %v", fake.installs, want)
		}
		for i := range want {
			if fake.installs[i] != want[i] {
				t.Errorf("installs = %v, want %v", fake.installs, want)
			}
		}
	})
	t.Run("prints each table it rewrote", func(t *testing.T) {
		fake := &fakeCaptureInstaller{}
		list := func(context.Context) ([]string, error) {
			return []string{"app.order", "public.Mixed Case"}, nil
		}
		var out bytes.Buffer
		if err := runCaptureInstall(ctx, &out, io.Discard, fake, list, nil, "", true, false); err != nil {
			t.Fatalf("runCaptureInstall --all: %v", err)
		}
		want := "rewrote capture: app.order\nrewrote capture: public.Mixed Case\ncapture install: 2 table(s) rewritten\n"
		if out.String() != want {
			t.Errorf("output = %q, want %q", out.String(), want)
		}
	})
	t.Run("a failure still reports the tables already rewritten", func(t *testing.T) {
		fake := &fakeCaptureInstaller{installErrFor: map[string]error{"public.b": errors.New("admin: capture install public.b: boom")}}
		list := func(context.Context) ([]string, error) {
			return []string{"public.a", "public.b", "public.c"}, nil
		}
		var out bytes.Buffer
		err := runCaptureInstall(ctx, &out, io.Discard, fake, list, nil, "", true, false)
		if err == nil || !strings.Contains(err.Error(), "public.b") {
			t.Fatalf("runCaptureInstall error = %v, want error naming public.b", err)
		}
		if out.String() != "rewrote capture: public.a\n" {
			t.Errorf("output = %q, want only public.a reported", out.String())
		}
	})
	t.Run("table installs one table without listing", func(t *testing.T) {
		fake := &fakeCaptureInstaller{}
		if err := runCaptureInstall(ctx, io.Discard, io.Discard, fake, nil, nil, "public.items", false, false); err != nil {
			t.Fatalf("runCaptureInstall --table: %v", err)
		}
		if len(fake.installs) != 1 || fake.installs[0] != "public.items" {
			t.Errorf("installs = %v, want [public.items]", fake.installs)
		}
	})
	t.Run("list error is returned", func(t *testing.T) {
		fake := &fakeCaptureInstaller{}
		list := func(context.Context) ([]string, error) {
			return nil, errors.New("list failed")
		}
		if err := runCaptureInstall(ctx, io.Discard, io.Discard, fake, list, nil, "", true, false); err == nil {
			t.Fatal("runCaptureInstall with list error = nil, want error")
		}
	})
	t.Run("invalid flags fail before install", func(t *testing.T) {
		fake := &fakeCaptureInstaller{}
		if err := runCaptureInstall(ctx, io.Discard, io.Discard, fake, nil, nil, "", false, false); err == nil {
			t.Fatal("runCaptureInstall without --table or --all = nil, want error")
		}
		if len(fake.installs) != 0 {
			t.Errorf("installs = %v, want none", fake.installs)
		}
	})
}

func TestAdminCapture_RemoveCommand(t *testing.T) {
	ctx := context.Background()
	fake := &fakeCaptureInstaller{}
	if err := runCaptureRemove(ctx, fake, "public.items"); err != nil {
		t.Fatalf("runCaptureRemove: %v", err)
	}
	if len(fake.removes) != 1 || fake.removes[0] != "public.items" {
		t.Errorf("removes = %v, want [public.items]", fake.removes)
	}
	if err := runCaptureRemove(ctx, fake, ""); err == nil {
		t.Fatal("runCaptureRemove with empty table = nil, want error")
	}
	if len(fake.removes) != 1 {
		t.Errorf("removes after invalid call = %v, want unchanged", fake.removes)
	}
}

func TestD035_CaptureInstallWarnings(t *testing.T) {
	ctx := context.Background()
	warn := func(table, code string) admin.Problem {
		return admin.Problem{Severity: admin.SeverityWarning, Code: code, Table: table, Message: "fix: do something"}
	}
	check := func(got *[]string, probs ...admin.Problem) func(context.Context, []string) ([]admin.Problem, error) {
		return func(_ context.Context, tables []string) ([]admin.Problem, error) {
			*got = append(*got, tables...)
			return probs, nil
		}
	}
	list := func(context.Context) ([]string, error) { return []string{"public.a", "public.b"}, nil }

	t.Run("warnings go to stderr, stdout is unchanged, exit stays 0", func(t *testing.T) {
		fake := &fakeCaptureInstaller{}
		var out, errOut bytes.Buffer
		var checked []string
		c := check(&checked, warn("public.b", "table_unlogged"), warn("public.b", "pk_type_not_canonical"))
		if err := runCaptureInstall(ctx, &out, &errOut, fake, list, c, "", true, false); err != nil {
			t.Fatalf("runCaptureInstall: %v", err)
		}
		wantOut := "rewrote capture: public.a\nrewrote capture: public.b\ncapture install: 2 table(s) rewritten\n"
		if out.String() != wantOut {
			t.Errorf("stdout = %q, want %q", out.String(), wantOut)
		}
		wantErr := "warning public.b table_unlogged: fix: do something\nwarning public.b pk_type_not_canonical: fix: do something\n"
		if errOut.String() != wantErr {
			t.Errorf("stderr = %q, want %q", errOut.String(), wantErr)
		}
		if len(fake.installs) != 2 {
			t.Errorf("installs = %v, want both tables installed", fake.installs)
		}
		if strings.Join(checked, ",") != "public.a,public.b" {
			t.Errorf("checked = %v, want the listed tables once", checked)
		}
	})
	t.Run("--table checks that one table", func(t *testing.T) {
		fake := &fakeCaptureInstaller{}
		var errOut bytes.Buffer
		var checked []string
		c := check(&checked, warn("public.items", "table_unlogged"))
		if err := runCaptureInstall(ctx, io.Discard, &errOut, fake, nil, c, "public.items", false, false); err != nil {
			t.Fatalf("runCaptureInstall: %v", err)
		}
		if strings.Join(checked, ",") != "public.items" || strings.Count(errOut.String(), "\n") != 1 {
			t.Errorf("checked = %v stderr = %q", checked, errOut.String())
		}
	})
	t.Run("--strict fails before installing when a warning exists", func(t *testing.T) {
		fake := &fakeCaptureInstaller{}
		var errOut bytes.Buffer
		var checked []string
		err := runCaptureInstall(ctx, io.Discard, &errOut, fake, list, check(&checked, warn("public.a", "table_unlogged")), "", true, true)
		if err == nil || !strings.Contains(err.Error(), "--strict") {
			t.Fatalf("error = %v, want a --strict error", err)
		}
		if len(fake.installs) != 0 {
			t.Errorf("installs = %v, want none: --strict refuses before changing anything", fake.installs)
		}
		if !strings.Contains(errOut.String(), "public.a table_unlogged") {
			t.Errorf("stderr = %q, want the warning", errOut.String())
		}
	})
	t.Run("--strict without warnings succeeds", func(t *testing.T) {
		fake := &fakeCaptureInstaller{}
		var checked []string
		if err := runCaptureInstall(ctx, io.Discard, io.Discard, fake, list, check(&checked), "", true, true); err != nil {
			t.Fatalf("runCaptureInstall: %v", err)
		}
	})
	t.Run("a failing check is an error and installs nothing", func(t *testing.T) {
		fake := &fakeCaptureInstaller{}
		c := func(context.Context, []string) ([]admin.Problem, error) { return nil, errors.New("catalog down") }
		if err := runCaptureInstall(ctx, io.Discard, io.Discard, fake, list, c, "", true, false); err == nil {
			t.Fatal("error = nil, want the check failure")
		}
		if len(fake.installs) != 0 {
			t.Errorf("installs = %v, want none", fake.installs)
		}
	})
}
