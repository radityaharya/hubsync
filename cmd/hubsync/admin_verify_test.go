package main

import (
	"errors"
	"strings"
	"testing"

	"hubsync/internal/verify"
)

func TestM4VerifyCmd_Flags(t *testing.T) {
	admin := newAdminCmd()
	sub, _, err := admin.Find([]string{"verify"})
	if err != nil {
		t.Fatalf("find admin verify: %v", err)
	}
	if sub.Name() != "verify" {
		t.Fatalf("verify subcommand name = %q, want verify", sub.Name())
	}

	cmd := newAdminVerifyCmd()
	defaults := map[string]string{
		"hub-dsn":  "",
		"node-dsn": "",
		"node":     "",
		"ranges":   "64",
		"where":    "",
		"sample":   "0",
		"json":     "false",
	}
	for name, want := range defaults {
		f := cmd.Flags().Lookup(name)
		if f == nil {
			t.Fatalf("flag --%s is not defined", name)
		}
		if f.DefValue != want {
			t.Errorf("flag --%s default = %q, want %q", name, f.DefValue, want)
		}
	}
	if f := cmd.Flags().Lookup("table"); f == nil {
		t.Fatal("flag --table is not defined")
	}

	if err := cmd.ParseFlags([]string{
		"--hub-dsn", "postgres://hub",
		"--node-dsn", "postgres://node",
		"--node", "store-017",
		"--table", "public.sale",
		"--table", "public.price",
		"--ranges", "8",
		"--where", "t.store_id = 1",
		"--json",
	}); err != nil {
		t.Fatalf("ParseFlags: %v", err)
	}
	tables, err := cmd.Flags().GetStringArray("table")
	if err != nil {
		t.Fatalf("get table: %v", err)
	}
	if len(tables) != 2 || tables[0] != "public.sale" || tables[1] != "public.price" {
		t.Errorf("--table = %v, want [public.sale public.price]", tables)
	}
	if got, _ := cmd.Flags().GetString("node"); got != "store-017" {
		t.Errorf("--node = %q, want store-017", got)
	}
	if got, _ := cmd.Flags().GetInt("ranges"); got != 8 {
		t.Errorf("--ranges = %d, want 8", got)
	}
	if got, _ := cmd.Flags().GetString("where"); got != "t.store_id = 1" {
		t.Errorf("--where = %q, want t.store_id = 1", got)
	}
	if got, _ := cmd.Flags().GetBool("json"); !got {
		t.Errorf("--json = %v, want true", got)
	}
}

func TestM4VerifyCmd_ValidateFlags(t *testing.T) {
	noEnv := func(string) string { return "" }
	env := func(key string) string {
		switch key {
		case "HUBSYNC_VERIFY_HUB_DSN":
			return "postgres://env-hub"
		case "HUBSYNC_VERIFY_NODE_DSN":
			return "postgres://env-node"
		}
		return ""
	}
	base := verifyFlagValues{ranges: 64, sample: 0}

	tests := []struct {
		name        string
		flags       verifyFlagValues
		getenv      func(string) string
		wantHub     string
		wantNode    string
		wantErrPart string
	}{
		{
			name:     "flags provided",
			flags:    verifyFlagValues{hubDSN: "postgres://h", nodeDSN: "postgres://n", ranges: 64},
			getenv:   noEnv,
			wantHub:  "postgres://h",
			wantNode: "postgres://n",
		},
		{
			name:     "env fallback",
			flags:    base,
			getenv:   env,
			wantHub:  "postgres://env-hub",
			wantNode: "postgres://env-node",
		},
		{
			name:     "flags override env",
			flags:    verifyFlagValues{hubDSN: "postgres://flag-hub", nodeDSN: "postgres://flag-node", ranges: 64},
			getenv:   env,
			wantHub:  "postgres://flag-hub",
			wantNode: "postgres://flag-node",
		},
		{
			name:        "missing hub dsn",
			flags:       verifyFlagValues{nodeDSN: "postgres://n", ranges: 64},
			getenv:      noEnv,
			wantErrPart: "hub",
		},
		{
			name:        "missing node dsn",
			flags:       verifyFlagValues{hubDSN: "postgres://h", ranges: 64},
			getenv:      noEnv,
			wantErrPart: "node",
		},
		{
			name:        "ranges zero",
			flags:       verifyFlagValues{hubDSN: "postgres://h", nodeDSN: "postgres://n", ranges: 0},
			getenv:      noEnv,
			wantErrPart: "ranges",
		},
		{
			name:        "ranges negative",
			flags:       verifyFlagValues{hubDSN: "postgres://h", nodeDSN: "postgres://n", ranges: -2},
			getenv:      noEnv,
			wantErrPart: "ranges",
		},
		{
			name:        "sample nonzero",
			flags:       verifyFlagValues{hubDSN: "postgres://h", nodeDSN: "postgres://n", ranges: 64, sample: 10},
			getenv:      noEnv,
			wantErrPart: "sample",
		},
		{
			name:        "bad where",
			flags:       verifyFlagValues{hubDSN: "postgres://h", nodeDSN: "postgres://n", ranges: 64, where: "1=1; drop table x"},
			getenv:      noEnv,
			wantErrPart: "where",
		},
		{
			name:        "bad table",
			flags:       verifyFlagValues{hubDSN: "postgres://h", nodeDSN: "postgres://n", ranges: 64, tables: []string{"a.b.c"}},
			getenv:      noEnv,
			wantErrPart: "table",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveVerifyFlags(tc.flags, tc.getenv)
			if tc.wantErrPart != "" {
				if err == nil {
					t.Fatalf("resolveVerifyFlags = %+v, want error containing %q", got, tc.wantErrPart)
				}
				if !strings.Contains(err.Error(), tc.wantErrPart) {
					t.Fatalf("resolveVerifyFlags error = %q, want substring %q", err, tc.wantErrPart)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveVerifyFlags: %v", err)
			}
			if got.hubDSN != tc.wantHub {
				t.Errorf("hubDSN = %q, want %q", got.hubDSN, tc.wantHub)
			}
			if got.nodeDSN != tc.wantNode {
				t.Errorf("nodeDSN = %q, want %q", got.nodeDSN, tc.wantNode)
			}
		})
	}
}

func TestM4VerifyCmd_ExitCodes(t *testing.T) {
	tests := []struct {
		name string
		rep  verify.Report
		err  error
		want int
	}{
		{name: "all equal", rep: verify.Report{}, want: 0},
		{name: "equal table", rep: verify.Report{Tables: []verify.TableReport{
			{Table: "public.a", Equal: true},
		}}, want: 0},
		{name: "difference", rep: verify.Report{Tables: []verify.TableReport{
			{Table: "public.a", Equal: false},
		}}, want: 3},
		{name: "table error", rep: verify.Report{Tables: []verify.TableReport{
			{Table: "public.a", Error: "table does not exist on node"},
		}}, want: 1},
		{name: "compare error", err: errors.New("boom"), want: 1},
		{name: "error wins over difference", rep: verify.Report{Tables: []verify.TableReport{
			{Table: "public.a", Equal: false},
			{Table: "public.b", Error: "missing"},
		}}, want: 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := verifyExitCode(tc.rep, tc.err); got != tc.want {
				t.Errorf("verifyExitCode = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestM4VerifyCmd_ScrubDSN(t *testing.T) {
	dsn := "postgres://hubsync:s3cr3t@db.example.com:5432/pos?sslmode=require"
	err := errors.New("parse " + dsn + " failed for password s3cr3t")
	got := scrubDSN(err, dsn).Error()
	for _, forbidden := range []string{dsn, "s3cr3t", "db.example.com"} {
		if strings.Contains(got, forbidden) {
			t.Errorf("scrubDSN output %q still contains %q", got, forbidden)
		}
	}
}
