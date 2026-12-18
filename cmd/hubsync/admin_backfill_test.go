package main

import (
	"bytes"
	"strings"
	"testing"

	"hubsync/internal/admin"
)

func TestAdminBackfillCmd_Flags(t *testing.T) {
	adminCmd := newAdminCmd()
	sub, _, err := adminCmd.Find([]string{"backfill"})
	if err != nil {
		t.Fatalf("find admin backfill: %v", err)
	}
	if sub.Name() != "backfill" {
		t.Errorf("subcommand = %q, want backfill", sub.Name())
	}

	cmd := newAdminBackfillCmd()
	defaults := map[string]string{
		"table":                   "",
		"node":                    "",
		"chunk-rows":              "5000",
		"allow-future-timestamps": "false",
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
	if err := cmd.ParseFlags([]string{
		"--table", "public.items",
		"--node", "store-017",
		"--chunk-rows", "250",
	}); err != nil {
		t.Fatalf("ParseFlags: %v", err)
	}
	if got, err := cmd.Flags().GetString("table"); err != nil || got != "public.items" {
		t.Errorf("--table = %q, %v; want public.items", got, err)
	}
	if got, err := cmd.Flags().GetString("node"); err != nil || got != "store-017" {
		t.Errorf("--node = %q, %v; want store-017", got, err)
	}
	if got, err := cmd.Flags().GetInt("chunk-rows"); err != nil || got != 250 {
		t.Errorf("--chunk-rows = %d, %v; want 250", got, err)
	}
}

func TestAdminBackfill_FlagsAndOutput(t *testing.T) {
	tests := []struct {
		name        string
		table       string
		chunkRows   int
		wantErrPart string
	}{
		{name: "valid table", table: "public.items", chunkRows: 5000},
		{name: "missing table", chunkRows: 5000, wantErrPart: "table"},
		{name: "non-positive chunk rows", table: "public.items", chunkRows: 0, wantErrPart: "chunk"},
		{name: "negative chunk rows", table: "public.items", chunkRows: -1, wantErrPart: "chunk"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateBackfillFlags(tc.table, tc.chunkRows)
			if tc.wantErrPart == "" {
				if err != nil {
					t.Fatalf("validateBackfillFlags = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("validateBackfillFlags = nil, want error containing %q", tc.wantErrPart)
			}
			if !strings.Contains(err.Error(), tc.wantErrPart) {
				t.Errorf("error = %q, want substring %q", err.Error(), tc.wantErrPart)
			}
		})
	}

	var out bytes.Buffer
	err := writeBackfillResult(&out, "public.items", admin.BackfillResult{Rows: 12000, Chunks: 3})
	if err != nil {
		t.Fatalf("writeBackfillResult: %v", err)
	}
	const want = "backfilled public.items: 12000 rows in 3 chunks\n"
	if out.String() != want {
		t.Errorf("output = %q, want %q", out.String(), want)
	}
}
