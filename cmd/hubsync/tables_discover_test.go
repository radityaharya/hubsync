package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"hubsync/internal/admin"
	"hubsync/internal/config"
)

func dxDiscoverResult() admin.DiscoverResult {
	return admin.DiscoverResult{
		Schema: "public",
		Tables: []admin.DiscoverTable{
			{Name: "public.a", PK: []string{"id"}, Eligible: true, Channel: "a", Capture: "row", WritesPerDay: 5},
			{Name: "public.b", PK: []string{"id"}, Eligible: true, Channel: "general", Capture: "row", WritesPerDay: 900000, StatementCandidate: true},
			{Name: "public.c", Reasons: []string{"no primary key"}},
		},
		Channels: []admin.DiscoverChannel{{Name: "a", Tables: []string{"public.a"}}, {Name: "general", Tables: []string{"public.b"}}},
	}
}

func TestDX2_TablesDiscoverCmd_Registration(t *testing.T) {
	root := newRootCmd()
	sub, _, err := root.Find([]string{"admin", "tables", "discover"})
	if err != nil || sub.Name() != "discover" {
		t.Fatalf("admin tables discover not registered: %v", err)
	}
	if f := sub.Flags().Lookup("schema"); f == nil || f.DefValue != "public" {
		t.Errorf("--schema = %v, want default public", f)
	}
	if f := sub.Flags().Lookup("yaml"); f == nil || f.DefValue != "false" {
		t.Errorf("--yaml = %v, want default false", f)
	}
}

func TestDX2_RunDiscover_YAMLAndTable(t *testing.T) {
	cfg := config.Default()
	fetch := func(context.Context, *config.Config, admin.DiscoverOptions) (admin.DiscoverResult, error) {
		return dxDiscoverResult(), nil
	}
	var y bytes.Buffer
	if err := runDiscover(context.Background(), cfg, discoverFlags{schema: "public", yaml: true}, &y, fetch); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(y.String(), "# Proposed by `hubsync admin tables discover") || !strings.Contains(y.String(), "version: 1") {
		t.Errorf("--yaml output:\n%s", y.String())
	}
	if strings.Contains(y.String(), "PK") {
		t.Errorf("--yaml must be the skeleton only, not the review table:\n%s", y.String())
	}

	var tb bytes.Buffer
	if err := runDiscover(context.Background(), cfg, discoverFlags{schema: "public"}, &tb, fetch); err != nil {
		t.Fatal(err)
	}
	want := `TABLE     PRIMARY KEY  CHANNEL  CAPTURE  WRITES/DAY  NOTES
public.a  id           a        row      5           -
public.b  id           general  row      900000      statement candidate
public.c  -            -        -        -           not replicated: no primary key

2 of 3 tables can be replicated in 2 channels. Skeleton for sync.yaml: hubsync admin tables discover --schema public --yaml > sync.yaml
`
	if tb.String() != want {
		t.Errorf("table output mismatch\n--- got ---\n%s\n--- want ---\n%s", tb.String(), want)
	}
}

func TestDX2_RunDiscover_Errors(t *testing.T) {
	cfg := config.Default()
	boom := errors.New("boom")
	err := runDiscover(context.Background(), cfg, discoverFlags{schema: "public"}, &bytes.Buffer{},
		func(context.Context, *config.Config, admin.DiscoverOptions) (admin.DiscoverResult, error) {
			return admin.DiscoverResult{}, boom
		})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	err = runDiscover(context.Background(), cfg, discoverFlags{schema: ""}, &bytes.Buffer{}, nil)
	if err == nil || !strings.Contains(err.Error(), "--schema must not be empty") {
		t.Fatalf("empty schema err = %v", err)
	}
}
