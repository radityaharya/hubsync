package admin

import (
	"context"
	"errors"
	"testing"

	"hubsync/internal/syncconf"
)

func TestAdminSync_Plan_InvalidFileRejectedBeforeDB(t *testing.T) {
	// A nil pool proves Validate runs before any database access.
	_, err := Plan(context.Background(), nil, &syncconf.File{Version: 2})
	if err == nil {
		t.Fatal("Plan with invalid file = nil error, want error")
	}
	if !errors.Is(err, syncconf.ErrInvalid) {
		t.Errorf("Plan error = %v, want errors.Is(err, syncconf.ErrInvalid)", err)
	}
}

func TestAdminSync_Plan_NilFile(t *testing.T) {
	if _, err := Plan(context.Background(), nil, nil); err == nil {
		t.Fatal("Plan with nil file = nil error, want error")
	}
}

func TestAdminSync_ParseRouteKey(t *testing.T) {
	tests := []struct {
		name                        string
		key                         string
		wantTable, wantFrom, wantTo string
		wantErr                     bool
	}{
		{name: "store to hub", key: "public.sale:store->hub", wantTable: "public.sale", wantFrom: "store", wantTo: "hub"},
		{name: "hub to store", key: "public.product:hub->store", wantTable: "public.product", wantFrom: "hub", wantTo: "store"},
		{name: "store to store", key: "public.customer:store->store", wantTable: "public.customer", wantFrom: "store", wantTo: "store"},
		{name: "missing colon", key: "public.sale", wantErr: true},
		{name: "missing arrow", key: "public.sale:store", wantErr: true},
		{name: "empty table", key: ":store->hub", wantErr: true},
		{name: "empty from", key: "public.sale:->hub", wantErr: true},
		{name: "empty to", key: "public.sale:store->", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			table, from, to, err := parseRouteKey(tc.key)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseRouteKey(%q) = (%q, %q, %q, nil), want error", tc.key, table, from, to)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseRouteKey(%q): %v", tc.key, err)
			}
			if table != tc.wantTable || from != tc.wantFrom || to != tc.wantTo {
				t.Errorf("parseRouteKey(%q) = (%q, %q, %q), want (%q, %q, %q)",
					tc.key, table, from, to, tc.wantTable, tc.wantFrom, tc.wantTo)
			}
		})
	}
}

func TestAdminSync_BackfillCommands(t *testing.T) {
	changes := []syncconf.Change{
		{Kind: syncconf.Add, Object: "route", Key: "public.product:hub->store", Risk: syncconf.RiskConfirm,
			Reason: "existing rows are not sent; run admin backfill for the target"},
		{Kind: syncconf.Modify, Object: "route", Key: "public.price:hub->store", Field: "enabled",
			Old: "false", New: "true", Risk: syncconf.RiskConfirm,
			Reason: "existing rows are not sent; run admin backfill for the target"},
		{Kind: syncconf.Add, Object: "route", Key: "public.sale:store->hub", Risk: syncconf.RiskNone},
		{Kind: syncconf.Remove, Object: "route", Key: "public.old:store->store", Risk: syncconf.RiskConfirm,
			Reason: "stops sending at once; outbox rows for it are skipped"},
		{Kind: syncconf.Add, Object: "channel", Key: "catalog", Risk: syncconf.RiskNone},
	}
	got := backfillCommands(changes)
	want := []string{
		"hubsync admin backfill --table public.product --node store",
		"hubsync admin backfill --table public.price --node store",
	}
	if len(got) != len(want) {
		t.Fatalf("backfillCommands = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("backfillCommands[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestAdminSync_ParseRouteKeyColonInTableName(t *testing.T) {
	table, from, to, err := parseRouteKey("public.my:table:v2:hub->store")
	if err != nil {
		t.Fatalf("parseRouteKey: %v", err)
	}
	if table != "public.my:table:v2" || from != "hub" || to != "store" {
		t.Fatalf("parseRouteKey = (%q, %q, %q), want (public.my:table:v2, hub, store)", table, from, to)
	}
}
