package admin

import (
	"context"
	"errors"
	"strings"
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

func TestAdminSync_Plan_MismatchedStoreRouteFiltersRejected(t *testing.T) {
	f := &syncconf.File{
		Version:  1,
		Channels: map[string]syncconf.ChannelSpec{"c": {}},
		Tables:   map[string]syncconf.TableSpec{"public.customer": {Channel: "c"}},
		Routes: []syncconf.RouteSpec{
			{Tables: []string{"public.customer"}, Flows: []syncconf.Flow{"store->hub"}},
			{Tables: []string{"public.customer"}, Flows: []syncconf.Flow{"hub->store"}, Filter: "o.row_data->>'store_id' = :target"},
			{Tables: []string{"public.customer"}, Flows: []syncconf.Flow{"store->store"}},
		},
	}
	// A nil pool proves validation fails before the plan touches the database.
	_, err := Plan(context.Background(), nil, f)
	if err == nil {
		t.Fatal("Plan mismatched store filters = nil error, want rejection")
	}
	if !errors.Is(err, syncconf.ErrInvalid) {
		t.Errorf("Plan error = %v, want errors.Is(err, syncconf.ErrInvalid)", err)
	}
	for _, want := range []string{"public.customer", "hub->store", "store->store", "routes[1].filter", "routes[2].filter"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Plan error = %q, want substring %q", err, want)
		}
	}
	if _, err := Apply(context.Background(), nil, f, ApplyOptions{Confirm: true}); !errors.Is(err, syncconf.ErrInvalid) {
		t.Errorf("Apply mismatched store filters err = %v, want ErrInvalid", err)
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

func TestAdminSync_ChannelBacklogReason(t *testing.T) {
	tests := []struct {
		name string
		b    channelBacklog
		want string
	}{
		{name: "none", b: channelBacklog{}},
		{name: "open batch", b: channelBacklog{OpenBatches: 2}, want: "undelivered backlog (2 open hs_batch)"},
		{name: "unacked txn", b: channelBacklog{UnackedTxns: 3}, want: "undelivered backlog (3 unacked hs_txn)"},
		{name: "both", b: channelBacklog{OpenBatches: 1, UnackedTxns: 4}, want: "undelivered backlog (1 open hs_batch, 4 unacked hs_txn)"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := channelBacklogReason(tc.b)
			if tc.want == "" {
				if got != "" {
					t.Errorf("channelBacklogReason(%+v) = %q, want empty", tc.b, got)
				}
				return
			}
			if !strings.Contains(got, tc.want) {
				t.Errorf("channelBacklogReason(%+v) = %q, want it to contain %q", tc.b, got, tc.want)
			}
		})
	}
}

func TestAdminSync_BlockChannelRemoveChange(t *testing.T) {
	const confirmReason = "removing a channel can strand an undelivered backlog; plan checks hs_txn and hs_batch"
	backlog := channelBacklog{OpenBatches: 1}
	confirm := syncconf.Change{
		Kind: syncconf.Remove, Object: "channel", Key: "c",
		Risk: syncconf.RiskConfirm, Reason: confirmReason,
	}
	blockChannelRemoveChange(&confirm, backlog)
	if confirm.Risk != syncconf.RiskBlocked || !strings.Contains(confirm.Reason, "undelivered backlog") {
		t.Errorf("confirm channel remove after backlog = %+v, want blocked with backlog reason", confirm)
	}

	// No backlog leaves the change untouched.
	noBacklog := syncconf.Change{
		Kind: syncconf.Remove, Object: "channel", Key: "c",
		Risk: syncconf.RiskConfirm, Reason: confirmReason,
	}
	blockChannelRemoveChange(&noBacklog, channelBacklog{})
	if noBacklog.Risk != syncconf.RiskConfirm || noBacklog.Reason != confirmReason {
		t.Errorf("confirm channel remove without backlog = %+v, want unchanged", noBacklog)
	}

	// An existing blocked reason (table reference) keeps precedence.
	tableBlocked := syncconf.Change{
		Kind: syncconf.Remove, Object: "channel", Key: "c",
		Risk: syncconf.RiskBlocked, Reason: "channel is referenced by a table",
	}
	blockChannelRemoveChange(&tableBlocked, backlog)
	if tableBlocked.Risk != syncconf.RiskBlocked || tableBlocked.Reason != "channel is referenced by a table" {
		t.Errorf("table-blocked channel remove after backlog = %+v, want reason preserved", tableBlocked)
	}

	// Other change kinds are untouched.
	other := syncconf.Change{Kind: syncconf.Remove, Object: "table", Key: "public.t", Risk: syncconf.RiskConfirm}
	blockChannelRemoveChange(&other, backlog)
	if other.Risk != syncconf.RiskConfirm || other.Reason != "" {
		t.Errorf("table remove after backlog = %+v, want unchanged", other)
	}
}
