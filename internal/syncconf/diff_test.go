package syncconf_test

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"hubsync/internal/syncconf"
)

func ch(name string, priority, maxRows int, maxBytes int64, reserved int, enabled bool) syncconf.ChannelRow {
	return syncconf.ChannelRow{
		Channel:         name,
		Priority:        priority,
		MaxRows:         maxRows,
		MaxBytes:        maxBytes,
		ReservedWorkers: reserved,
		Enabled:         enabled,
	}
}

func tbl(table, channel, capture string) syncconf.TableRow {
	return syncconf.TableRow{Table: table, Channel: channel, Capture: capture}
}

func rt(table, from, to, filter string, lww, enabled bool) syncconf.RouteRow {
	return syncconf.RouteRow{Table: table, FromGroup: from, ToGroup: to, Filter: filter, LWW: lww, Enabled: enabled}
}

func tableDisplay(r syncconf.TableRow) string {
	return fmt.Sprintf("channel=%s capture=%s", r.Channel, r.Capture)
}

func TestSyncConf_Normalize(t *testing.T) {
	f, err := syncconf.Parse([]byte(`version: 1
channels:
  zeta:
    max_rows: 5
    enabled: false
  alpha: {}
tables:
  public.z:
    channel: zeta
    capture: statement
  public.a:
    channel: alpha
routes:
  - tables: [public.z, public.a]
    flows: [store->hub]
`))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	got := f.Normalize()
	want := syncconf.Desired{
		Channels: []syncconf.ChannelRow{
			ch("alpha", 100, 20000, 33554432, 0, true),
			ch("zeta", 100, 5, 33554432, 0, false),
		},
		Tables: []syncconf.TableRow{
			tbl("public.a", "alpha", "row"),
			tbl("public.z", "zeta", "statement"),
		},
		Routes: []syncconf.RouteRow{
			rt("public.a", "store", "hub", "", false, true),
			rt("public.z", "store", "hub", "", false, true),
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Normalize() = %+v, want %+v", got, want)
	}
}

func TestSyncConf_Diff(t *testing.T) {
	channelDisplay := func(c syncconf.ChannelRow) string {
		return fmt.Sprintf("priority=%d max_rows=%d max_bytes=%d reserved_workers=%d enabled=%t",
			c.Priority, c.MaxRows, c.MaxBytes, c.ReservedWorkers, c.Enabled)
	}
	routeDisplay := func(r syncconf.RouteRow) string {
		return fmt.Sprintf("filter=%q lww=%t enabled=%t", r.Filter, r.LWW, r.Enabled)
	}

	baseChannel := ch("c", 100, 20000, 33554432, 0, true)

	tests := []struct {
		name    string
		current syncconf.Desired
		desired syncconf.Desired
		want    []syncconf.Change
	}{
		{
			name:    "channel add",
			desired: syncconf.Desired{Channels: []syncconf.ChannelRow{baseChannel}},
			want: []syncconf.Change{{
				Kind: syncconf.Add, Object: "channel", Key: "c",
				New: channelDisplay(baseChannel), Risk: syncconf.RiskNone,
			}},
		},
		{
			name:    "channel modify priority and max_rows",
			current: syncconf.Desired{Channels: []syncconf.ChannelRow{baseChannel}},
			desired: syncconf.Desired{Channels: []syncconf.ChannelRow{
				ch("c", 10, 5000, 33554432, 0, true),
			}},
			want: []syncconf.Change{
				{Kind: syncconf.Modify, Object: "channel", Key: "c", Field: "max_rows", Old: "20000", New: "5000", Risk: syncconf.RiskNone},
				{Kind: syncconf.Modify, Object: "channel", Key: "c", Field: "priority", Old: "100", New: "10", Risk: syncconf.RiskNone},
			},
		},
		{
			name:    "channel modify max_bytes and reserved_workers",
			current: syncconf.Desired{Channels: []syncconf.ChannelRow{baseChannel}},
			desired: syncconf.Desired{Channels: []syncconf.ChannelRow{
				ch("c", 100, 20000, 65536, 4, true),
			}},
			want: []syncconf.Change{
				{Kind: syncconf.Modify, Object: "channel", Key: "c", Field: "max_bytes", Old: "33554432", New: "65536", Risk: syncconf.RiskNone},
				{Kind: syncconf.Modify, Object: "channel", Key: "c", Field: "reserved_workers", Old: "0", New: "4", Risk: syncconf.RiskNone},
			},
		},
		{
			name:    "channel disable confirm",
			current: syncconf.Desired{Channels: []syncconf.ChannelRow{baseChannel}},
			desired: syncconf.Desired{Channels: []syncconf.ChannelRow{
				ch("c", 100, 20000, 33554432, 0, false),
			}},
			want: []syncconf.Change{{
				Kind: syncconf.Modify, Object: "channel", Key: "c", Field: "enabled",
				Old: "true", New: "false", Risk: syncconf.RiskConfirm,
				Reason: "disabling a channel stops sending",
			}},
		},
		{
			name:    "channel enable none",
			current: syncconf.Desired{Channels: []syncconf.ChannelRow{ch("c", 100, 20000, 33554432, 0, false)}},
			desired: syncconf.Desired{Channels: []syncconf.ChannelRow{baseChannel}},
			want: []syncconf.Change{{
				Kind: syncconf.Modify, Object: "channel", Key: "c", Field: "enabled",
				Old: "false", New: "true", Risk: syncconf.RiskNone,
			}},
		},
		{
			name:    "channel remove confirm",
			current: syncconf.Desired{Channels: []syncconf.ChannelRow{baseChannel}},
			want: []syncconf.Change{{
				Kind: syncconf.Remove, Object: "channel", Key: "c",
				Old: channelDisplay(baseChannel), Risk: syncconf.RiskConfirm,
				Reason: "removing a channel can strand an undelivered backlog; plan checks hs_txn and hs_batch",
			}},
		},
		{
			name: "channel remove blocked by table reference",
			current: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
			},
			desired: syncconf.Desired{
				Tables: []syncconf.TableRow{tbl("public.a", "c", "row")},
			},
			want: []syncconf.Change{{
				Kind: syncconf.Remove, Object: "channel", Key: "c",
				Old: channelDisplay(baseChannel), Risk: syncconf.RiskBlocked,
				Reason: "channel is referenced by a table",
			}},
		},
		{
			name:    "table add",
			current: syncconf.Desired{Channels: []syncconf.ChannelRow{baseChannel}},
			desired: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
			},
			want: []syncconf.Change{{
				Kind: syncconf.Add, Object: "table", Key: "public.a",
				New: tableDisplay(tbl("public.a", "c", "row")), Risk: syncconf.RiskNone,
			}},
		},
		{
			name: "table remove confirm",
			current: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
			},
			desired: syncconf.Desired{Channels: []syncconf.ChannelRow{baseChannel}},
			want: []syncconf.Change{{
				Kind: syncconf.Remove, Object: "table", Key: "public.a",
				Old: tableDisplay(tbl("public.a", "c", "row")), Risk: syncconf.RiskConfirm,
				Reason: "capture stops on every node; outbox history is still delivered",
			}},
		},
		{
			name: "table capture change confirm",
			current: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
			},
			desired: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "statement")},
			},
			want: []syncconf.Change{{
				Kind: syncconf.Modify, Object: "table", Key: "public.a", Field: "capture",
				Old: "row", New: "statement", Risk: syncconf.RiskConfirm,
				Reason: "agents reinstall triggers; statement mode requires an immutable primary key",
			}},
		},
		{
			name: "table channel change blocked",
			current: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel, ch("d", 100, 20000, 33554432, 0, true)},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
			},
			desired: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel, ch("d", 100, 20000, 33554432, 0, true)},
				Tables:   []syncconf.TableRow{tbl("public.a", "d", "row")},
			},
			want: []syncconf.Change{{
				Kind: syncconf.Modify, Object: "table", Key: "public.a", Field: "channel",
				Old: "c", New: "d", Risk: syncconf.RiskBlocked,
				Reason: "moving a table to another channel requires the drain procedure",
			}},
		},
		{
			name: "route add to hub none",
			current: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
			},
			desired: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "store", "hub", "", false, true)},
			},
			want: []syncconf.Change{{
				Kind: syncconf.Add, Object: "route", Key: "public.a:store->hub",
				New: routeDisplay(rt("public.a", "store", "hub", "", false, true)), Risk: syncconf.RiskNone,
			}},
		},
		{
			name: "route add hub to store confirm",
			current: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
			},
			desired: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "hub", "store", "", false, true)},
			},
			want: []syncconf.Change{{
				Kind: syncconf.Add, Object: "route", Key: "public.a:hub->store",
				New: routeDisplay(rt("public.a", "hub", "store", "", false, true)), Risk: syncconf.RiskConfirm,
				Reason: "existing rows are not sent; run admin backfill for the target",
			}},
		},
		{
			name: "route add store to store confirm",
			current: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "store", "hub", "", false, true)},
			},
			desired: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes: []syncconf.RouteRow{
					rt("public.a", "store", "hub", "", false, true),
					rt("public.a", "store", "store", "", false, true),
				},
			},
			want: []syncconf.Change{{
				Kind: syncconf.Add, Object: "route", Key: "public.a:store->store",
				New: routeDisplay(rt("public.a", "store", "store", "", false, true)), Risk: syncconf.RiskConfirm,
				Reason: "existing rows are not sent; run admin backfill for the target",
			}},
		},
		{
			name: "route remove confirm",
			current: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "store", "hub", "", false, true)},
			},
			desired: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
			},
			want: []syncconf.Change{{
				Kind: syncconf.Remove, Object: "route", Key: "public.a:store->hub",
				Old: routeDisplay(rt("public.a", "store", "hub", "", false, true)), Risk: syncconf.RiskConfirm,
				Reason: "stops sending at once; outbox rows for it are skipped",
			}},
		},
		{
			name: "route filter change confirm",
			current: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "hub", "store", "", false, true)},
			},
			desired: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "hub", "store", "o.op = 'I'", false, true)},
			},
			want: []syncconf.Change{{
				Kind: syncconf.Modify, Object: "route", Key: "public.a:hub->store", Field: "filter",
				Old: "", New: "o.op = 'I'", Risk: syncconf.RiskConfirm,
				Reason: "rows that move between targets are not re-sent",
			}},
		},
		{
			name: "route lww change confirm",
			current: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "hub", "store", "", false, true)},
			},
			desired: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "hub", "store", "", true, true)},
			},
			want: []syncconf.Change{{
				Kind: syncconf.Modify, Object: "route", Key: "public.a:hub->store", Field: "lww",
				Old: "false", New: "true", Risk: syncconf.RiskConfirm,
				Reason: "changes conflict resolution for this route",
			}},
		},
		{
			name: "route filter and lww change ordering",
			current: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "hub", "store", "", false, true)},
			},
			desired: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "hub", "store", "o.op = 'I'", true, true)},
			},
			want: []syncconf.Change{
				{
					Kind: syncconf.Modify, Object: "route", Key: "public.a:hub->store", Field: "filter",
					Old: "", New: "o.op = 'I'", Risk: syncconf.RiskConfirm,
					Reason: "rows that move between targets are not re-sent",
				},
				{
					Kind: syncconf.Modify, Object: "route", Key: "public.a:hub->store", Field: "lww",
					Old: "false", New: "true", Risk: syncconf.RiskConfirm,
					Reason: "changes conflict resolution for this route",
				},
			},
		},
		{
			name: "route disable confirm",
			current: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "store", "hub", "", false, true)},
			},
			desired: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "store", "hub", "", false, false)},
			},
			want: []syncconf.Change{{
				Kind: syncconf.Modify, Object: "route", Key: "public.a:store->hub", Field: "enabled",
				Old: "true", New: "false", Risk: syncconf.RiskConfirm,
				Reason: "stops sending at once; outbox rows for it are skipped",
			}},
		},
		{
			name: "route enable targeting store confirm",
			current: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "hub", "store", "", false, false)},
			},
			desired: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "hub", "store", "", false, true)},
			},
			want: []syncconf.Change{{
				Kind: syncconf.Modify, Object: "route", Key: "public.a:hub->store", Field: "enabled",
				Old: "false", New: "true", Risk: syncconf.RiskConfirm,
				Reason: "existing rows are not sent; run admin backfill for the target",
			}},
		},
		{
			name: "route enable targeting hub none",
			current: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "store", "hub", "", false, false)},
			},
			desired: syncconf.Desired{
				Channels: []syncconf.ChannelRow{baseChannel},
				Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
				Routes:   []syncconf.RouteRow{rt("public.a", "store", "hub", "", false, true)},
			},
			want: []syncconf.Change{{
				Kind: syncconf.Modify, Object: "route", Key: "public.a:store->hub", Field: "enabled",
				Old: "false", New: "true", Risk: syncconf.RiskNone,
			}},
		},
		{
			name: "ordering channels tables routes",
			desired: syncconf.Desired{
				Channels: []syncconf.ChannelRow{
					ch("zeta", 100, 20000, 33554432, 0, true),
					ch("alpha", 100, 20000, 33554432, 0, true),
				},
				Tables: []syncconf.TableRow{
					tbl("public.b", "zeta", "row"),
					tbl("public.a", "alpha", "row"),
				},
				Routes: []syncconf.RouteRow{
					rt("public.b", "store", "hub", "", false, true),
					rt("public.a", "hub", "store", "", false, true),
				},
			},
			want: []syncconf.Change{
				{Kind: syncconf.Add, Object: "channel", Key: "alpha", New: channelDisplay(ch("alpha", 100, 20000, 33554432, 0, true)), Risk: syncconf.RiskNone},
				{Kind: syncconf.Add, Object: "channel", Key: "zeta", New: channelDisplay(ch("zeta", 100, 20000, 33554432, 0, true)), Risk: syncconf.RiskNone},
				{Kind: syncconf.Add, Object: "table", Key: "public.a", New: tableDisplay(tbl("public.a", "alpha", "row")), Risk: syncconf.RiskNone},
				{Kind: syncconf.Add, Object: "table", Key: "public.b", New: tableDisplay(tbl("public.b", "zeta", "row")), Risk: syncconf.RiskNone},
				{Kind: syncconf.Add, Object: "route", Key: "public.a:hub->store", New: routeDisplay(rt("public.a", "hub", "store", "", false, true)), Risk: syncconf.RiskConfirm, Reason: "existing rows are not sent; run admin backfill for the target"},
				{Kind: syncconf.Add, Object: "route", Key: "public.b:store->hub", New: routeDisplay(rt("public.b", "store", "hub", "", false, true)), Risk: syncconf.RiskNone},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := syncconf.Diff(tt.current, tt.desired)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Diff() mismatch\ngot:  %#v\nwant: %#v", got, tt.want)
			}
		})
	}
}

func TestSyncConf_Diff_Deterministic(t *testing.T) {
	docA := `version: 1
channels:
  zeta:
    priority: 20
  alpha: {}
tables:
  public.b:
    channel: zeta
  public.a:
    channel: alpha
routes:
  - tables: [public.b]
    flows: [store->hub]
  - tables: [public.a]
    flows: [hub->store]
`
	docB := `version: 1
routes:
  - flows: [hub->store]
    tables: [public.a]
  - flows: [store->hub]
    tables: [public.b]
tables:
  public.a:
    channel: alpha
  public.b:
    channel: zeta
channels:
  alpha: {}
  zeta:
    priority: 20
`
	fA, err := syncconf.Parse([]byte(docA))
	if err != nil {
		t.Fatalf("Parse(docA): %v", err)
	}
	fB, err := syncconf.Parse([]byte(docB))
	if err != nil {
		t.Fatalf("Parse(docB): %v", err)
	}
	dA, dB := fA.Normalize(), fB.Normalize()
	want := syncconf.Diff(syncconf.Desired{}, dA)

	// Reverse the slices of the desired state; Diff must still be identical.
	shuffled := syncconf.Desired{
		Channels: slices.Clone(dA.Channels),
		Tables:   slices.Clone(dA.Tables),
		Routes:   slices.Clone(dA.Routes),
	}
	slices.Reverse(shuffled.Channels)
	slices.Reverse(shuffled.Tables)
	slices.Reverse(shuffled.Routes)

	gotB := syncconf.Diff(syncconf.Desired{}, dB)
	gotShuffled := syncconf.Diff(syncconf.Desired{}, shuffled)
	if !reflect.DeepEqual(want, gotB) {
		t.Errorf("Diff differs after YAML reorder\ngot:  %#v\nwant: %#v", gotB, want)
	}
	if !reflect.DeepEqual(want, gotShuffled) {
		t.Errorf("Diff differs after slice shuffle\ngot:  %#v\nwant: %#v", gotShuffled, want)
	}
	if len(want) == 0 {
		t.Fatal("expected non-empty diff")
	}
	for i := 1; i < len(want); i++ {
		prev, cur := want[i-1], want[i]
		if changeLess(cur, prev) {
			t.Errorf("Diff not ordered at %d: %+v before %+v", i, prev, cur)
		}
	}
}

func changeLess(a, b syncconf.Change) bool {
	rank := func(o string) int {
		switch o {
		case "channel":
			return 0
		case "table":
			return 1
		case "route":
			return 2
		}
		return 3
	}
	if rank(a.Object) != rank(b.Object) {
		return rank(a.Object) < rank(b.Object)
	}
	if a.Key != b.Key {
		return a.Key < b.Key
	}
	return a.Field < b.Field
}

func TestSyncConf_HashCanonicalJSON(t *testing.T) {
	d := syncconf.Desired{
		Channels: []syncconf.ChannelRow{ch("c", 100, 20000, 33554432, 0, true)},
		Tables:   []syncconf.TableRow{tbl("public.a", "c", "row")},
		Routes:   []syncconf.RouteRow{rt("public.a", "store", "hub", "", false, true)},
	}
	wantJSON := `{"channels":[{"channel":"c","priority":100,"max_rows":20000,"max_bytes":33554432,"reserved_workers":0,"enabled":true}],"tables":[{"table":"public.a","channel":"c","capture":"row"}],"routes":[{"table":"public.a","from_group":"store","to_group":"hub","filter":"","lww":false,"enabled":true}]}`
	sum := sha256.Sum256([]byte(wantJSON))
	want := hex.EncodeToString(sum[:])
	if got := d.Hash(); got != want {
		t.Errorf("Hash() = %q, want sha256 of canonical snake_case JSON %q", got, want)
	}
}

func TestSyncConf_HashStable(t *testing.T) {
	docA := `version: 1
channels:
  zeta:
    priority: 20
  alpha: {}
tables:
  public.b:
    channel: zeta
  public.a:
    channel: alpha
routes:
  - tables: [public.b]
    flows: [store->hub]
  - tables: [public.a]
    flows: [hub->store]
`
	docB := `version: 1
routes:
  - flows: [hub->store]
    tables: [public.a]
  - flows: [store->hub]
    tables: [public.b]
tables:
  public.a:
    channel: alpha
  public.b:
    channel: zeta
channels:
  alpha: {}
  zeta:
    priority: 20
`
	docC := docA + "\n# whitespace and comments do not matter\n\n"
	fA, err := syncconf.Parse([]byte(docA))
	if err != nil {
		t.Fatalf("Parse(docA): %v", err)
	}
	fB, err := syncconf.Parse([]byte(docB))
	if err != nil {
		t.Fatalf("Parse(docB): %v", err)
	}
	fC, err := syncconf.Parse([]byte(docC))
	if err != nil {
		t.Fatalf("Parse(docC): %v", err)
	}
	hA, hB, hC := fA.Normalize().Hash(), fB.Normalize().Hash(), fC.Normalize().Hash()
	if hA != hB || hA != hC {
		t.Errorf("Hash not stable: %q %q %q", hA, hB, hC)
	}
	if len(hA) != 64 {
		t.Errorf("Hash length = %d, want 64", len(hA))
	}
	if _, err := hex.DecodeString(hA); err != nil {
		t.Errorf("Hash is not hex: %v", err)
	}

	// Changing a value changes the hash.
	fD, err := syncconf.Parse([]byte(`version: 1
channels:
  zeta:
    priority: 21
  alpha: {}
tables:
  public.b:
    channel: zeta
  public.a:
    channel: alpha
routes:
  - tables: [public.b]
    flows: [store->hub]
  - tables: [public.a]
    flows: [hub->store]
`))
	if err != nil {
		t.Fatalf("Parse(docD): %v", err)
	}
	if fD.Normalize().Hash() == hA {
		t.Error("Hash did not change when priority changed")
	}

	// Desired slice order does not change the hash.
	d := fA.Normalize()
	shuffled := syncconf.Desired{
		Channels: slices.Clone(d.Channels),
		Tables:   slices.Clone(d.Tables),
		Routes:   slices.Clone(d.Routes),
	}
	slices.Reverse(shuffled.Channels)
	slices.Reverse(shuffled.Tables)
	slices.Reverse(shuffled.Routes)
	if shuffled.Hash() != hA {
		t.Errorf("Hash depends on slice order: %q vs %q", shuffled.Hash(), hA)
	}

	// Nil vs empty slices hash the same.
	var empty syncconf.Desired
	if empty.Hash() != (syncconf.Desired{}).Hash() {
		t.Errorf("nil and empty Desired hash differ")
	}
}
