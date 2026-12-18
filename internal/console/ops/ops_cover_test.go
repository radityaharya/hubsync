package ops

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/console/dto"
	"hubsync/internal/syncconf"
)

func TestNew_TokenGraceZeroIsLiteral(t *testing.T) {
	if got := New(nil, Options{}).tokenGrace; got != 0 {
		t.Fatalf("tokenGrace with zero option = %s, want 0 (immediate revocation)", got)
	}
	if got := New(nil, Options{TokenGrace: 2 * time.Hour}).tokenGrace; got != 2*time.Hour {
		t.Fatalf("tokenGrace = %s, want 2h", got)
	}
	if got := New(nil, Options{}).applyWorkers; got != defaultAppliers {
		t.Fatalf("applyWorkers = %d, want default %d", got, defaultAppliers)
	}
}

func TestNew_MaxOutboxAgeOption(t *testing.T) {
	if got := New(nil, Options{}).maxOutboxAge; got != 0 {
		t.Fatalf("maxOutboxAge with zero option = %s, want 0 (admin default)", got)
	}
	if got := New(nil, Options{MaxOutboxAge: 2 * time.Hour}).maxOutboxAge; got != 2*time.Hour {
		t.Errorf("maxOutboxAge = %s, want 2h", got)
	}
}

func TestOps_FormattingHelpers(t *testing.T) {
	intCases := []struct {
		in   int
		want string
	}{
		{0, "0"},
		{5, "5"},
		{999, "999"},
		{1000, "1,000"},
		{1234567, "1,234,567"},
		{-1234, "-1,234"},
	}
	for _, tc := range intCases {
		if got := formatInt(tc.in); got != tc.want {
			t.Errorf("formatInt(%d) = %q, want %q", tc.in, got, tc.want)
		}
	}

	byteCases := []struct {
		in   int64
		want string
	}{
		{0, "0 bytes"},
		{512, "512 bytes"},
		{1536, "1536 bytes"},
		{2048, "2 KiB"},
		{3 * 1024 * 1024, "3 MiB"},
		{2 * 1024 * 1024 * 1024, "2 GiB"},
		{-1024, "-1024 bytes"},
	}
	for _, tc := range byteCases {
		if got := formatBytes(tc.in); got != tc.want {
			t.Errorf("formatBytes(%d) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestOps_ChangeTextHelpers(t *testing.T) {
	verbCases := []struct {
		k    syncconf.ChangeKind
		want string
	}{
		{syncconf.Add, "add"},
		{syncconf.Modify, "set"},
		{syncconf.Remove, "remove"},
		{syncconf.ChangeKind("other"), "other"},
	}
	for _, tc := range verbCases {
		if got := changeVerb(tc.k); got != tc.want {
			t.Errorf("changeVerb(%q) = %q, want %q", tc.k, got, tc.want)
		}
	}

	textCases := []struct {
		name string
		c    syncconf.Change
		want string
	}{
		{name: "channel add", c: syncconf.Change{Kind: syncconf.Add, Object: "channel", Key: "trading"}, want: "new channel trading"},
		{name: "channel remove", c: syncconf.Change{Kind: syncconf.Remove, Object: "channel", Key: "trading"}, want: "remove channel trading"},
		{name: "channel enable", c: syncconf.Change{Kind: syncconf.Modify, Object: "channel", Key: "trading", Field: "enabled", Old: "false", New: "true"}, want: "enable channel trading"},
		{name: "channel disable", c: syncconf.Change{Kind: syncconf.Modify, Object: "channel", Key: "trading", Field: "enabled", Old: "true", New: "false"}, want: "disable channel trading"},
		{name: "channel max rows", c: syncconf.Change{Kind: syncconf.Modify, Object: "channel", Key: "bulk", Field: "max_rows", Old: "20000", New: "50000"}, want: "bulk batch size 20,000 to 50,000 rows"},
		{name: "channel max bytes", c: syncconf.Change{Kind: syncconf.Modify, Object: "channel", Key: "bulk", Field: "max_bytes", Old: "1048576", New: "2097152"}, want: "bulk batch size 1 MiB to 2 MiB"},
		{name: "channel priority", c: syncconf.Change{Kind: syncconf.Modify, Object: "channel", Key: "trading", Field: "priority", Old: "20", New: "25"}, want: "channel trading priority 20 to 25"},
		{name: "channel reserved", c: syncconf.Change{Kind: syncconf.Modify, Object: "channel", Key: "trading", Field: "reserved_workers", Old: "2", New: "4"}, want: "reserved workers 2 to 4 on channel trading"},
		{name: "channel default", c: syncconf.Change{Kind: syncconf.Modify, Object: "channel", Key: "trading", Field: "other", Old: "a", New: "b"}, want: "channel trading other changes from a to b"},

		{name: "table add with channel", c: syncconf.Change{Kind: syncconf.Add, Object: "table", Key: "public.foo", New: "channel=catalog capture=row"}, want: "new table public.foo on channel catalog; backfill needed"},
		{name: "table add without channel", c: syncconf.Change{Kind: syncconf.Add, Object: "table", Key: "public.foo", New: "capture=row"}, want: "new table public.foo; backfill needed"},
		{name: "table remove", c: syncconf.Change{Kind: syncconf.Remove, Object: "table", Key: "public.foo"}, want: "remove table public.foo"},
		{name: "table capture row", c: syncconf.Change{Kind: syncconf.Modify, Object: "table", Key: "public.foo", Field: "capture", Old: "statement", New: "row"}, want: "public.foo capture changes to per row; triggers are reinstalled on every spoke"},
		{name: "table capture custom", c: syncconf.Change{Kind: syncconf.Modify, Object: "table", Key: "public.foo", Field: "capture", New: "weird"}, want: "public.foo capture changes to weird; triggers are reinstalled on every spoke"},
		{name: "table channel move", c: syncconf.Change{Kind: syncconf.Modify, Object: "table", Key: "public.foo", Field: "channel", Old: "a", New: "b"}, want: "move table public.foo from channel a to b"},
		{name: "table pk cols", c: syncconf.Change{Kind: syncconf.Modify, Object: "table", Key: "public.foo", Field: "pk_cols", Old: "{id}", New: "{id,line}"}, want: "primary key columns for public.foo change from {id} to {id,line}"},
		{name: "table default", c: syncconf.Change{Kind: syncconf.Modify, Object: "table", Key: "public.foo", Field: "x", Old: "a", New: "b"}, want: "table public.foo x changes from a to b"},

		{name: "route add to store", c: syncconf.Change{Kind: syncconf.Add, Object: "route", Key: "public.foo:hub->store"}, want: "new route for public.foo hub->store; backfill needed"},
		{name: "route add to hub", c: syncconf.Change{Kind: syncconf.Add, Object: "route", Key: "public.foo:store->hub"}, want: "new route for public.foo store->hub"},
		{name: "route add invalid key", c: syncconf.Change{Kind: syncconf.Add, Object: "route", Key: "badkey"}, want: "new route for badkey"},
		{name: "route remove", c: syncconf.Change{Kind: syncconf.Remove, Object: "route", Key: "public.foo:hub->store"}, want: "remove route for public.foo hub->store"},
		{name: "route enable store", c: syncconf.Change{Kind: syncconf.Modify, Object: "route", Key: "public.foo:hub->store", Field: "enabled", Old: "false", New: "true"}, want: "enable route for public.foo hub->store; backfill needed"},
		{name: "route enable hub", c: syncconf.Change{Kind: syncconf.Modify, Object: "route", Key: "public.foo:store->hub", Field: "enabled", Old: "false", New: "true"}, want: "enable route for public.foo store->hub"},
		{name: "route disable", c: syncconf.Change{Kind: syncconf.Modify, Object: "route", Key: "public.foo:hub->store", Field: "enabled", Old: "true", New: "false"}, want: "disable route for public.foo hub->store"},
		{name: "route filter", c: syncconf.Change{Kind: syncconf.Modify, Object: "route", Key: "public.foo:hub->store", Field: "filter", Old: "a", New: "b"}, want: `change filter on route for public.foo hub->store from "a" to "b"`},
		{name: "route lww on", c: syncconf.Change{Kind: syncconf.Modify, Object: "route", Key: "public.foo:hub->store", Field: "lww", Old: "false", New: "true"}, want: "turn on last-write-wins for public.foo hub->store"},
		{name: "route lww off", c: syncconf.Change{Kind: syncconf.Modify, Object: "route", Key: "public.foo:hub->store", Field: "lww", Old: "true", New: "false"}, want: "turn off last-write-wins for public.foo hub->store"},
		{name: "route default", c: syncconf.Change{Kind: syncconf.Modify, Object: "route", Key: "public.foo:hub->store", Field: "x", Old: "a", New: "b"}, want: "route public.foo hub->store x changes from a to b"},

		{name: "other object with field", c: syncconf.Change{Kind: syncconf.Modify, Object: "thing", Key: "k", Field: "f", Old: "a", New: "b"}, want: "modify thing k f from a to b"},
		{name: "other object plain", c: syncconf.Change{Kind: syncconf.Add, Object: "thing", Key: "k"}, want: "add thing k"},
	}
	for _, tc := range textCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := changeText(tc.c); got != tc.want {
				t.Errorf("changeText = %q, want %q", got, tc.want)
			}
		})
	}
	if got := displayField("channel=catalog capture=row", "capture"); got != "row" {
		t.Errorf("displayField capture = %q, want row", got)
	}
	if got := displayField("channel=catalog", "missing"); got != "" {
		t.Errorf("displayField missing = %q, want empty", got)
	}
}

func TestOps_ParseRouteChangeKeyAndCanonicalFlows(t *testing.T) {
	keyCases := []struct {
		key             string
		table, from, to string
		ok              bool
	}{
		{"public.foo:hub->store", "public.foo", "hub", "store", true},
		{"public.foo:store->store", "public.foo", "store", "store", true},
		{"badkey", "", "", "", false},
		{":hub->store", "", "", "", false},
		{"public.foo:hubstore", "", "", "", false},
		{"public.foo:->store", "", "", "", false},
		{"public.foo:hub->", "", "", "", false},
	}
	for _, tc := range keyCases {
		table, from, to, ok := parseRouteChangeKey(tc.key)
		if table != tc.table || from != tc.from || to != tc.to || ok != tc.ok {
			t.Errorf("parseRouteChangeKey(%q) = (%q,%q,%q,%v), want (%q,%q,%q,%v)",
				tc.key, table, from, to, ok, tc.table, tc.from, tc.to, tc.ok)
		}
	}

	full := canonicalLWWFlows([]string{"hub->store", "store->store", "store->hub", "hub->store"})
	wantFull := []string{"store->hub", "hub->store", "store->store"}
	if !reflect.DeepEqual(full, wantFull) {
		t.Errorf("canonicalLWWFlows(full) = %v, want %v", full, wantFull)
	}
	partial := canonicalLWWFlows([]string{"store->hub", "hub->store"})
	wantPartial := []string{"hub->store", "store->hub"}
	if !reflect.DeepEqual(partial, wantPartial) {
		t.Errorf("canonicalLWWFlows(partial) = %v, want %v", partial, wantPartial)
	}
	if got := appendUnique([]string{"a", "b"}, "a"); !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Errorf("appendUnique duplicate = %v, want [a b]", got)
	}
	if got := appendUnique([]string{"a"}, "b"); !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Errorf("appendUnique new = %v, want [a b]", got)
	}
}

func TestOps_SanitizeConfigErrorAndInvalidResult(t *testing.T) {
	if got := sanitizeConfigError(nil); got != "" {
		t.Errorf("sanitizeConfigError(nil) = %q, want empty", got)
	}
	if got := sanitizeConfigError(errors.New("  line 1\n\tline   2  ")); got != "line 1 line 2" {
		t.Errorf("sanitizeConfigError whitespace = %q, want collapsed", got)
	}
	if got := sanitizeConfigError(errors.New("   \n\t ")); got != "invalid sync config" {
		t.Errorf("sanitizeConfigError blank = %q, want default", got)
	}
	long := strings.Repeat("é", 600)
	got := sanitizeConfigError(errors.New(long))
	runes := []rune(got)
	if len(runes) != 503 || !strings.HasSuffix(got, "...") {
		t.Errorf("sanitizeConfigError long length = %d suffix=%q, want 500 runes + ...", len(runes), got[len(got)-3:])
	}
	res := invalidConfigResult(errors.New("bad\nyaml"))
	if res.Valid || res.Error != "bad yaml" {
		t.Errorf("invalidConfigResult = %+v, want invalid with sanitized error", res)
	}
}

func TestOps_MapAdminError(t *testing.T) {
	if got := mapAdminError(nil); got != nil {
		t.Errorf("mapAdminError(nil) = %v, want nil", got)
	}
	cases := []struct {
		name     string
		in       error
		wantDTO  error
		wantKeep error
	}{
		{"node not found", admin.ErrNodeNotFound, dto.ErrNotFound, admin.ErrNodeNotFound},
		{"batch not found", admin.ErrBatchNotFound, dto.ErrNotFound, admin.ErrBatchNotFound},
		{"needs confirm", admin.ErrNeedsConfirm, dto.ErrConfirm, admin.ErrNeedsConfirm},
		{"node exists", admin.ErrNodeExists, dto.ErrConflict, admin.ErrNodeExists},
		{"reload hub", admin.ErrReloadHub, dto.ErrConflict, admin.ErrReloadHub},
		{"token hub", admin.ErrTokenHubNode, dto.ErrConflict, admin.ErrTokenHubNode},
		{"token no hash", admin.ErrTokenNoHash, dto.ErrConflict, admin.ErrTokenNoHash},
		{"blocked", admin.ErrBlocked, dto.ErrConflict, admin.ErrBlocked},
		{"plan errors", admin.ErrPlanErrors, dto.ErrConflict, admin.ErrPlanErrors},
		{"batch not failed", admin.ErrBatchNotFailed, dto.ErrConflict, admin.ErrBatchNotFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := mapAdminError(tc.in)
			if !errors.Is(got, tc.wantDTO) || !errors.Is(got, tc.wantKeep) {
				t.Errorf("mapAdminError(%v) = %v, want chain to %v and %v", tc.in, got, tc.wantDTO, tc.wantKeep)
			}
		})
	}
	other := errors.New("boom")
	if got := mapAdminError(other); got != other {
		t.Errorf("mapAdminError(other) = %v, want original error identity", got)
	}
}

func TestOps_NilPoolChecksAndBatchIDs(t *testing.T) {
	ctx := context.Background()
	var nilOps *Ops
	if err := nilOps.check(); err == nil || !strings.Contains(err.Error(), "nil pool") {
		t.Errorf("nil receiver check err = %v", err)
	}
	o := New(nil, Options{})
	if _, err := o.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: "store-1"}, ""); err == nil {
		t.Error("CreateSpoke nil pool = nil error, want error")
	}
	if err := o.PauseSpoke(ctx, "alice", "store-1"); err == nil {
		t.Error("PauseSpoke nil pool = nil error, want error")
	}
	if err := o.ResumeSpoke(ctx, "alice", "store-1"); err == nil {
		t.Error("ResumeSpoke nil pool = nil error, want error")
	}
	if err := o.ReloadSpoke(ctx, "alice", "store-1"); err == nil {
		t.Error("ReloadSpoke nil pool = nil error, want error")
	}
	if _, err := o.RotateToken(ctx, "alice", "store-1"); err == nil {
		t.Error("RotateToken nil pool = nil error, want error")
	}
	if err := o.RemoveSpoke(ctx, "alice", "store-1", true); err == nil {
		t.Error("RemoveSpoke nil pool = nil error, want error")
	}

	// Validation paths that fail before touching the pool work on a non-nil
	// zero-value pool.
	live := New(new(pgxpool.Pool), Options{})
	if _, err := live.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: "bad_id"}, ""); !errors.Is(err, dto.ErrInvalid) {
		t.Errorf("CreateSpoke invalid id err = %v, want ErrInvalid", err)
	}
	if err := live.RetryBatch(ctx, "alice", "not-a-uuid"); !errors.Is(err, dto.ErrInvalid) {
		t.Errorf("RetryBatch invalid id err = %v, want ErrInvalid", err)
	}
	if err := live.SkipBatch(ctx, "alice", "not-a-uuid", true); !errors.Is(err, dto.ErrInvalid) {
		t.Errorf("SkipBatch invalid id err = %v, want ErrInvalid", err)
	}
	if err := live.SkipBatch(ctx, "alice", "00000000-0000-0000-0000-000000000000", false); !errors.Is(err, dto.ErrConfirm) {
		t.Errorf("SkipBatch unconfirmed err = %v, want ErrConfirm", err)
	}
	res, err := live.PlanConfig(ctx, dto.PlanRequest{YAML: "version: 2\nchannels: {}\ntables: {}\nroutes: []\n"})
	if err != nil {
		t.Fatalf("PlanConfig invalid YAML returned error: %v", err)
	}
	if res.Valid || res.Error == "" {
		t.Errorf("PlanConfig invalid YAML = %+v, want Valid false with Error", res)
	}
}

func TestOps_SynthesizeReservedWorkersExceed(t *testing.T) {
	o := New(nil, Options{ApplyWorkers: 4})
	desired := syncconf.Desired{
		Channels: []syncconf.ChannelRow{{Channel: "a", ReservedWorkers: 3}, {Channel: "b", ReservedWorkers: 2}},
	}
	checks := o.synthesizeChecks(desired, nil)
	if len(checks) != 1 {
		t.Fatalf("checks = %+v, want 1 reserved warning", checks)
	}
	c := checks[0]
	if c.Severity != "warning" || c.Code != "reserved_workers_exceed" || c.Text != "Reserved workers exceed the hub: 5 of 4" {
		t.Errorf("check = %+v, want warning reserved_workers_exceed 5 of 4", c)
	}
	if _, err := parseBatchID("00000000-0000-0000-0000-000000000001"); err != nil {
		t.Errorf("parseBatchID valid: %v", err)
	}
	if _, err := parseBatchID("bad"); !errors.Is(err, dto.ErrInvalid) {
		t.Errorf("parseBatchID invalid err = %v, want ErrInvalid", err)
	}
	if got := resolvePublicURL(" https://req.example/ ", ""); got != "https://req.example" {
		t.Errorf("resolvePublicURL trim = %q, want https://req.example", got)
	}
}
