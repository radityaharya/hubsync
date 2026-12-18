package ops

import (
	"errors"
	"math/rand/v2"
	"os"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"hubsync/internal/admin"
	"hubsync/internal/config"
	"hubsync/internal/console/dto"
	"hubsync/internal/syncconf"
)

func TestRender_RoundTripDeploySyncYAML(t *testing.T) {
	raw, err := os.ReadFile("../../../deploy/sync.yaml")
	if err != nil {
		t.Fatalf("read deploy/sync.yaml: %v", err)
	}
	f, err := syncconf.Parse(raw)
	if err != nil {
		t.Fatalf("parse deploy/sync.yaml: %v", err)
	}
	want := f.Normalize()
	rendered := Render(want)
	f2, err := syncconf.Parse([]byte(rendered))
	if err != nil {
		t.Fatalf("parse rendered YAML: %v\n%s", err, rendered)
	}
	got := f2.Normalize()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round trip mismatch\nwant: %+v\ngot:  %+v\nyaml:\n%s", want, got, rendered)
	}
	if again := Render(got); again != rendered {
		t.Fatalf("Render not idempotent\nfirst:\n%s\nsecond:\n%s", rendered, again)
	}
}

func TestRender_EmptyDesired(t *testing.T) {
	d := syncconf.Desired{
		Channels: []syncconf.ChannelRow{},
		Tables:   []syncconf.TableRow{},
		Routes:   []syncconf.RouteRow{},
	}
	rendered := Render(d)
	if !strings.Contains(rendered, "version: 1") {
		t.Fatalf("rendered empty config missing version:\n%s", rendered)
	}
	f, err := syncconf.Parse([]byte(rendered))
	if err != nil {
		t.Fatalf("parse rendered empty config: %v\n%s", err, rendered)
	}
	got := f.Normalize()
	if !reflect.DeepEqual(got, d) {
		t.Fatalf("round trip empty mismatch: want %+v got %+v", d, got)
	}
}

func TestRender_PropertyRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261216, 7))
	for iter := 0; iter < 250; iter++ {
		d := randomDesired(rng, iter)
		rendered := Render(d)
		f, err := syncconf.Parse([]byte(rendered))
		if err != nil {
			t.Fatalf("iter %d: parse rendered: %v\ndesired: %+v\nyaml:\n%s", iter, err, d, rendered)
		}
		got := f.Normalize()
		if !reflect.DeepEqual(got, d) {
			t.Fatalf("iter %d: round trip mismatch\nwant: %+v\ngot:  %+v\nyaml:\n%s", iter, d, got, rendered)
		}
	}
}

func randomDesired(rng *rand.Rand, iter int) syncconf.Desired {
	d := syncconf.Desired{
		Channels: []syncconf.ChannelRow{},
		Tables:   []syncconf.TableRow{},
		Routes:   []syncconf.RouteRow{},
	}
	nCh := rng.IntN(4)
	for i := 0; i < nCh; i++ {
		d.Channels = append(d.Channels, syncconf.ChannelRow{
			Channel:         "ch" + string(rune('a'+i)),
			Priority:        rng.IntN(100),
			MaxRows:         1 + rng.IntN(50000),
			MaxBytes:        int64(1024 * (1 + rng.IntN(1<<16))),
			ReservedWorkers: rng.IntN(9),
			Enabled:         rng.IntN(4) != 0,
		})
	}
	if nCh == 0 {
		return d
	}
	type flowPair struct{ from, to string }
	allFlows := []flowPair{
		{"hub", "store"},
		{"store", "hub"},
		{"store", "store"},
	}
	type edge struct {
		table  string
		from   string
		to     string
		filter string
		lww    bool
		en     bool
	}
	var edges []edge
	seen := make(map[[3]string]bool)
	nTbl := rng.IntN(6)
	for i := 0; i < nTbl; i++ {
		name := "public.t" + string(rune('a'+i)) + strconvI(iter)
		ch := d.Channels[rng.IntN(nCh)].Channel
		capture := "row"
		if rng.IntN(3) == 0 {
			capture = "statement"
		}
		d.Tables = append(d.Tables, syncconf.TableRow{Table: name, Channel: ch, Capture: capture})
		enabled := rng.IntN(5) != 0
		if capture == "row" && rng.IntN(4) == 0 {
			for _, fl := range allFlows {
				k := [3]string{name, fl.from, fl.to}
				if seen[k] {
					continue
				}
				seen[k] = true
				edges = append(edges, edge{table: name, from: fl.from, to: fl.to, lww: true, en: enabled})
			}
			continue
		}
		// hub->store and store->store filters must agree for one table, so
		// store->store copies whatever filter hub->store chose above.
		hubStoreFilter := ""
		for _, fl := range allFlows {
			if rng.IntN(2) == 0 {
				continue
			}
			k := [3]string{name, fl.from, fl.to}
			if seen[k] {
				continue
			}
			seen[k] = true
			filter := ""
			if fl.from == "hub" && fl.to == "store" && rng.IntN(2) == 0 {
				filter = "o.row_data->>'store_id' = :target"
				hubStoreFilter = filter
			}
			if fl.from == "store" && fl.to == "store" {
				filter = hubStoreFilter
			}
			edges = append(edges, edge{table: name, from: fl.from, to: fl.to, filter: filter, en: enabled})
		}
		// store->store requires store->hub for the same table.
		if seen[[3]string{name, "store", "store"}] && !seen[[3]string{name, "store", "hub"}] {
			seen[[3]string{name, "store", "hub"}] = true
			edges = append(edges, edge{table: name, from: "store", to: "hub", en: enabled})
		}
	}
	for _, e := range edges {
		d.Routes = append(d.Routes, syncconf.RouteRow{
			Table:     e.table,
			FromGroup: e.from,
			ToGroup:   e.to,
			Filter:    e.filter,
			LWW:       e.lww,
			Enabled:   e.en,
		})
	}
	sort.Slice(d.Channels, func(i, j int) bool { return d.Channels[i].Channel < d.Channels[j].Channel })
	sort.Slice(d.Tables, func(i, j int) bool { return d.Tables[i].Table < d.Tables[j].Table })
	sort.Slice(d.Routes, func(i, j int) bool {
		a, b := d.Routes[i], d.Routes[j]
		if a.Table != b.Table {
			return a.Table < b.Table
		}
		if a.FromGroup != b.FromGroup {
			return a.FromGroup < b.FromGroup
		}
		return a.ToGroup < b.ToGroup
	})
	return d
}

func strconvI(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

func TestValidateNewSpoke_Table(t *testing.T) {
	tests := []struct {
		name     string
		req      dto.NewSpokeRequest
		wantZone string
		wantTags []string
		wantErr  error
	}{
		{
			name:     "minimal defaults zone and empty tags",
			req:      dto.NewSpokeRequest{ID: "store-1"},
			wantZone: "default",
			wantTags: []string{},
		},
		{
			name:     "zone and tags kept",
			req:      dto.NewSpokeRequest{ID: "store-east-01", Zone: "east-1", Tags: []string{"pharmacy", "tier-2"}},
			wantZone: "east-1",
			wantTags: []string{"pharmacy", "tier-2"},
		},
		{name: "hub is conflict", req: dto.NewSpokeRequest{ID: "hub"}, wantErr: dto.ErrConflict},
		{name: "empty id", req: dto.NewSpokeRequest{ID: ""}, wantErr: dto.ErrInvalid},
		{name: "single char id", req: dto.NewSpokeRequest{ID: "a"}, wantErr: dto.ErrInvalid},
		{name: "uppercase id", req: dto.NewSpokeRequest{ID: "Store-1"}, wantErr: dto.ErrInvalid},
		{name: "underscore id", req: dto.NewSpokeRequest{ID: "store_1"}, wantErr: dto.ErrInvalid},
		{name: "leading digit id", req: dto.NewSpokeRequest{ID: "1store"}, wantErr: dto.ErrInvalid},
		{name: "id too long", req: dto.NewSpokeRequest{ID: "s" + strings.Repeat("a", 41)}, wantErr: dto.ErrInvalid},
		{name: "id max len ok", req: dto.NewSpokeRequest{ID: "s" + strings.Repeat("a", 40)}, wantZone: "default", wantTags: []string{}},
		{name: "invalid zone", req: dto.NewSpokeRequest{ID: "store-1", Zone: "East"}, wantErr: dto.ErrInvalid},
		{name: "zone too long", req: dto.NewSpokeRequest{ID: "store-1", Zone: strings.Repeat("a", 31)}, wantErr: dto.ErrInvalid},
		{name: "invalid tag", req: dto.NewSpokeRequest{ID: "store-1", Tags: []string{"bad_tag"}}, wantErr: dto.ErrInvalid},
		{name: "tag too long", req: dto.NewSpokeRequest{ID: "store-1", Tags: []string{strings.Repeat("a", 21)}}, wantErr: dto.ErrInvalid},
		{name: "too many tags", req: dto.NewSpokeRequest{ID: "store-1", Tags: []string{
			"a1", "a2", "a3", "a4", "a5", "a6", "a7", "a8", "a9", "a10", "a11",
		}}, wantErr: dto.ErrInvalid},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			zone, tags, err := validateNewSpoke(tc.req)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if zone != tc.wantZone || !reflect.DeepEqual(tags, tc.wantTags) {
				t.Fatalf("got zone=%q tags=%#v, want zone=%q tags=%#v", zone, tags, tc.wantZone, tc.wantTags)
			}
		})
	}
}

var envTokenRE = regexp.MustCompile(`HUBSYNC_[A-Z0-9_]+`)

func configEnvKeys(t *testing.T) map[string]bool {
	t.Helper()
	out := make(map[string]bool)
	durationType := reflect.TypeOf(time.Duration(0))
	var walk func(prefix string, rt reflect.Type)
	walk = func(prefix string, rt reflect.Type) {
		for rt.Kind() == reflect.Pointer {
			rt = rt.Elem()
		}
		if rt.Kind() != reflect.Struct {
			return
		}
		for i := 0; i < rt.NumField(); i++ {
			f := rt.Field(i)
			tag := f.Tag.Get("yaml")
			if tag == "-" {
				continue
			}
			if tag == "" {
				tag = f.Name
			}
			path := tag
			if prefix != "" {
				path = prefix + "." + tag
			}
			if f.Type != durationType && f.Type.Kind() == reflect.Struct {
				walk(path, f.Type)
				continue
			}
			out["HUBSYNC_"+strings.ToUpper(strings.ReplaceAll(path, ".", "__"))] = true
		}
	}
	walk("", reflect.TypeOf(config.Config{}))
	return out
}

func TestInstallSnippets_ConfigKeysAndContent(t *testing.T) {
	if !configEnvKeys(t)["HUBSYNC_AGENT__TOKEN_FILE"] {
		t.Fatal("test derivation failed: HUBSYNC_AGENT__TOKEN_FILE not derived from config tags")
	}
	allowed := configEnvKeys(t)
	required := []string{
		envNodeID, envRole, envDatabaseURL, envAgentHubURL, envAgentTokenFile,
		envAgentPollInterval, envAgentMaxParallel, envAgentMaxAttempts,
	}
	snips := buildInstallSnippets("store-017", "tok-abc123", "https://hub.example.com")
	cases := []struct {
		name string
		text string
	}{
		{"docker", snips.Docker},
		{"systemd", snips.Systemd},
		{"windows", snips.Windows},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.text == "" {
				t.Fatal("empty snippet")
			}
			found := envTokenRE.FindAllString(tc.text, -1)
			for _, key := range found {
				if !allowed[key] {
					t.Errorf("snippet references unknown config env key %s", key)
				}
			}
			for _, key := range required {
				if !strings.Contains(tc.text, key) {
					t.Errorf("snippet missing %s:\n%s", key, tc.text)
				}
			}
			for _, want := range []string{
				"store-017", "tok-abc123", "https://hub.example.com", placeholderDSN,
			} {
				if !strings.Contains(tc.text, want) {
					t.Errorf("snippet missing %q:\n%s", want, tc.text)
				}
			}
			if strings.Contains(tc.text, "HUBSYNC_AGENT__TOKEN=") ||
				strings.Contains(tc.text, "HUBSYNC_AGENT__TOKEN ") {
				t.Errorf("snippet uses non-existent token env var:\n%s", tc.text)
			}
		})
	}
}

func TestResolvePublicURL(t *testing.T) {
	tests := []struct {
		name, request, option, want string
	}{
		{"placeholder", "", "", placeholderPublicURL},
		{"option", "", "https://hub.example/", "https://hub.example"},
		{"request fallback", "https://req.example", "", "https://req.example"},
		{"option wins over request", "https://req.example", "https://hub.example", "https://hub.example"},
		{"trim slash", "", "https://hub.example/", "https://hub.example"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := resolvePublicURL(tc.request, tc.option); got != tc.want {
				t.Fatalf("resolvePublicURL = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestChangeText_Examples(t *testing.T) {
	tests := []struct {
		name string
		c    syncconf.Change
		want string
	}{
		{
			name: "capture to statement",
			c: syncconf.Change{
				Kind: syncconf.Modify, Object: "table", Key: "public.inventory_movement",
				Field: "capture", Old: "row", New: "statement",
			},
			want: "public.inventory_movement capture changes to per statement; triggers are reinstalled on every spoke",
		},
		{
			name: "max rows",
			c: syncconf.Change{
				Kind: syncconf.Modify, Object: "channel", Key: "bulk",
				Field: "max_rows", Old: "20000", New: "50000",
			},
			want: "bulk batch size 20,000 to 50,000 rows",
		},
		{
			name: "new table",
			c: syncconf.Change{
				Kind: syncconf.Add, Object: "table", Key: "public.foo",
				New: "channel=catalog capture=row",
			},
			want: "new table public.foo on channel catalog; backfill needed",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := changeText(tc.c); got != tc.want {
				t.Fatalf("changeText = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestSynthesizeChecks_PassLines(t *testing.T) {
	o := New(nil, Options{ApplyWorkers: 16})
	desired := syncconf.Desired{
		Channels: []syncconf.ChannelRow{
			{Channel: "a", ReservedWorkers: 2},
			{Channel: "b", ReservedWorkers: 8},
			{Channel: "c", ReservedWorkers: 1},
		},
		Tables: []syncconf.TableRow{
			{Table: "public.a", Channel: "a", Capture: "row"},
			{Table: "public.b", Channel: "b", Capture: "statement"},
		},
		Routes: []syncconf.RouteRow{
			{Table: "public.a", FromGroup: "store", ToGroup: "hub", Enabled: true},
			{Table: "public.b", FromGroup: "store", ToGroup: "hub", Enabled: true},
		},
	}
	checks := o.synthesizeChecks(desired, nil)
	byCode := make(map[string]dto.PlanCheck)
	for _, c := range checks {
		byCode[c.Code] = c
	}
	if c := byCode["reserved_workers_ok"]; c.Severity != "pass" || c.Text != "Reserved workers fit the hub: 11 of 16" {
		t.Errorf("reserved workers check = %+v, want pass 11 of 16", c)
	}
	if c := byCode["fk_same_channel_ok"]; c.Severity != "pass" || c.Text != "Related tables share a channel" {
		t.Errorf("fk check = %+v", c)
	}
	if c := byCode["pk_present_ok"]; c.Severity != "pass" || c.Text != "Every table has a primary key" {
		t.Errorf("pk check = %+v", c)
	}
	if c := byCode["statement_pk_ok"]; c.Severity != "pass" || c.Table != "public.b" ||
		c.Text != "Per statement capture needs a fixed primary key: public.b ok" {
		t.Errorf("statement pk check = %+v", c)
	}

	// Problems suppress the matching pass lines.
	checks = o.synthesizeChecks(desired, []admin.Problem{
		{Severity: admin.SeverityError, Code: "pk_missing", Table: "public.a", Message: "table has no primary key"},
		{Severity: admin.SeverityError, Code: "fk_cross_channel", Table: "public.a", Message: "cross channel"},
		{Severity: admin.SeverityError, Code: "statement_mode_pk_cascade", Table: "public.b", Message: "cascade"},
	})
	byCode = make(map[string]dto.PlanCheck)
	for _, c := range checks {
		byCode[c.Code] = c
	}
	for _, gone := range []string{"fk_same_channel_ok", "pk_present_ok", "statement_pk_ok"} {
		if _, ok := byCode[gone]; ok {
			t.Errorf("synthesized %s despite matching problem", gone)
		}
	}

	// No tables: the catalog checks did not run, so no table pass lines.
	empty := syncconf.Desired{Channels: desired.Channels}
	for _, c := range o.synthesizeChecks(empty, nil) {
		if c.Code != "reserved_workers_ok" {
			t.Errorf("unexpected check with no tables: %+v", c)
		}
	}
}

func TestRender_OwnerKeyRoundTrip(t *testing.T) {
	d := syncconf.Desired{
		Channels: []syncconf.ChannelRow{{Channel: "c", Priority: 100, MaxRows: 20000, MaxBytes: 33554432, Enabled: true}},
		Tables:   []syncconf.TableRow{{Table: "public.a", Channel: "c", Capture: "row", OwnerKey: "store_id"}},
		Routes:   []syncconf.RouteRow{{Table: "public.a", FromGroup: "store", ToGroup: "hub", Enabled: true}},
	}
	rendered := Render(d)
	if !strings.Contains(rendered, "owner_key: store_id") {
		t.Fatalf("rendered YAML missing owner_key:\n%s", rendered)
	}
	f, err := syncconf.Parse([]byte(rendered))
	if err != nil {
		t.Fatalf("parse rendered: %v", err)
	}
	got := f.Normalize()
	if !reflect.DeepEqual(got, d) {
		t.Fatalf("round trip mismatch: want %+v got %+v\n%s", d, got, rendered)
	}
}

func TestDockerSnippet_LineContinuationsValid(t *testing.T) {
	s := dockerSnippet("store-1", "tok123", "https://hub.example.com")
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	inDocker := false
	sawImage := false
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "docker run ") {
			inDocker = true
		}
		if !inDocker {
			continue
		}
		if strings.HasPrefix(trimmed, "#") {
			t.Fatalf("line %d: comment %q inside backslash-continued docker run breaks POSIX sh:\n%s", i+1, line, s)
		}
		if strings.HasSuffix(line, `\`) {
			continue
		}
		if trimmed != "hubsync:latest agent" {
			t.Fatalf("docker run ended on %q, want %q:\n%s", trimmed, "hubsync:latest agent", s)
		}
		sawImage = true
		inDocker = false
	}
	if !sawImage {
		t.Fatalf("docker run snippet did not reach image command:\n%s", s)
	}
}

func TestParseRouteChangeKey_ColonInTableName(t *testing.T) {
	table, from, to, ok := parseRouteChangeKey("public.my:table:v2:hub->store")
	if !ok {
		t.Fatal("parseRouteChangeKey returned ok=false")
	}
	if table != "public.my:table:v2" || from != "hub" || to != "store" {
		t.Fatalf("parseRouteChangeKey = (%q, %q, %q), want (public.my:table:v2, hub, store)", table, from, to)
	}
}
