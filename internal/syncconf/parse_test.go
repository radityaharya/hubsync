package syncconf_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"hubsync/internal/syncconf"
)

const minimalValid = `version: 1
channels:
  c: {}
tables:
  public.a:
    channel: c
routes:
  - tables: [public.a]
    flows: [store->hub]
`

func TestSyncConf_Parse_Strict(t *testing.T) {
	tests := []struct {
		name     string
		yaml     string
		wantErr  bool
		contains []string
		invalid  bool
	}{
		{
			name: "valid minimal",
			yaml: minimalValid,
		},
		{
			name:    "unknown top level field",
			yaml:    strings.Replace(minimalValid, "version: 1", "version: 1\nextra: true", 1),
			wantErr: true, contains: []string{"line 2", "extra"},
		},
		{
			name:    "unknown channel field",
			yaml:    strings.Replace(minimalValid, "  c: {}", "  c:\n    prio: 1", 1),
			wantErr: true, contains: []string{"line", "prio"},
		},
		{
			name:    "rejected from to shorthand",
			yaml:    "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    from: [store]\n    to: [hub]\n",
			wantErr: true, contains: []string{"line", "from"},
		},
		{
			name:    "duplicate table key",
			yaml:    "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\n  public.a:\n    channel: c\n",
			wantErr: true, contains: []string{"already defined"},
		},
		{
			name:    "missing version",
			yaml:    "channels:\n  c: {}\ntables:\n  public.a:\n    channel: c\n",
			wantErr: true, contains: []string{"version"}, invalid: true,
		},
		{
			name:    "wrong version",
			yaml:    "version: 2\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\n",
			wantErr: true, contains: []string{"version"}, invalid: true,
		},
		{
			name:    "empty document",
			yaml:    "",
			wantErr: true, contains: []string{"version"}, invalid: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, err := syncconf.Parse([]byte(tt.yaml))
			if !tt.wantErr {
				if err != nil {
					t.Fatalf("Parse() error = %v, want nil", err)
				}
				if f == nil {
					t.Fatal("Parse() returned nil file")
				}
				return
			}
			if err == nil {
				t.Fatalf("Parse() error = nil, want error")
			}
			for _, sub := range tt.contains {
				if !strings.Contains(err.Error(), sub) {
					t.Errorf("Parse() error = %q, want substring %q", err, sub)
				}
			}
			if tt.invalid && !errors.Is(err, syncconf.ErrInvalid) {
				t.Errorf("Parse() error = %v, want errors.Is(err, ErrInvalid)", err)
			}
		})
	}
}

func TestSyncConf_Parse_MultiDoc(t *testing.T) {
	doc := minimalValid + "---\nversion: 2\nbogus: 1\n"
	_, err := syncconf.Parse([]byte(doc))
	if err == nil {
		t.Fatal("Parse() error = nil, want multiple YAML documents error")
	}
	if !errors.Is(err, syncconf.ErrInvalid) {
		t.Errorf("Parse() error = %v, want ErrInvalid", err)
	}
	if !strings.Contains(err.Error(), "multiple YAML documents") {
		t.Errorf("Parse() error = %q, want multiple YAML documents", err)
	}
}

func filterDoc(filter string) string {
	return fmt.Sprintf("version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    flows: [hub->store]\n    filter: %q\n", filter)
}

func TestSyncConf_FilterCasts(t *testing.T) {
	valid := []struct {
		name   string
		filter string
	}{
		{name: "cast to int with parens", filter: "(o.row_data->>'store_id')::int = :target"},
		{name: "cast to text", filter: "(o.row_data->>'store_id')::text = 'x'"},
		{name: "cast to integer", filter: "(o.row_data->>'n')::integer = 1"},
		{name: "cast to bigint", filter: "(o.row_data->>'n')::bigint = 1"},
		{name: "cast to numeric", filter: "(o.row_data->>'n')::numeric > 0"},
		{name: "cast to date", filter: "(o.row_data->>'d')::date = current_date"},
		{name: "cast to timestamptz", filter: "(o.row_data->>'t')::timestamptz > current_timestamp"},
		{name: "cast to boolean", filter: "(o.row_data->>'b')::boolean = true"},
		{name: "cast to uuid", filter: "(o.row_data->>'id')::uuid = :target"},
		{name: "CAST AS text", filter: "CAST(o.row_data->>'store_id' AS text) = :target"},
		{name: "CAST AS integer", filter: "CAST(o.row_data->>'store_id' AS integer) = :target"},
	}
	for _, tt := range valid {
		t.Run("accept/"+tt.name, func(t *testing.T) {
			if _, err := syncconf.Parse([]byte(filterDoc(tt.filter))); err != nil {
				t.Errorf("Parse(filter %q) error = %v, want nil", tt.filter, err)
			}
		})
	}
	invalid := []struct {
		name   string
		filter string
	}{
		{name: "AS non-type identifier", filter: "o.row_data->>'a' = :target AS pg_sleep"},
		{name: "CAST AS non-allowlisted type", filter: "CAST(o.row_data->>'a' AS jsonb) = :target"},
		{name: "cast to non-allowlisted type", filter: "(o.row_data->>'a')::regclass = :target"},
		{name: "dollar sign", filter: "o.row_data->>'a' = :target $"},
		{name: "positional parameter", filter: "o.row_data->>'a' = $1"},
		{name: "dollar quoting", filter: "o.row_data->>'a' = $$x$$"},
	}
	for _, tt := range invalid {
		t.Run("reject/"+tt.name, func(t *testing.T) {
			_, err := syncconf.Parse([]byte(filterDoc(tt.filter)))
			if err == nil {
				t.Fatalf("Parse(filter %q) error = nil, want error", tt.filter)
			}
			if !errors.Is(err, syncconf.ErrInvalid) {
				t.Errorf("Parse(filter %q) error = %v, want ErrInvalid", tt.filter, err)
			}
			if !strings.Contains(err.Error(), "routes[0].filter") {
				t.Errorf("Parse(filter %q) error = %q, want routes[0].filter path", tt.filter, err)
			}
		})
	}
}

func TestSyncConf_StoreRouteFilterAgreement(t *testing.T) {
	routeDoc := func(hubFilter, storeFilter string) string {
		return fmt.Sprintf(`version: 1
channels:
  c: {}
tables:
  public.customer:
    channel: c
routes:
  - tables: [public.customer]
    flows: [store->hub]
  - tables: [public.customer]
    flows: [hub->store]
    filter: %q
  - tables: [public.customer]
    flows: [store->store]
    filter: %q
`, hubFilter, storeFilter)
	}
	invalid := []struct {
		name     string
		hub      string
		store    string
		contains []string
	}{
		{
			name:     "hub filtered store unfiltered",
			hub:      "o.row_data->>'store_id' = :target",
			store:    "",
			contains: []string{"public.customer", "store->store", "hub->store", "routes[1].filter", "routes[2].filter"},
		},
		{
			name:     "hub unfiltered store filtered",
			hub:      "",
			store:    "o.row_data->>'store_id' = :target",
			contains: []string{"public.customer", "store->store", "hub->store"},
		},
		{
			name:     "different filters",
			hub:      "o.row_data->>'store_id' = :target",
			store:    "o.row_data->>'region' = :target",
			contains: []string{"public.customer", "store->store", "hub->store"},
		},
		{
			name:     "literal whitespace differs",
			hub:      "o.row_data->>'a' = 'x  y'",
			store:    "o.row_data->>'a' = 'x y'",
			contains: []string{"public.customer", "store->store", "hub->store"},
		},
	}
	for _, tc := range invalid {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			_, err := syncconf.Parse([]byte(routeDoc(tc.hub, tc.store)))
			if err == nil {
				t.Fatal("Parse() error = nil, want mismatched filter error")
			}
			if !errors.Is(err, syncconf.ErrInvalid) {
				t.Errorf("Parse() error = %v, want errors.Is(err, ErrInvalid)", err)
			}
			for _, sub := range tc.contains {
				if !strings.Contains(err.Error(), sub) {
					t.Errorf("Parse() error = %q, want substring %q", err, sub)
				}
			}
		})
	}

	valid := []struct {
		name  string
		hub   string
		store string
	}{
		{name: "both unfiltered"},
		{
			name:  "identical filters",
			hub:   "o.row_data->>'store_id' = :target",
			store: "o.row_data->>'store_id' = :target",
		},
		{
			name:  "whitespace-only formatting difference",
			hub:   "o.row_data->>'store_id' = :target",
			store: "  o.row_data->>'store_id'\t=\n:target  ",
		},
		{
			name:  "operator spacing and keyword case",
			hub:   "o.row_data->>'store_id' = :target AND o.op = 'I'",
			store: "o.row_data->>'store_id'=:target and o.op='I'",
		},
	}
	for _, tc := range valid {
		t.Run("accept/"+tc.name, func(t *testing.T) {
			if _, err := syncconf.Parse([]byte(routeDoc(tc.hub, tc.store))); err != nil {
				t.Errorf("Parse() error = %v, want nil", err)
			}
		})
	}
}

func TestSyncConf_Validate(t *testing.T) {
	tests := []struct {
		name     string
		yaml     string
		contains []string
	}{
		{
			name:     "bad channel name regex",
			yaml:     "version: 1\nchannels:\n  Bad: {}\ntables:\n  public.a:\n    channel: Bad\n",
			contains: []string{"channels[Bad]"},
		},
		{
			name:     "channel name starts with digit",
			yaml:     "version: 1\nchannels:\n  1c: {}\ntables:\n  public.a:\n    channel: 1c\n",
			contains: []string{"channels[1c]"},
		},
		{
			name:     "channel name too long",
			yaml:     "version: 1\nchannels:\n  " + strings.Repeat("a", 32) + ": {}\ntables:\n  public.a:\n    channel: " + strings.Repeat("a", 32) + "\n",
			contains: []string{"channels[" + strings.Repeat("a", 32) + "]"},
		},
		{
			name:     "negative priority",
			yaml:     "version: 1\nchannels:\n  c:\n    priority: -1\ntables:\n  public.a:\n    channel: c\n",
			contains: []string{"channels[c].priority"},
		},
		{
			name:     "max_rows below one",
			yaml:     "version: 1\nchannels:\n  c:\n    max_rows: 0\ntables:\n  public.a:\n    channel: c\n",
			contains: []string{"channels[c].max_rows"},
		},
		{
			name:     "max_bytes below 1024",
			yaml:     "version: 1\nchannels:\n  c:\n    max_bytes: 1023\ntables:\n  public.a:\n    channel: c\n",
			contains: []string{"channels[c].max_bytes"},
		},
		{
			name:     "negative reserved_workers",
			yaml:     "version: 1\nchannels:\n  c:\n    reserved_workers: -1\ntables:\n  public.a:\n    channel: c\n",
			contains: []string{"channels[c].reserved_workers"},
		},
		{
			name:     "table key not schema qualified",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  a:\n    channel: c\n",
			contains: []string{"tables[a]"},
		},
		{
			name:     "table key with three parts is ambiguous",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  a.b.c:\n    channel: c\n",
			contains: []string{"tables[a.b.c]", "exactly one dot"},
		},
		{
			name:     "table key with empty schema",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  .a:\n    channel: c\n",
			contains: []string{"tables[.a]"},
		},
		{
			name:     "table key with empty relation",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  \"public.\":\n    channel: c\n",
			contains: []string{"tables[public.]"},
		},
		{
			name:     "double quote in relation name is ambiguous",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  'public.with\"quote':\n    channel: c\n",
			contains: []string{`tables[public.with"quote]`, "double quote"},
		},
		{
			name:     "double quote in schema name is ambiguous",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  'my\"schema.t':\n    channel: c\n",
			contains: []string{`tables[my"schema.t]`, "double quote"},
		},
		{
			name:     "control character in table key",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  \"public.a\\nb\":\n    channel: c\n",
			contains: []string{"control character"},
		},
		{
			name:     "relation name longer than 63 bytes",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public." + strings.Repeat("a", 64) + ":\n    channel: c\n",
			contains: []string{"63 bytes"},
		},
		{
			name:     "table missing channel",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    capture: row\n",
			contains: []string{"tables[public.a].channel"},
		},
		{
			name:     "table references unknown channel",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: nope\n",
			contains: []string{"tables[public.a].channel"},
		},
		{
			name:     "unsupported capture mode",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\n    capture: fast\n",
			contains: []string{"tables[public.a].capture"},
		},
		{
			name:     "route references unknown table",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.nope]\n    flows: [store->hub]\n",
			contains: []string{"routes[0].tables[0]"},
		},
		{
			name:     "route with no tables",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - flows: [store->hub]\n",
			contains: []string{"routes[0].tables"},
		},
		{
			name:     "route with no flows",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    flows: []\n",
			contains: []string{"routes[0].flows"},
		},
		{
			name:     "invalid flow format",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    flows: [storehub]\n",
			contains: []string{"routes[0].flows[0]"},
		},
		{
			name:     "flow unknown group",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    flows: [foo->hub]\n",
			contains: []string{"routes[0].flows[0]"},
		},
		{
			name:     "hub to hub rejected",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    flows: [hub->hub]\n",
			contains: []string{"routes[0].flows[0]", "hub->hub"},
		},
		{
			name:     "filter semicolon",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    flows: [hub->store]\n    filter: \"o.pk->>'id' = :target; select 1\"\n",
			contains: []string{"routes[0].filter"},
		},
		{
			name:     "filter line comment",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    flows: [hub->store]\n    filter: \"o.pk->>'id' = :target -- x\"\n",
			contains: []string{"routes[0].filter"},
		},
		{
			name:     "filter block comment",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    flows: [hub->store]\n    filter: \"o.pk->>'id' = :target /* x */\"\n",
			contains: []string{"routes[0].filter"},
		},
		{
			name:     "filter disallowed reference",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    flows: [hub->store]\n    filter: \"secret = :target\"\n",
			contains: []string{"routes[0].filter"},
		},
		{
			name:     "filter disallowed parameter",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    flows: [hub->store]\n    filter: \"o.pk->>'id' = :other\"\n",
			contains: []string{"routes[0].filter"},
		},
		{
			name:     "filter on store to hub route",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    flows: [store->hub, hub->store]\n    filter: \"o.op = 'I'\"\n",
			contains: []string{"routes[0].filter"},
		},
		{
			name:     "lww without all three flows",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    flows: [store->hub, hub->store]\n    lww: true\n",
			contains: []string{"routes[0].flows", "lww"},
		},
		{
			name:     "lww on statement capture table",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\n    capture: statement\nroutes:\n  - tables: [public.a]\n    flows: [store->hub, hub->store, store->store]\n    lww: true\n",
			contains: []string{"routes[0]", "lww"},
		},
		{
			name:     "store to store without store to hub",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    flows: [store->store]\n",
			contains: []string{"store->store", "store->hub"},
		},
		{
			name:     "duplicate route pair across routes",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    flows: [store->hub]\n  - tables: [public.a]\n    flows: [store->hub]\n",
			contains: []string{"routes[1].flows", "more than once"},
		},
		{
			name:     "duplicate table within route",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a, public.a]\n    flows: [store->hub]\n",
			contains: []string{"more than once"},
		},
		{
			name:     "duplicate flow within route",
			yaml:     "version: 1\nchannels:\n  c: {}\ntables:\n  public.a:\n    channel: c\nroutes:\n  - tables: [public.a]\n    flows: [store->hub, store->hub]\n",
			contains: []string{"more than once"},
		},
		{
			name:     "all errors joined",
			yaml:     "version: 1\nchannels:\n  c:\n    priority: -1\ntables:\n  public.a:\n    channel: c\n    capture: fast\n",
			contains: []string{"channels[c].priority", "tables[public.a].capture"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, err := syncconf.Parse([]byte(tt.yaml))
			if err == nil {
				t.Fatalf("Parse() = %+v, want error", f)
			}
			if !errors.Is(err, syncconf.ErrInvalid) {
				t.Errorf("Parse() error = %v, want errors.Is(err, ErrInvalid)", err)
			}
			for _, sub := range tt.contains {
				if !strings.Contains(err.Error(), sub) {
					t.Errorf("Parse() error = %q, want substring %q", err, sub)
				}
			}
		})
	}
}

func TestSyncConf_Warnings(t *testing.T) {
	f, err := syncconf.Parse([]byte(`version: 1
channels:
  used: {}
  unused: {}
  also_unused: {}
tables:
  public.a:
    channel: used
routes:
  - tables: [public.a]
    flows: [store->hub]
`))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	warnings := f.Warnings()
	if len(warnings) != 2 {
		t.Fatalf("Warnings() = %q, want 2", warnings)
	}
	if !strings.Contains(warnings[0], "also_unused") || !strings.Contains(warnings[1], "unused") {
		t.Errorf("Warnings() = %q, want sorted unused channels", warnings)
	}

	f2, err := syncconf.Parse([]byte(minimalValid))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if w := f2.Warnings(); len(w) != 0 {
		t.Errorf("Warnings() = %q, want none", w)
	}
}

// TestSyncConf_D028_CanonicalTableNames: table keys are the unquoted catalog
// spelling <schema>.<relname>; reserved words, mixed case, spaces and unicode
// are valid because quoting is applied only when SQL text is built (D-028
// item 5).
func TestSyncConf_D028_CanonicalTableNames(t *testing.T) {
	valid := []string{
		"public.order", "public.user", "app.order", "public.Mixed Case",
		"select.from", "public.T\u00e4ble", "public.a-b", "public.1st", "public.$x",
		"Public.A", "public." + strings.Repeat("a", 63), "public.\u00e4" + strings.Repeat("b", 60),
	}
	for _, name := range valid {
		t.Run("valid "+name, func(t *testing.T) {
			if err := syncconf.ValidateTableName(name); err != nil {
				t.Fatalf("ValidateTableName(%q) = %v, want nil", name, err)
			}
			y := "version: 1\nchannels:\n  c: {}\ntables:\n  \"" + name + "\":\n    channel: c\nroutes:\n  - tables: [\"" + name + "\"]\n    flows: [store->hub]\n"
			f, err := syncconf.Parse([]byte(y))
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			d := f.Normalize()
			if len(d.Tables) != 1 || d.Tables[0].Table != name {
				t.Fatalf("Normalize tables = %+v, want key %q unchanged", d.Tables, name)
			}
			if len(d.Routes) != 1 || d.Routes[0].Table != name {
				t.Fatalf("Normalize routes = %+v, want table %q unchanged", d.Routes, name)
			}
		})
	}
	invalid := []string{"", "order", "a.b.c", ".a", "a.", "public.with\"quote", "my\"schema.t", "public.a\nb", "public.a\x00b", "public.\xff"}
	for _, name := range invalid {
		t.Run(fmt.Sprintf("invalid %q", name), func(t *testing.T) {
			err := syncconf.ValidateTableName(name)
			if !errors.Is(err, syncconf.ErrInvalid) {
				t.Fatalf("ValidateTableName(%q) = %v, want ErrInvalid", name, err)
			}
		})
	}
}

func TestSyncConf_OwnerKey(t *testing.T) {
	const doc = `version: 1
channels:
  c: {}
tables:
  public.a:
    channel: c
    owner_key: store_id
routes:
  - tables: [public.a]
    flows: [store->hub]
`
	f, err := syncconf.Parse([]byte(doc))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	d := f.Normalize()
	if len(d.Tables) != 1 || d.Tables[0].OwnerKey != "store_id" {
		t.Fatalf("Normalize tables = %+v, want owner_key store_id", d.Tables)
	}
	row := syncconf.TableRow{Table: "public.a", Channel: "c", Capture: "row"}
	ch := syncconf.Diff(syncconf.Desired{Tables: []syncconf.TableRow{row}}, d)
	foundOwner := false
	for _, c := range ch {
		if c.Object == "table" && c.Field == "owner_key" {
			foundOwner = true
			if c.Old != "" || c.New != "store_id" || c.Risk != syncconf.RiskConfirm {
				t.Fatalf("Diff owner_key = %+v, want confirm modify owner_key", c)
			}
		}
	}
	if !foundOwner {
		t.Fatalf("Diff owner_key missing: %+v", ch)
	}
	if d.Hash() == (syncconf.Desired{Tables: []syncconf.TableRow{row}, Channels: d.Channels, Routes: d.Routes}).Hash() {
		t.Fatal("owner_key did not change Desired.Hash")
	}
	badDoc := strings.Replace(doc, "owner_key: store_id", "owner_key: \""+strings.Repeat("x", 64)+"\"", 1)
	if _, err := syncconf.Parse([]byte(badDoc)); !errors.Is(err, syncconf.ErrInvalid) {
		t.Errorf("Parse(overlong owner_key) err = %v, want ErrInvalid", err)
	}
}
