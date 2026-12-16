package syncconf_test

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"hubsync/internal/syncconf"
)

func formatRoutes(rows []syncconf.RouteRow) string {
	var b strings.Builder
	for _, r := range rows {
		fmt.Fprintf(&b, "%s\t%s\t%s\t%s\t%t\t%t\n", r.Table, r.FromGroup, r.ToGroup, r.Filter, r.LWW, r.Enabled)
	}
	return b.String()
}

func mustParseFile(t *testing.T, path string) *syncconf.File {
	t.Helper()
	doc, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	f, err := syncconf.Parse(doc)
	if err != nil {
		t.Fatalf("Parse(%s) error = %v", path, err)
	}
	return f
}

func TestSyncConf_Expand_Golden(t *testing.T) {
	f := mustParseFile(t, "testdata/expand.yaml")
	got := formatRoutes(f.Expand())
	want, err := os.ReadFile("testdata/expand.golden")
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if got != string(want) {
		t.Errorf("Expand() mismatch\ngot:\n%s\nwant:\n%s", got, want)
	}
}

func TestSyncConf_Expand_Unique(t *testing.T) {
	tests := []struct {
		name string
		yaml string
	}{
		{
			name: "same pair in two routes",
			yaml: `version: 1
channels:
  c: {}
tables:
  public.a:
    channel: c
routes:
  - tables: [public.a]
    flows: [hub->store]
  - tables: [public.a]
    flows: [hub->store]
`,
		},
		{
			name: "same pair via overlapping table and flow lists",
			yaml: `version: 1
channels:
  c: {}
tables:
  public.a:
    channel: c
  public.b:
    channel: c
routes:
  - tables: [public.a, public.b]
    flows: [store->hub]
  - tables: [public.a]
    flows: [store->hub, hub->store]
`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := syncconf.Parse([]byte(tt.yaml))
			if err == nil {
				t.Fatal("Parse() error = nil, want duplicate route error")
			}
			if !errors.Is(err, syncconf.ErrInvalid) {
				t.Errorf("Parse() error = %v, want ErrInvalid", err)
			}
			if !strings.Contains(err.Error(), "UNIQUE") && !strings.Contains(err.Error(), "more than once") {
				t.Errorf("Parse() error = %q, want unique route pair error", err)
			}
		})
	}
}

func TestSyncConf_DeployFile(t *testing.T) {
	f := mustParseFile(t, "../../deploy/sync.yaml")
	if w := f.Warnings(); len(w) != 0 {
		t.Errorf("deploy/sync.yaml warnings = %q, want none", w)
	}

	d := f.Normalize()
	if len(d.Channels) != 4 {
		t.Fatalf("deploy channels = %d, want 4", len(d.Channels))
	}
	wantChannels := []syncconf.ChannelRow{
		{Channel: "catalog", Priority: 10, MaxRows: 20000, MaxBytes: 33554432, ReservedWorkers: 2, Enabled: true},
		{Channel: "shared", Priority: 30, MaxRows: 20000, MaxBytes: 33554432, ReservedWorkers: 1, Enabled: true},
		{Channel: "stocktake", Priority: 90, MaxRows: 50000, MaxBytes: 33554432, ReservedWorkers: 0, Enabled: true},
		{Channel: "trading", Priority: 20, MaxRows: 20000, MaxBytes: 33554432, ReservedWorkers: 8, Enabled: true},
	}
	for i, want := range wantChannels {
		if d.Channels[i] != want {
			t.Errorf("channel[%d] = %+v, want %+v", i, d.Channels[i], want)
		}
	}
	for _, c := range d.Channels {
		if c.Channel == "stocktake" && c.MaxRows != 50000 {
			t.Errorf("stocktake channel max_rows = %d, want 50000", c.MaxRows)
		}
	}

	wantCapture := map[string]string{
		"public.product":          "row",
		"public.price":            "row",
		"public.sale":             "row",
		"public.sale_line":        "row",
		"public.payment":          "row",
		"public.stock_movement":   "row",
		"public.customer":         "row",
		"public.stocktake":        "row",
		"public.stocktake_line":   "statement",
		"public.stock_adjustment": "statement",
	}
	if len(d.Tables) != len(wantCapture) {
		t.Fatalf("deploy tables = %d, want %d", len(d.Tables), len(wantCapture))
	}
	for _, tbl := range d.Tables {
		if tbl.Capture != wantCapture[tbl.Table] {
			t.Errorf("table %s capture = %q, want %q", tbl.Table, tbl.Capture, wantCapture[tbl.Table])
		}
	}

	got := formatRoutes(f.Expand())
	want, err := os.ReadFile("testdata/deploy.golden")
	if err != nil {
		t.Fatalf("read deploy golden: %v", err)
	}
	if got != string(want) {
		t.Errorf("deploy/sync.yaml expand mismatch\ngot:\n%s\nwant:\n%s", got, want)
	}
}
