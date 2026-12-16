package admin

import (
	"strings"
	"testing"

	"hubsync/internal/syncconf"
)

func dxRow(name string, pk ...string) discoverRow {
	return discoverRow{Name: name, Kind: "r", Persistence: "p", PKCols: pk}
}

func TestDX2_BuildDiscover_Eligibility(t *testing.T) {
	cases := []struct {
		name       string
		mutate     func(*discoverRow)
		wantReason string
	}{
		{"ok", func(*discoverRow) {}, ""},
		{"no pk", func(r *discoverRow) { r.PKCols = nil }, "no primary key"},
		{"partitioned parent", func(r *discoverRow) { r.Kind = "p"; r.Partitions = 3 }, "partitioned table (3 partitions)"},
		{"unlogged", func(r *discoverRow) { r.Persistence = "u" }, "unlogged table"},
		{"inherits", func(r *discoverRow) { r.Inherits = true }, "inherits from another table"},
		{"inheritance parent", func(r *discoverRow) { r.HasChildren = true }, "has inheritance children"},
		{"identity always", func(r *discoverRow) { r.IdentityAlways = []string{"id"} }, "GENERATED ALWAYS AS IDENTITY column id"},
		{"upper case name", func(r *discoverRow) { r.Name = "Orders" }, "name is not a lower-case identifier"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			row := dxRow("orders", "id")
			tc.mutate(&row)
			res := buildDiscover("public", []discoverRow{row}, nil, 86400)
			if len(res.Tables) != 1 {
				t.Fatalf("tables = %d, want 1", len(res.Tables))
			}
			tb := res.Tables[0]
			if tc.wantReason == "" {
				if !tb.Eligible || len(tb.Reasons) != 0 {
					t.Fatalf("eligible = %v reasons = %v, want eligible", tb.Eligible, tb.Reasons)
				}
				return
			}
			if tb.Eligible {
				t.Fatalf("table is eligible, want ineligible (%s)", tc.wantReason)
			}
			if strings.Join(tb.Reasons, "; ") != tc.wantReason {
				t.Fatalf("reasons = %q, want %q", tb.Reasons, tc.wantReason)
			}
			if tb.Channel != "" {
				t.Fatalf("ineligible table got channel %q", tb.Channel)
			}
		})
	}
}

func TestDX2_BuildDiscover_ChannelsFromForeignKeys(t *testing.T) {
	rows := []discoverRow{
		dxRow("sale", "id"), dxRow("sale_line", "id"), dxRow("payment", "id"),
		dxRow("product", "id"), dxRow("price", "id"),
		dxRow("country", "code"), dxRow("tag", "id"),
		dxRow("loose_no_pk"),
	}
	rows[7].PKCols = nil
	fks := []discoverFK{
		{Child: "sale_line", Parent: "sale"},
		{Child: "payment", Parent: "sale"},
		{Child: "sale_line", Parent: "product"}, // joins the two components
		{Child: "price", Parent: "product"},
		{Child: "sale", Parent: "sale"}, // self reference does not connect anything
		{Child: "sale", Parent: "loose_no_pk"},
	}
	res := buildDiscover("public", rows, fks, 86400)
	byName := map[string]DiscoverTable{}
	for _, tb := range res.Tables {
		byName[tb.Name] = tb
	}
	ch := byName["public.sale"].Channel
	if ch == "" {
		t.Fatal("sale has no channel")
	}
	for _, n := range []string{"public.sale_line", "public.payment", "public.product", "public.price"} {
		if byName[n].Channel != ch {
			t.Errorf("%s channel = %q, want %q (FK-connected)", n, byName[n].Channel, ch)
		}
	}
	if byName["public.country"].Channel != "general" || byName["public.tag"].Channel != "general" {
		t.Errorf("singletons = %q, %q, want general", byName["public.country"].Channel, byName["public.tag"].Channel)
	}
	if ch == "general" {
		t.Errorf("connected component must not use the singleton channel name")
	}
	// the root is the most referenced table: sale (2 refs) and product (2 refs); alphabetical tie goes to product
	if ch != "product" {
		t.Errorf("component channel = %q, want product (most referenced, alphabetical tie)", ch)
	}
	found := false
	for _, n := range byName["public.sale"].Notes {
		if strings.Contains(n, "public.loose_no_pk") && strings.Contains(n, "not replicable") {
			found = true
		}
	}
	if !found {
		t.Errorf("sale notes = %q, want a note about the FK to the ineligible table", byName["public.sale"].Notes)
	}
	if len(res.Channels) != 2 {
		t.Errorf("channels = %+v, want 2", res.Channels)
	}
}

func TestDX2_BuildDiscover_ChannelNameSanitised(t *testing.T) {
	rows := []discoverRow{dxRow("2fa_code", "id"), dxRow("2fa_attempt", "id")}
	fks := []discoverFK{{Child: "2fa_attempt", Parent: "2fa_code"}}
	// digits-first names are not lower-case identifiers for sync.yaml tables
	res := buildDiscover("public", rows, fks, 86400)
	for _, tb := range res.Tables {
		if !tb.Eligible {
			continue
		}
		t.Fatalf("table %s eligible, want ineligible because its name starts with a digit", tb.Name)
	}
	if got := channelName("Order-Items!"); got != "order_items_" {
		t.Errorf("channelName = %q, want order_items_", got)
	}
	if got := channelName("9lives"); got != "c_9lives" {
		t.Errorf("channelName = %q, want c_9lives", got)
	}
	if got := channelName(strings.Repeat("a", 40)); len(got) != 31 {
		t.Errorf("channelName length = %d, want 31", len(got))
	}
}

func TestDX2_BuildDiscover_StatementCandidateIsOnlyAComment(t *testing.T) {
	rows := []discoverRow{dxRow("stocktake_line", "id"), dxRow("product", "id")}
	rows[0].Inserts, rows[0].Updates = 400000, 100000 // 500k in a day
	rows[1].Inserts, rows[1].Updates = 10, 5
	res := buildDiscover("public", rows, nil, 86400)
	var st, pr DiscoverTable
	for _, tb := range res.Tables {
		switch tb.Name {
		case "public.stocktake_line":
			st = tb
		case "public.product":
			pr = tb
		}
	}
	if !st.StatementCandidate || st.WritesPerDay != 500000 {
		t.Errorf("stocktake_line candidate=%v writes/day=%d", st.StatementCandidate, st.WritesPerDay)
	}
	if pr.StatementCandidate {
		t.Errorf("product must not be a statement candidate")
	}
	y := res.YAML()
	if !strings.Contains(y, "# statement candidate") {
		t.Errorf("yaml has no statement candidate comment:\n%s", y)
	}
	f, err := syncconf.Parse([]byte(y))
	if err != nil {
		t.Fatalf("Parse skeleton: %v\n%s", err, y)
	}
	for name, ts := range f.Tables {
		if ts.Capture != "row" {
			t.Errorf("%s capture = %q, want row (statement is only a comment)", name, ts.Capture)
		}
	}
	// a two day window halves the rate
	res = buildDiscover("public", rows, nil, 2*86400)
	for _, tb := range res.Tables {
		if tb.Name == "public.stocktake_line" && tb.WritesPerDay != 250000 {
			t.Errorf("writes/day over 2 days = %d, want 250000", tb.WritesPerDay)
		}
	}
}

func TestDX2_DiscoverYAML_SkeletonParsesAndRoutesAreTODO(t *testing.T) {
	rows := []discoverRow{dxRow("sale", "id"), dxRow("sale_line", "id"), dxRow("audit", "id"), dxRow("bad")}
	rows[3].PKCols = nil
	rows[2].Persistence = "u"
	fks := []discoverFK{{Child: "sale_line", Parent: "sale"}}
	res := buildDiscover("public", rows, fks, 86400)
	y := res.YAML()
	f, err := syncconf.Parse([]byte(y))
	if err != nil {
		t.Fatalf("Parse skeleton: %v\n%s", err, y)
	}
	if len(f.Routes) != 0 {
		t.Fatalf("routes = %d, want none (TODO comments only)", len(f.Routes))
	}
	if len(f.Tables) != 2 {
		t.Fatalf("tables = %v, want sale and sale_line only", f.Tables)
	}
	for _, want := range []string{
		"# TODO: choose the direction of every table",
		"# - tables: [public.sale, public.sale_line]",
		"#   flows: [TODO]",
		"# Not replicated:",
		"#   public.audit: unlogged table",
		"#   public.bad: no primary key",
	} {
		if !strings.Contains(y, want) {
			t.Errorf("yaml missing %q:\n%s", want, y)
		}
	}
	// an unedited block must not be valid: uncommenting TODO flows is rejected
	uncommented := strings.ReplaceAll(strings.ReplaceAll(y, "\n# routes:", "\nroutes:"), "\n# - tables", "\n- tables")
	uncommented = strings.ReplaceAll(uncommented, "\n#   flows:", "\n  flows:")
	if _, err := syncconf.Parse([]byte(uncommented)); err == nil {
		t.Errorf("the routes TODO block parsed without being edited:\n%s", uncommented)
	}
	// filling the routes programmatically makes it a valid file
	f.Routes = []syncconf.RouteSpec{{
		Tables: []string{"public.sale", "public.sale_line"},
		Flows:  []syncconf.Flow{"store->hub"},
	}}
	if err := f.Validate(); err != nil {
		t.Fatalf("Validate after routes: %v", err)
	}
	if again := res.YAML(); again != y {
		t.Errorf("YAML is not deterministic")
	}
}

func TestDX2_DiscoverYAML_EmptySchema(t *testing.T) {
	res := buildDiscover("public", nil, nil, 86400)
	y := res.YAML()
	if _, err := syncconf.Parse([]byte(y)); err != nil {
		t.Fatalf("Parse empty skeleton: %v\n%s", err, y)
	}
	if !strings.Contains(y, "no tables found in schema public") {
		t.Errorf("empty yaml should say so:\n%s", y)
	}
}
