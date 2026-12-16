package route_test

import (
	"math/rand"
	"strings"
	"testing"

	"hubsync/internal/route"
)

func TestTROUTE_BuildPredicate_Golden(t *testing.T) {
	tests := []struct {
		name          string
		rules         []route.Rule
		channelTables []string
		targetGroup   string
		wantSQL       string
		wantNargs     int
	}{
		{
			name: "single table no filter",
			rules: []route.Rule{
				{Table: "public.product", FromGroup: "hub", ToGroup: "store"},
			},
			channelTables: []string{"public.product"},
			targetGroup:   "store",
			wantSQL:       "AND o.origin <> $4 AND ((o.table_name = 'public.product' AND og.node_group = 'hub'))",
			wantNargs:     1,
		},
		{
			name: "two tables one with filter sorted by table",
			rules: []route.Rule{
				{Table: "public.product", FromGroup: "hub", ToGroup: "store"},
				{Table: "public.price", FromGroup: "hub", ToGroup: "store", Filter: "o.row_data->>'store_id' = :target"},
			},
			channelTables: []string{"public.product", "public.price"},
			targetGroup:   "store",
			wantSQL: "AND o.origin <> $4 AND (" +
				"(o.table_name = 'public.price' AND og.node_group = 'hub' AND (o.row_data->>'store_id' = $4))" +
				" OR (o.table_name = 'public.product' AND og.node_group = 'hub'))",
			wantNargs: 1,
		},
		{
			name: "no matching rule",
			rules: []route.Rule{
				{Table: "public.product", FromGroup: "hub", ToGroup: "store"},
				{Table: "public.price", FromGroup: "hub", ToGroup: "store"},
			},
			channelTables: []string{"public.product"},
			targetGroup:   "hub",
			wantSQL:       "AND false",
			wantNargs:     0,
		},
		{
			name: "table not in channel",
			rules: []route.Rule{
				{Table: "public.product", FromGroup: "hub", ToGroup: "store"},
			},
			channelTables: []string{"public.price"},
			targetGroup:   "store",
			wantSQL:       "AND false",
			wantNargs:     0,
		},
		{
			name: "cast kept and quoted target literal untouched",
			rules: []route.Rule{
				{
					Table:     "public.price",
					FromGroup: "hub",
					ToGroup:   "store",
					Filter:    `(o.row_data->>'store_id')::text = :target::text AND o.row_data->>'note' = ':target'`,
				},
			},
			channelTables: []string{"public.price"},
			targetGroup:   "store",
			wantSQL: "AND o.origin <> $4 AND ((o.table_name = 'public.price' AND og.node_group = 'hub'" +
				` AND ((o.row_data->>'store_id')::text = $4::text AND o.row_data->>'note' = ':target'))` + ")",
			wantNargs: 1,
		},
		{
			name: "table name with quote is escaped",
			rules: []route.Rule{
				{Table: "public.we'ird", FromGroup: "hub", ToGroup: "store"},
			},
			channelTables: []string{"public.we'ird"},
			targetGroup:   "store",
			wantSQL:       "AND o.origin <> $4 AND ((o.table_name = 'public.we''ird' AND og.node_group = 'hub'))",
			wantNargs:     1,
		},
		{
			name: "group with quote is escaped",
			rules: []route.Rule{
				{Table: "public.product", FromGroup: "st'ore", ToGroup: "store"},
			},
			channelTables: []string{"public.product"},
			targetGroup:   "store",
			wantSQL:       "AND o.origin <> $4 AND ((o.table_name = 'public.product' AND og.node_group = 'st''ore'))",
			wantNargs:     1,
		},
		{
			name: "same table multiple from groups sorted deterministically",
			rules: []route.Rule{
				{Table: "public.customer", FromGroup: "store", ToGroup: "store"},
				{Table: "public.customer", FromGroup: "hub", ToGroup: "store"},
			},
			channelTables: []string{"public.customer"},
			targetGroup:   "store",
			wantSQL: "AND o.origin <> $4 AND (" +
				"(o.table_name = 'public.customer' AND og.node_group = 'hub')" +
				" OR (o.table_name = 'public.customer' AND og.node_group = 'store'))",
			wantNargs: 1,
		},
		{
			name: "disabled/non-target rules ignored",
			rules: []route.Rule{
				{Table: "public.product", FromGroup: "hub", ToGroup: "store"},
				{Table: "public.product", FromGroup: "store", ToGroup: "hub"},
				{Table: "public.price", FromGroup: "hub", ToGroup: "store"},
			},
			channelTables: []string{"public.product", "public.price"},
			targetGroup:   "hub",
			wantSQL:       "AND o.origin <> $4 AND ((o.table_name = 'public.product' AND og.node_group = 'store'))",
			wantNargs:     1,
		},
		{
			name: "whitespace filter treated as no filter",
			rules: []route.Rule{
				{Table: "public.product", FromGroup: "hub", ToGroup: "store", Filter: "   \t"},
			},
			channelTables: []string{"public.product"},
			targetGroup:   "store",
			wantSQL:       "AND o.origin <> $4 AND ((o.table_name = 'public.product' AND og.node_group = 'hub'))",
			wantNargs:     1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotSQL, gotNargs, err := route.BuildPredicate(tc.rules, tc.channelTables, tc.targetGroup)
			if err != nil {
				t.Fatalf("BuildPredicate: %v", err)
			}
			if gotSQL != tc.wantSQL {
				t.Fatalf("SQL mismatch:\n got: %s\nwant: %s", gotSQL, tc.wantSQL)
			}
			if gotNargs != tc.wantNargs {
				t.Fatalf("nargs = %d, want %d", gotNargs, tc.wantNargs)
			}
		})
	}
}

func TestTROUTE_BuildPredicate_RejectsMaliciousFilters(t *testing.T) {
	bad := []struct {
		name   string
		filter string
	}{
		{"semicolon injection", `1=1); DROP TABLE x; --`},
		{"dollar parameter", `o.row_data->>'x' = $1`},
		{"block comment", `o.row_data->>'x' = 'a' /* hi */`},
		{"line comment", `o.row_data->>'x' = 'a' -- hi`},
		{"raw keyword", `o.row_data->>'x' = 'a' OR true; DELETE FROM public.product`},
		{"unknown parameter", `o.row_data->>'x' = :other`},
		{"unknown column", `o.row_data->>'x' = other.column`},
		{"quoted identifier", `"lower"(o.op) = 'I'`},
		{"cast not allowlisted", `o.row_data->>'x'::regclass = :target`},
		{"empty literal", `o.row_data->>'x' = 'unterminated`},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			rules := []route.Rule{{
				Table:     "public.price",
				FromGroup: "hub",
				ToGroup:   "store",
				Filter:    tc.filter,
			}}
			if _, _, err := route.BuildPredicate(rules, []string{"public.price"}, "store"); err == nil {
				t.Fatalf("BuildPredicate accepted malicious filter %q", tc.filter)
			}
		})
	}
}

func TestTROUTE_BuildPredicate_DeterministicProperty(t *testing.T) {
	rng := rand.New(rand.NewSource(20261216))
	tables := []string{"public.product", "public.price", "public.customer", "public.stock"}
	filters := []string{
		"",
		"o.row_data->>'store_id' = :target",
		"o.op = 'D'",
		"(o.row_data->>'store_id')::text = :target::text",
	}
	groups := []string{"hub", "store"}

	for iter := 0; iter < 200; iter++ {
		n := rng.Intn(8)
		rules := make([]route.Rule, n)
		for i := range rules {
			rules[i] = route.Rule{
				Table:     tables[rng.Intn(len(tables))],
				FromGroup: groups[rng.Intn(len(groups))],
				ToGroup:   groups[rng.Intn(len(groups))],
				Filter:    filters[rng.Intn(len(filters))],
				LWW:       rng.Intn(2) == 0,
			}
		}
		var channelTables []string
		for _, tbl := range tables {
			if rng.Intn(2) == 0 {
				channelTables = append(channelTables, tbl)
			}
		}
		target := groups[rng.Intn(len(groups))]

		baseSQL, baseN, err := route.BuildPredicate(rules, channelTables, target)
		if err != nil {
			t.Fatalf("iter %d: BuildPredicate: %v", iter, err)
		}

		// Shuffle both inputs: output must not depend on input order.
		rules2 := append([]route.Rule(nil), rules...)
		rng.Shuffle(len(rules2), func(i, j int) { rules2[i], rules2[j] = rules2[j], rules2[i] })
		tables2 := append([]string(nil), channelTables...)
		rng.Shuffle(len(tables2), func(i, j int) { tables2[i], tables2[j] = tables2[j], tables2[i] })

		gotSQL, gotN, err := route.BuildPredicate(rules2, tables2, target)
		if err != nil {
			t.Fatalf("iter %d: shuffled BuildPredicate: %v", iter, err)
		}
		if gotSQL != baseSQL || gotN != baseN {
			t.Fatalf("iter %d: output depends on input order:\nbase: %s (%d)\ngot:  %s (%d)",
				iter, baseSQL, baseN, gotSQL, gotN)
		}
		if baseN != 0 && baseN != 1 {
			t.Fatalf("iter %d: nargs = %d, want 0 or 1", iter, baseN)
		}
		if baseN == 0 && baseSQL != "AND false" {
			t.Fatalf("iter %d: nargs=0 SQL = %q, want AND false", iter, baseSQL)
		}
		if baseN == 1 && !strings.Contains(baseSQL, "$4") {
			t.Fatalf("iter %d: nargs=1 SQL missing $4: %s", iter, baseSQL)
		}
	}
}
