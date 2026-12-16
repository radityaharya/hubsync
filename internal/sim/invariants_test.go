package sim

import (
	"context"
	"strings"
	"testing"
)

func TestSim_InvariantNilPools(t *testing.T) {
	ctx := context.Background()
	worlds := []*World{
		nil,
		NewWorld(Config{Seed: 1}),
		{Hub: &Node{ID: "hub", Group: "hub"}, Spokes: []*Node{{ID: "store-001", Group: "store"}}},
	}
	for _, inv := range Invariants() {
		for i, w := range worlds {
			vs, err := inv.Check(ctx, w)
			if err != nil {
				t.Fatalf("%s world %d: %v", inv.Name(), i, err)
			}
			if len(vs) != 0 {
				t.Fatalf("%s world %d: violations on nil pools: %v", inv.Name(), i, vs)
			}
		}
	}
}

func TestSim_ViolationDetailRedaction(t *testing.T) {
	const (
		key        = `{"product_id": 7}`
		md5Want    = "md5-secret-row-value-want-0001"
		md5Got     = "md5-secret-row-value-got-0002"
		table      = "public.product"
		node       = "store-001"
		invariants = "I2_hub_rows_on_spokes"
	)
	cases := []struct {
		name       string
		want       []keyRow
		got        []keyRow
		wantReason string
		wantNil    bool
	}{
		{
			name:       "value differs",
			want:       []keyRow{{PK: key, MD5: md5Want}},
			got:        []keyRow{{PK: key, MD5: md5Got}},
			wantReason: "differs on " + node,
		},
		{
			name:       "missing on node",
			want:       []keyRow{{PK: key, MD5: md5Want}},
			got:        nil,
			wantReason: "missing on " + node,
		},
		{
			name:       "unexpected on node",
			want:       nil,
			got:        []keyRow{{PK: key, MD5: md5Got}},
			wantReason: "unexpected on " + node,
		},
		{
			name:       "identical",
			want:       []keyRow{{PK: key, MD5: md5Want}},
			got:        []keyRow{{PK: key, MD5: md5Want}},
			wantNil:    true,
			wantReason: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v, err := firstEqualViolation(invariants, table, node, newSliceKeyIter(tc.want), newSliceKeyIter(tc.got))
			if err != nil {
				t.Fatalf("firstEqualViolation: %v", err)
			}
			if tc.wantNil {
				if v != nil {
					t.Fatalf("unexpected violation: %+v", *v)
				}
				return
			}
			if v == nil {
				t.Fatal("want a violation, got nil")
			}
			if v.Invariant != invariants {
				t.Errorf("invariant = %q, want %q", v.Invariant, invariants)
			}
			if !strings.Contains(v.Detail, "table="+table) {
				t.Errorf("detail %q does not name table %s", v.Detail, table)
			}
			if !strings.Contains(v.Detail, "key="+key) {
				t.Errorf("detail %q does not name key %s", v.Detail, key)
			}
			if !strings.Contains(v.Detail, tc.wantReason) {
				t.Errorf("detail %q does not contain reason %q", v.Detail, tc.wantReason)
			}
			for _, secret := range []string{md5Want, md5Got, "secret-row-value"} {
				if strings.Contains(v.Detail, secret) {
					t.Errorf("detail %q leaks row content %q", v.Detail, secret)
				}
			}
		})
	}
}

func TestSim_SubsetViolationDetailRedaction(t *testing.T) {
	const key = `{"site_id": "store-001", "sale_id": 5}`
	const md5Want = "md5-secret-row-value-sub-0001"
	const md5Got = "md5-secret-row-value-sub-0002"
	const table = "public.sale"

	cases := []struct {
		name       string
		sub        []keyRow
		sup        []keyRow
		wantReason string
	}{
		{
			name:       "missing on hub",
			sub:        []keyRow{{PK: key, MD5: md5Want}},
			sup:        nil,
			wantReason: "missing on hub",
		},
		{
			name:       "differs on hub",
			sub:        []keyRow{{PK: key, MD5: md5Want}},
			sup:        []keyRow{{PK: key, MD5: md5Got}},
			wantReason: "differs on hub",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v, err := firstSubsetViolation("I1_spoke_rows_on_hub", table, newSliceKeyIter(tc.sub), newSliceKeyIter(tc.sup))
			if err != nil {
				t.Fatalf("firstSubsetViolation: %v", err)
			}
			if v == nil {
				t.Fatal("want a violation, got nil")
			}
			if !strings.Contains(v.Detail, "table="+table) || !strings.Contains(v.Detail, "key="+key) {
				t.Errorf("detail %q must name table and key", v.Detail)
			}
			if !strings.Contains(v.Detail, tc.wantReason) {
				t.Errorf("detail %q missing reason %q", v.Detail, tc.wantReason)
			}
			for _, secret := range []string{md5Want, md5Got, "secret-row-value"} {
				if strings.Contains(v.Detail, secret) {
					t.Errorf("detail %q leaks row content %q", v.Detail, secret)
				}
			}
		})
	}

	t.Run("extra rows on hub are not a subset violation", func(t *testing.T) {
		sub := newSliceKeyIter([]keyRow{{PK: `{"sale_id": 1}`, MD5: md5Want}})
		sup := newSliceKeyIter([]keyRow{
			{PK: `{"sale_id": 0}`, MD5: md5Got},
			{PK: `{"sale_id": 1}`, MD5: md5Want},
			{PK: `{"sale_id": 2}`, MD5: md5Got},
		})
		v, err := firstSubsetViolation("I1_spoke_rows_on_hub", table, sub, sup)
		if err != nil {
			t.Fatalf("firstSubsetViolation: %v", err)
		}
		if v != nil {
			t.Fatalf("unexpected violation: %+v", *v)
		}
	})
}
