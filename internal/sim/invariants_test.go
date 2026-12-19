package sim

import (
	"context"
	"strings"
	"testing"
	"time"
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

func TestSim_LWWDecisionIndependent(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	parse := func(t *testing.T, raw string) lwwVersion {
		t.Helper()
		v, err := parseLWWVersion([]byte(raw))
		if err != nil {
			t.Fatalf("parseLWWVersion(%s): %v", raw, err)
		}
		return v
	}
	cases := []struct {
		name     string
		localRow string
		incoming string
		want     string
	}{
		{
			name:     "incoming newer timestamp wins",
			localRow: `{"updated_at":"2026-01-01T00:00:00Z","updated_by":"z"}`,
			incoming: `{"updated_at":"2026-01-01T00:00:01Z","updated_by":"a"}`,
			want:     "incoming_won",
		},
		{
			name:     "local newer timestamp wins",
			localRow: `{"updated_at":"2026-01-01T00:00:02.000001+00:00","updated_by":"a"}`,
			incoming: `{"updated_at":"2026-01-01T00:00:02+00:00","updated_by":"z"}`,
			want:     "local_won",
		},
		{
			name:     "uppercase B loses to lowercase a in C collation",
			localRow: `{"updated_at":"2026-01-01T00:00:00Z","updated_by":"a"}`,
			incoming: `{"updated_at":"2026-01-01T00:00:00Z","updated_by":"B"}`,
			want:     "local_won",
		},
		{
			name:     "non-ASCII sorts by unsigned bytes",
			localRow: `{"updated_at":"2026-01-01T00:00:00Z","updated_by":"z"}`,
			incoming: `{"updated_at":"2026-01-01T00:00:00Z","updated_by":"é"}`,
			want:     "incoming_won",
		},
		{
			name:     "exact tie keeps local",
			localRow: `{"updated_at":"2026-01-01T00:00:00Z","updated_by":"x"}`,
			incoming: `{"updated_at":"2026-01-01T00:00:00Z","updated_by":"x"}`,
			want:     "local_won",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			local := parse(t, tc.localRow)
			incoming := parse(t, tc.incoming)
			if got := lwwDecision(local, incoming); got != tc.want {
				t.Fatalf("lwwDecision = %q, want %q", got, tc.want)
			}
			// Also check the timestamp parser handles the base value.
			if local.updatedAt.IsZero() {
				t.Fatal("parsed timestamp is zero")
			}
		})
	}
	if _, err := time.Parse(time.RFC3339Nano, base.Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if !lwwVersionAtLeast(lwwVersion{updatedAt: base.Add(time.Second), updatedBy: "a"},
		lwwVersion{updatedAt: base, updatedBy: "z"}) {
		t.Fatal("a newer timestamp must carry the incoming version")
	}
	if lwwVersionAtLeast(lwwVersion{updatedAt: base, updatedBy: "a"},
		lwwVersion{updatedAt: base, updatedBy: "z"}) {
		t.Fatal("an older pair must not carry the incoming version")
	}
}

func TestSim_I4I6ViolationRedaction(t *testing.T) {
	const secret = "secret-row-content-value-123"
	i4 := i4Violation("store-001", "hub", "trading", "batch-1", "batch-0")
	for _, want := range []string{
		"node=store-001", "peer=hub", "channel=trading", "batch=batch-1", "prev_batch=batch-0",
	} {
		if !strings.Contains(i4.Detail, want) {
			t.Errorf("I4 detail %q missing %q", i4.Detail, want)
		}
	}
	if strings.Contains(i4.Detail, secret) {
		t.Errorf("I4 detail leaked row content: %s", i4.Detail)
	}
	i6 := i6Violation("store-001", "public.customer", `{"customer_id": 7}`, "local_won")
	for _, want := range []string{
		"node=store-001", "table=public.customer", `key={"customer_id": 7}`, "decision=local_won",
	} {
		if !strings.Contains(i6.Detail, want) {
			t.Errorf("I6 detail %q missing %q", i6.Detail, want)
		}
	}
	if strings.Contains(i6.Detail, secret) {
		t.Errorf("I6 detail leaked row content: %s", i6.Detail)
	}
}

func TestSim_SourceClauseIncludesPK(t *testing.T) {
	pkCols := []string{"site_id", "sale_id"}
	wantPK := `jsonb_build_object('site_id', t."site_id", 'sale_id', t."sale_id") AS pk`
	filter := `o.pk->>'site_id' = :target`

	for _, tc := range []struct {
		name  string
		build func([]string, string) (string, error)
	}{
		{"digest", func(pk []string, f string) (string, error) {
			return buildDigestSQL("public.sale", pk, f, "store-001")
		}},
		{"key", func(pk []string, f string) (string, error) {
			return buildKeySQL("public.sale", pk, f, "store-001")
		}},
	} {
		t.Run(tc.name+"/with_pk_filter", func(t *testing.T) {
			q, err := tc.build(pkCols, filter)
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			if !strings.Contains(q, wantPK) {
				t.Errorf("query %q missing %q", q, wantPK)
			}
			if strings.Contains(q, "NULL::jsonb AS pk") {
				t.Errorf("query %q still contains NULL::jsonb AS pk", q)
			}
		})
		t.Run(tc.name+"/empty_pk_with_filter", func(t *testing.T) {
			q, err := tc.build(nil, filter)
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			if !strings.Contains(q, `'{}'::jsonb AS pk`) {
				t.Errorf("query %q missing '{}'::jsonb AS pk", q)
			}
		})
		t.Run(tc.name+"/empty_filter", func(t *testing.T) {
			q, err := tc.build(pkCols, "")
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			if strings.Contains(q, "LATERAL") {
				t.Errorf("query %q unexpectedly contains LATERAL: %s", q, q)
			}
		})
	}
}
