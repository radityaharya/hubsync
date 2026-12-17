//go:build integration

package verify_test

import (
	"context"
	"strings"
	"testing"

	"hubsync/internal/verify"
)

// TestM4Verify_FidelitySeesHiddenDifferences: D-037 item 3. to_jsonb hides a
// jsonb JSON null vs SQL NULL, float -0 vs 0, an XML declaration and a
// jsonb[] 'null' element; verify folds hs_fx_text(t) into the row checksum so
// these differences are reported as changed keys.
func TestM4Verify_FidelitySeesHiddenDifferences(t *testing.T) {
	cases := []struct {
		name      string
		colType   string
		hubVal    string
		nodeVal   string
		wantEqual bool
	}{
		{name: "same jsonb null literal", colType: "jsonb", hubVal: `'null'::jsonb`, nodeVal: `'null'::jsonb`, wantEqual: true},
		{name: "jsonb null literal vs sql null", colType: "jsonb", hubVal: `'null'::jsonb`, nodeVal: `NULL`},
		{name: "float8 negative zero vs zero", colType: "float8", hubVal: `'-0'::float8`, nodeVal: `'0'::float8`},
		{name: "float4 negative zero vs zero", colType: "float4", hubVal: `'-0'::float4`, nodeVal: `'0'::float4`},
		{name: "xml declaration dropped", colType: "xml", hubVal: `'<?xml version="1.0"?><r>&amp;</r>'`, nodeVal: `'<r>&amp;</r>'`},
		{name: "jsonb array null element vs sql null", colType: "jsonb[]", hubVal: `ARRAY['null'::jsonb]`, nodeVal: `ARRAY[NULL::jsonb]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hub, node := newPair(t)
			ctx := context.Background()
			ddl := `CREATE TABLE public.fxv (id int PRIMARY KEY, v ` + tc.colType + `)`
			if _, err := hub.Exec(ctx, ddl); err != nil {
				t.Fatalf("create hub table: %v", err)
			}
			if _, err := node.Exec(ctx, ddl); err != nil {
				t.Fatalf("create node table: %v", err)
			}
			if _, err := hub.Exec(ctx, `INSERT INTO public.fxv VALUES (1, `+tc.hubVal+`)`); err != nil {
				t.Fatalf("insert hub row: %v", err)
			}
			if _, err := node.Exec(ctx, `INSERT INTO public.fxv VALUES (1, `+tc.nodeVal+`)`); err != nil {
				t.Fatalf("insert node row: %v", err)
			}
			rep, err := verify.Compare(ctx, hub, node, verify.Options{
				Tables: []string{"public.fxv"},
				Ranges: 4,
			})
			if err != nil {
				t.Fatalf("Compare: %v", err)
			}
			if tc.wantEqual {
				if !rep.Equal() {
					t.Fatalf("Compare = %+v, want equal", rep)
				}
				return
			}
			if rep.Equal() {
				t.Fatalf("Compare = equal, want difference for %s", tc.name)
			}
			tr := rep.Tables[0]
			if tr.Equal || len(tr.Keys) != 1 || tr.Keys[0].Reason != verify.ReasonChanged || !strings.Contains(string(tr.Keys[0].PK), "1") {
				t.Fatalf("table report = %+v, want one changed key id 1", tr)
			}
		})
	}
}

// TestM4Verify_FidelityMissingOnOneSide: during a rolling upgrade one database
// may not have migration 00007 yet. verify must still compare the table (with
// the pre-00007 checksum) instead of failing on the missing hs_fx_text.
func TestM4Verify_FidelityMissingOnOneSide(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	for _, q := range []string{
		`CREATE TABLE public.fxm (id int PRIMARY KEY, v text)`,
		`INSERT INTO public.fxm VALUES (1, 'a'), (2, 'b')`,
	} {
		if _, err := hub.Exec(ctx, q); err != nil {
			t.Fatalf("hub %q: %v", q, err)
		}
		if _, err := node.Exec(ctx, q); err != nil {
			t.Fatalf("node %q: %v", q, err)
		}
	}
	if _, err := node.Exec(ctx, `DROP FUNCTION hs_fx_text(anyelement)`); err != nil {
		t.Fatalf("drop hs_fx_text on node: %v", err)
	}
	rep, err := verify.Compare(ctx, hub, node, verify.Options{Tables: []string{"public.fxm"}, Ranges: 4})
	if err != nil {
		t.Fatalf("Compare: %v", err)
	}
	if !rep.Equal() {
		t.Fatalf("Compare = %+v, want equal (same rows, one side without hs_fx_text)", rep)
	}
	if _, err := node.Exec(ctx, `UPDATE public.fxm SET v = 'z' WHERE id = 2`); err != nil {
		t.Fatal(err)
	}
	rep, err = verify.Compare(ctx, hub, node, verify.Options{Tables: []string{"public.fxm"}, Ranges: 4})
	if err != nil {
		t.Fatalf("Compare after change: %v", err)
	}
	if rep.Equal() {
		t.Fatalf("Compare = equal after a real difference, want a changed key")
	}
}
