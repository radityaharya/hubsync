package admin

import (
	"reflect"
	"testing"
)

func TestParseTableName(t *testing.T) {
	tests := []struct {
		name       string
		raw        string
		wantSchema string
		wantTable  string
		wantErr    bool
	}{
		{name: "schema qualified", raw: "public.stocktake_line", wantSchema: "public", wantTable: "stocktake_line"},
		{name: "unqualified defaults to public", raw: "stocktake_line", wantSchema: "public", wantTable: "stocktake_line"},
		{name: "custom schema", raw: "app.items", wantSchema: "app", wantTable: "items"},
		{name: "empty", raw: "", wantErr: true},
		{name: "missing table", raw: "public.", wantErr: true},
		{name: "missing schema", raw: ".items", wantErr: true},
		{name: "too many parts", raw: "a.b.c", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			schema, table, err := parseTableName(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseTableName(%q) = %q, %q, nil; want error", tc.raw, schema, table)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseTableName(%q): %v", tc.raw, err)
			}
			if schema != tc.wantSchema || table != tc.wantTable {
				t.Errorf("parseTableName(%q) = %q, %q; want %q, %q",
					tc.raw, schema, table, tc.wantSchema, tc.wantTable)
			}
		})
	}
}

func TestSortDrifts(t *testing.T) {
	drifts := []Drift{
		{Table: "public.b", Kind: "missing_trigger", Detail: "hs_no_truncate"},
		{Table: "public.a", Kind: "pk_mismatch", Detail: "z"},
		{Table: "public.a", Kind: "pk_mismatch", Detail: "a"},
		{Table: "public.a", Kind: "mode_mismatch", Detail: "m"},
	}
	want := []Drift{
		{Table: "public.a", Kind: "mode_mismatch", Detail: "m"},
		{Table: "public.a", Kind: "pk_mismatch", Detail: "a"},
		{Table: "public.a", Kind: "pk_mismatch", Detail: "z"},
		{Table: "public.b", Kind: "missing_trigger", Detail: "hs_no_truncate"},
	}
	sortDrifts(drifts)
	if !reflect.DeepEqual(drifts, want) {
		t.Errorf("sortDrifts = %+v, want %+v", drifts, want)
	}
}

func TestNewCaptureInstaller_ImplementsInterface(t *testing.T) {
	inst := NewCaptureInstaller(nil)
	if inst == nil {
		t.Fatal("NewCaptureInstaller(nil) = nil")
	}
	_ = CaptureInstaller(inst)
}
