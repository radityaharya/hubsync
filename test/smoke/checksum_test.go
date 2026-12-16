package smoke

import (
	"reflect"
	"testing"
)

func TestCompareChecksums(t *testing.T) {
	const (
		md5A = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		md5B = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	)
	tests := []struct {
		name  string
		nodes map[string]map[string]tableChecksum
		want  []checksumMismatch
	}{
		{
			name: "identical nodes",
			nodes: map[string]map[string]tableChecksum{
				"store1": {
					"public.product": {RowCount: 3, MD5: md5A},
					"public.sale":    {RowCount: 10, MD5: md5B},
				},
				"store2": {
					"public.product": {RowCount: 3, MD5: md5A},
					"public.sale":    {RowCount: 10, MD5: md5B},
				},
			},
			want: nil,
		},
		{
			name: "md5 differs",
			nodes: map[string]map[string]tableChecksum{
				"store1": {"public.product": {RowCount: 3, MD5: md5A}},
				"store2": {"public.product": {RowCount: 3, MD5: md5B}},
			},
			want: []checksumMismatch{{
				Table: "public.product", Node: "store2",
				Reason: "md5 differs: store1=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa store2=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			}},
		},
		{
			name: "row count differs",
			nodes: map[string]map[string]tableChecksum{
				"store1": {"public.sale": {RowCount: 10, MD5: md5A}},
				"store2": {"public.sale": {RowCount: 9, MD5: md5A}},
			},
			want: []checksumMismatch{{
				Table: "public.sale", Node: "store2",
				Reason: "row_count differs: store1=10 store2=9",
			}},
		},
		{
			name: "missing table on one node",
			nodes: map[string]map[string]tableChecksum{
				"store1": {"public.product": {RowCount: 3, MD5: md5A}},
				"store2": {},
			},
			want: []checksumMismatch{{
				Table: "public.product", Node: "store2",
				Reason: "table missing (present on store1)",
			}},
		},
		{
			name: "extra table on non-baseline node",
			nodes: map[string]map[string]tableChecksum{
				"store1": {},
				"store2": {"public.price": {RowCount: 1, MD5: md5A}},
			},
			want: []checksumMismatch{{
				Table: "public.price", Node: "store1",
				Reason: "table missing (present on store2)",
			}},
		},
		{
			name: "three nodes deterministic order",
			nodes: map[string]map[string]tableChecksum{
				"store2": {"public.z": {RowCount: 1, MD5: md5A}, "public.a": {RowCount: 2, MD5: md5A}},
				"store1": {"public.z": {RowCount: 1, MD5: md5B}, "public.a": {RowCount: 2, MD5: md5A}},
				"store3": {"public.z": {RowCount: 1, MD5: md5A}, "public.a": {RowCount: 3, MD5: md5A}},
			},
			want: []checksumMismatch{
				{Table: "public.a", Node: "store3", Reason: "row_count differs: store1=2 store3=3"},
				{Table: "public.z", Node: "store2", Reason: "md5 differs: store1=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb store2=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
				{Table: "public.z", Node: "store3", Reason: "md5 differs: store1=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb store3=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
			},
		},
		{
			name: "single node has no mismatches",
			nodes: map[string]map[string]tableChecksum{
				"store1": {"public.product": {RowCount: 3, MD5: md5A}},
			},
			want: nil,
		},
		{
			name:  "no nodes",
			nodes: nil,
			want:  nil,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := compareChecksums(tc.nodes)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("compareChecksums() = %#v, want %#v", got, tc.want)
			}
		})
	}
}
