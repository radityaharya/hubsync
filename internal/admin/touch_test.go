package admin

import (
	"reflect"
	"testing"

	"hubsync/internal/capture"
)

func TestLWW_TouchDriftMapping(t *testing.T) {
	tests := []struct {
		name string
		in   []capture.TouchDrift
		want []Drift
	}{
		{name: "no drifts", in: nil, want: []Drift{}},
		{
			name: "missing and disabled",
			in: []capture.TouchDrift{
				{Trigger: "hs_touch", Kind: "missing_trigger", Detail: "hs_touch"},
				{Trigger: "hs_lww_nodelete", Kind: "trigger_disabled", Detail: "hs_lww_nodelete (tgenabled=D)"},
			},
			want: []Drift{
				{Table: "public.customer", Kind: "missing_trigger", Detail: "hs_touch"},
				{Table: "public.customer", Kind: "trigger_disabled", Detail: "hs_lww_nodelete (tgenabled=D)"},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := touchDrifts("public.customer", tc.in)
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("touchDrifts = %+v, want %+v", got, tc.want)
			}
		})
	}
}
