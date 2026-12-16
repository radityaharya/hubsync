package apply

import (
	"testing"
	"time"
)

func TestDecide_LWW(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Second)

	cases := []struct {
		name     string
		incoming lwwVersion
		local    lwwVersion
		want     string
	}{
		{
			name:     "newer timestamp wins",
			incoming: lwwVersion{updatedAt: t1, updatedBy: "a"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "z"},
			want:     "incoming_won",
		},
		{
			name:     "older timestamp loses",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "z"},
			local:    lwwVersion{updatedAt: t1, updatedBy: "a"},
			want:     "local_won",
		},
		{
			name:     "equal timestamp higher updated_by wins",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "b"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "a"},
			want:     "incoming_won",
		},
		{
			name:     "equal timestamp lower updated_by loses",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "a"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "b"},
			want:     "local_won",
		},
		{
			name:     "C collation: uppercase B sorts before lowercase a",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "B"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "a"},
			want:     "local_won",
		},
		{
			name:     "C collation: lowercase a sorts after uppercase B",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "a"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "B"},
			want:     "incoming_won",
		},
		{
			name:     "C collation: non-ASCII sorts by UTF-8 bytes, z before e-acute",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "z"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "é"},
			want:     "local_won",
		},
		{
			name:     "C collation: non-ASCII sorts by UTF-8 bytes, e-acute after z",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "é"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "z"},
			want:     "incoming_won",
		},
		{
			name:     "equal timestamp and updated_by keeps local",
			incoming: lwwVersion{updatedAt: t0, updatedBy: "x"},
			local:    lwwVersion{updatedAt: t0, updatedBy: "x"},
			want:     "local_won",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := decide(tc.incoming, tc.local); got != tc.want {
				t.Fatalf("decide(%+v, %+v) = %q, want %q", tc.incoming, tc.local, got, tc.want)
			}
		})
	}
}
