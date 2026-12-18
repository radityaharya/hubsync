package outbox

import "testing"

func TestGapInfoGapped(t *testing.T) {
	oldest := func(n int64) *int64 { return &n }
	cases := []struct {
		name string
		g    GapInfo
		want bool
	}{
		{name: "no retained rows", g: GapInfo{AckedNo: 5, HasCursor: true}, want: false},
		{name: "fresh channel no cursor", g: GapInfo{AckedNo: 0, OldestRetained: oldest(10)}, want: false},
		{name: "cursor behind oldest", g: GapInfo{AckedNo: 5, HasCursor: true, OldestRetained: oldest(10)}, want: true},
		{name: "cursor exactly before oldest", g: GapInfo{AckedNo: 9, HasCursor: true, OldestRetained: oldest(10)}, want: false},
		{name: "cursor covers oldest", g: GapInfo{AckedNo: 10, HasCursor: true, OldestRetained: oldest(10)}, want: false},
		{name: "watermark at cursor is safe", g: GapInfo{AckedNo: 5, HasCursor: true, OldestRetained: oldest(10), PurgeSeen: true, PurgedThrough: 5}, want: false},
		{name: "watermark above cursor is a gap", g: GapInfo{AckedNo: 5, HasCursor: true, OldestRetained: oldest(10), PurgeSeen: true, PurgedThrough: 8}, want: true},
		{name: "watermark gap with no cursor", g: GapInfo{AckedNo: 0, PurgeSeen: true, PurgedThrough: 1}, want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.g.Gapped(); got != tc.want {
				t.Fatalf("Gapped() = %v, want %v", got, tc.want)
			}
		})
	}
}
