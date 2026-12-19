package admin

import (
	"testing"
	"time"
)

func TestConflictVersionStep(t *testing.T) {
	cases := []struct {
		name string
		col  conflictColumn
		want time.Duration
	}{
		{name: "default timestamp typmod", col: conflictColumn{timestamp: true, typmod: -1}, want: time.Microsecond},
		{name: "microseconds", col: conflictColumn{timestamp: true, typmod: 6}, want: time.Microsecond},
		{name: "milliseconds", col: conflictColumn{timestamp: true, typmod: 3}, want: time.Millisecond},
		{name: "tenths", col: conflictColumn{timestamp: true, typmod: 1}, want: 100 * time.Millisecond},
		{name: "seconds", col: conflictColumn{timestamp: true, typmod: 0}, want: time.Second},
		{name: "non timestamp keeps microsecond", col: conflictColumn{typmod: 0}, want: time.Microsecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cols := map[string]conflictColumn{"updated_at": tc.col}
			if got := conflictVersionStep(cols); got != tc.want {
				t.Fatalf("conflictVersionStep(%+v) = %s, want %s", tc.col, got, tc.want)
			}
		})
	}
	if got := conflictVersionStep(map[string]conflictColumn{}); got != time.Microsecond {
		t.Fatalf("conflictVersionStep(no updated_at) = %s, want 1us", got)
	}
}

func TestConflictFreshVersion(t *testing.T) {
	base := time.Date(2026, 6, 2, 0, 0, 0, 123000000, time.UTC)
	tests := []struct {
		name string
		in   time.Time
		step time.Duration
		want time.Time
	}{
		{"exact millisecond advances one step", base, time.Millisecond, base.Add(time.Millisecond)},
		{"sub-millisecond clock rounds up to next millisecond", base.Add(456789), time.Millisecond, base.Add(time.Millisecond)},
		{"sub-microsecond clock rounds up to next microsecond", base.Add(700), time.Microsecond, base.Add(time.Microsecond)},
		{"seconds advances a whole second", base.Truncate(time.Second), time.Second, base.Truncate(time.Second).Add(time.Second)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := conflictFreshVersion(tc.in, tc.step)
			if !got.Equal(tc.want) {
				t.Fatalf("conflictFreshVersion(%s, %s) = %s, want %s",
					tc.in.Format(time.RFC3339Nano), tc.step, got.Format(time.RFC3339Nano), tc.want.Format(time.RFC3339Nano))
			}
			if !got.After(tc.in) {
				t.Fatalf("conflictFreshVersion(%s, %s) = %s is not strictly greater",
					tc.in.Format(time.RFC3339Nano), tc.step, got.Format(time.RFC3339Nano))
			}
			if got.Truncate(tc.step) != got {
				t.Fatalf("conflictFreshVersion(%s, %s) = %s is not aligned to step",
					tc.in.Format(time.RFC3339Nano), tc.step, got.Format(time.RFC3339Nano))
			}
		})
	}
}
