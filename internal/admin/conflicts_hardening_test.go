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
