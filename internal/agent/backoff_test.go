package agent

import (
	"math"
	"testing"
	"time"
)

type zeroRand struct {
	calls []int64
}

func (z *zeroRand) Int64N(n int64) int64 {
	z.calls = append(z.calls, n)
	return 0
}

type maxRand struct{}

func (maxRand) Int64N(n int64) int64 { return n - 1 }

func TestBackoff_FullJitterBounds(t *testing.T) {
	const (
		minD = time.Second
		maxD = 5 * time.Minute
	)
	tests := []struct {
		attempt int
		wantCap time.Duration
	}{
		{0, time.Second},
		{1, 2 * time.Second},
		{2, 4 * time.Second},
		{3, 8 * time.Second},
		{4, 16 * time.Second},
		{5, 32 * time.Second},
		{6, 64 * time.Second},
		{7, 128 * time.Second},
		{8, 256 * time.Second},
		{9, 5 * time.Minute},
		{10, 5 * time.Minute},
	}

	t.Run("rand returns n-1", func(t *testing.T) {
		b := NewBackoff(minD, maxD, maxRand{})
		for _, tt := range tests {
			got := b.Next()
			if got != tt.wantCap {
				t.Errorf("attempt %d: got %v want %v", tt.attempt, got, tt.wantCap)
			}
		}
	})

	t.Run("rand returns 0", func(t *testing.T) {
		r := &zeroRand{}
		b := NewBackoff(minD, maxD, r)
		for _, tt := range tests {
			got := b.Next()
			if got != 0 {
				t.Errorf("attempt %d: got %v want 0", tt.attempt, got)
			}
		}
		if len(r.calls) != len(tests) {
			t.Fatalf("Int64N called %d times, want %d", len(r.calls), len(tests))
		}
		for i, tt := range tests {
			// Int64N(n) returns [0, n-1], so n must be cap+1 for the
			// inclusive full-jitter bound [0, cap].
			if want := int64(tt.wantCap) + 1; r.calls[i] != want {
				t.Errorf("attempt %d: Int64N(%d), want %d", tt.attempt, r.calls[i], want)
			}
		}
	})
}

func TestBackoff_Reset(t *testing.T) {
	b := NewBackoff(time.Second, 5*time.Minute, maxRand{})
	if got := b.Next(); got != time.Second {
		t.Fatalf("attempt 0: got %v want %v", got, time.Second)
	}
	if got := b.Next(); got != 2*time.Second {
		t.Fatalf("attempt 1: got %v want %v", got, 2*time.Second)
	}
	b.Reset()
	if got := b.Next(); got != time.Second {
		t.Fatalf("after Reset: got %v want %v", got, time.Second)
	}
	if got := b.Next(); got != 2*time.Second {
		t.Fatalf("after Reset attempt 1: got %v want %v", got, 2*time.Second)
	}
}

func TestBackoff_ShiftCap(t *testing.T) {
	t.Run("attempt above 30 uses shift 30", func(t *testing.T) {
		b := NewBackoff(time.Second, time.Duration(math.MaxInt64), maxRand{})
		for attempt := 0; attempt <= 35; attempt++ {
			shift := attempt
			if shift > 30 {
				shift = 30
			}
			want := time.Second << shift
			if got := b.Next(); got != want {
				t.Fatalf("attempt %d: got %v want %v", attempt, got, want)
			}
		}
	})

	t.Run("large min does not overflow", func(t *testing.T) {
		const maxD = 24 * time.Hour
		b := NewBackoff(time.Hour, maxD, maxRand{})
		for attempt := 0; attempt <= 40; attempt++ {
			got := b.Next()
			if got < 0 || got > maxD {
				t.Fatalf("attempt %d: got %v outside [0, %v]", attempt, got, maxD)
			}
			if attempt >= 5 && got != maxD {
				t.Fatalf("attempt %d: got %v want capped %v", attempt, got, maxD)
			}
		}
	})
}

func TestBackoff_EdgeCases(t *testing.T) {
	if got := NewBackoff(time.Second, time.Minute, nil).Next(); got != 0 {
		t.Errorf("nil rand: got %v want 0", got)
	}
	if got := NewBackoff(0, time.Minute, maxRand{}).Next(); got != 0 {
		t.Errorf("zero min: got %v want 0", got)
	}
	if got := NewBackoff(-time.Second, time.Minute, maxRand{}).Next(); got != 0 {
		t.Errorf("negative min: got %v want 0", got)
	}
	b := NewBackoff(time.Duration(math.MaxInt64), time.Duration(math.MaxInt64), maxRand{})
	if got := b.Next(); got != time.Duration(math.MaxInt64-1) {
		t.Errorf("max duration cap: got %v want %v", got, time.Duration(math.MaxInt64-1))
	}
}
