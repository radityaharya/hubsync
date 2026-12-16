package agent

import (
	"math"
	"time"

	"hubsync/internal/clock"
)

const maxBackoffShift = 30

// Backoff implements exponential backoff with full jitter.
type Backoff struct {
	min, max time.Duration
	attempt  int
	rand     clock.Rand
}

// NewBackoff returns a backoff bounded by [0, min(max, min<<attempt)] with
// full jitter. The agent uses 1s and 5m.
func NewBackoff(min, max time.Duration, r clock.Rand) *Backoff {
	return &Backoff{min: min, max: max, rand: r}
}

// Next returns the next wait duration and advances the attempt counter.
// The shift is capped at 30 so the bound never overflows.
func (b *Backoff) Next() time.Duration {
	shift := b.attempt
	if shift > maxBackoffShift {
		shift = maxBackoffShift
	}
	b.attempt++

	var cap time.Duration
	switch {
	case b.min <= 0:
		cap = b.min
	case b.min > b.max>>uint(shift):
		// min<<shift would exceed max (and might overflow), so clamp to max.
		cap = b.max
	default:
		cap = b.min << uint(shift)
	}
	if cap < 0 {
		cap = 0
	}
	if b.rand == nil {
		return 0
	}
	n := int64(cap)
	if n == math.MaxInt64 {
		n--
	}
	return time.Duration(b.rand.Int64N(n + 1))
}

// Reset returns the backoff to the first attempt.
func (b *Backoff) Reset() {
	b.attempt = 0
}
