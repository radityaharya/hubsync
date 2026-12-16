package auth

import (
	"sync"
	"time"
)

const (
	throttleUserLimit  = 5
	throttleIPLimit    = 20
	throttleWindow     = 5 * time.Minute
	throttleMaxEntries = 4096
)

type throttleKey struct {
	ip   string
	user string
	all  bool // true for the per-IP aggregate bucket
}

type throttleEntry struct {
	failures []time.Time
}

// throttle is the in-memory login failure window. It is bounded in the number
// of keys and evicts the least recently failed entries when full.
type throttle struct {
	mu      sync.Mutex
	max     int
	entries map[throttleKey]*throttleEntry
}

func newThrottle() *throttle {
	return newThrottleWithMax(throttleMaxEntries)
}

func newThrottleWithMax(max int) *throttle {
	if max < 1 {
		max = 1
	}
	return &throttle{max: max, entries: make(map[throttleKey]*throttleEntry)}
}

func limitFor(k throttleKey) int {
	if k.all {
		return throttleIPLimit
	}
	return throttleUserLimit
}

func pruneFailures(now time.Time, failures []time.Time) []time.Time {
	keep := failures[:0]
	for _, t := range failures {
		if now.Sub(t) < throttleWindow {
			keep = append(keep, t)
		}
	}
	return keep
}

func (t *throttle) countLocked(now time.Time, k throttleKey) int {
	e, ok := t.entries[k]
	if !ok {
		return 0
	}
	e.failures = pruneFailures(now, e.failures)
	if len(e.failures) == 0 {
		delete(t.entries, k)
		return 0
	}
	return len(e.failures)
}

// blocked reports whether either the per-(ip, username) or per-IP window has
// reached its failure limit at now.
func (t *throttle) blocked(now time.Time, ip, user string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.countLocked(now, throttleKey{ip: ip, user: user}) >= throttleUserLimit {
		return true
	}
	return t.countLocked(now, throttleKey{ip: ip, all: true}) >= throttleIPLimit
}

// fail records one failed attempt in both windows.
func (t *throttle) fail(now time.Time, ip, user string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.addLocked(now, throttleKey{ip: ip, user: user}, throttleUserLimit)
	t.addLocked(now, throttleKey{ip: ip, all: true}, throttleIPLimit)
}

func (t *throttle) addLocked(now time.Time, k throttleKey, limit int) {
	e, ok := t.entries[k]
	if !ok {
		t.evictIfNeededLocked(now)
		e = &throttleEntry{}
		t.entries[k] = e
	}
	e.failures = pruneFailures(now, e.failures)
	e.failures = append(e.failures, now)
	if len(e.failures) > limit {
		e.failures = e.failures[len(e.failures)-limit:]
	}
}

func (t *throttle) evictIfNeededLocked(now time.Time) {
	if len(t.entries) < t.max {
		return
	}
	// Drop expired entries first.
	for k, e := range t.entries {
		e.failures = pruneFailures(now, e.failures)
		if len(e.failures) == 0 {
			delete(t.entries, k)
		}
	}
	if len(t.entries) < t.max {
		return
	}
	var oldestKey throttleKey
	var oldest time.Time
	first := true
	for k, e := range t.entries {
		last := e.failures[len(e.failures)-1]
		if first || last.Before(oldest) {
			oldestKey = k
			oldest = last
			first = false
		}
	}
	delete(t.entries, oldestKey)
}

// succeed clears the user's failure window after a successful verification.
// The per-IP aggregate is left intact.
func (t *throttle) succeed(now time.Time, ip, user string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.entries, throttleKey{ip: ip, user: user})
}

// retryAfter returns the longest remaining block for ip across its aggregate
// bucket and any per-user buckets.
func (t *throttle) retryAfter(now time.Time, ip string) time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	var max time.Duration
	for k, e := range t.entries {
		if k.ip != ip {
			continue
		}
		e.failures = pruneFailures(now, e.failures)
		if len(e.failures) == 0 {
			delete(t.entries, k)
			continue
		}
		limit := limitFor(k)
		if len(e.failures) < limit {
			continue
		}
		remaining := e.failures[0].Add(throttleWindow).Sub(now)
		if remaining > max {
			max = remaining
		}
	}
	if max < 0 {
		return 0
	}
	return max
}

func (t *throttle) size() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.entries)
}
