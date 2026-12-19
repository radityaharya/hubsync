package hub

import (
	"math"
	"net"
	"strings"
	"sync"
	"time"

	"hubsync/internal/clock"
)

const (
	defaultAuthIPCapacity    = 60
	defaultAuthIPRefillPerS  = 10
	defaultAuthPairCapacity  = 30
	defaultAuthPairRefillS   = 5
	defaultNegativeCacheTTL  = 30 * time.Second
	defaultLimiterMaxEntries = 4096
)

// tokenBucket is one refilling bucket of failed-auth credits.
type tokenBucket struct {
	tokens float64
	last   time.Time
}

// authLimiter implements cheap rate limiting for failed auth attempts plus a
// short negative cache for unknown node ids. Failure budgets are keyed by
// remote IP and by (remote IP, node id) pair; a node-id bucket is never global,
// so unauthenticated traffic from one IP cannot lock out a node behind another
// IP. Only failures consume tokens, and callers consume a failure budget only
// after the token failed verification, so a request presenting a valid current
// or grace token always authenticates even when its IP bucket is empty.
type authLimiter struct {
	clk clock.Clock

	ipCap    float64
	ipRefill float64 // tokens per second
	pairCap  float64
	pairRate float64
	negTTL   time.Duration
	maxKeys  int

	mu    sync.Mutex
	ips   map[string]*tokenBucket
	pairs map[string]*tokenBucket
	neg   map[string]time.Time
}

func newAuthLimiter(clk clock.Clock) *authLimiter {
	if clk == nil {
		clk = clock.Real{}
	}
	return &authLimiter{
		clk:      clk,
		ipCap:    defaultAuthIPCapacity,
		ipRefill: defaultAuthIPRefillPerS,
		pairCap:  defaultAuthPairCapacity,
		pairRate: defaultAuthPairRefillS,
		negTTL:   defaultNegativeCacheTTL,
		maxKeys:  defaultLimiterMaxEntries,
		ips:      make(map[string]*tokenBucket),
		pairs:    make(map[string]*tokenBucket),
		neg:      make(map[string]time.Time),
	}
}

func authPairKey(ip, nodeID string) string {
	return ip + "\x00" + nodeID
}

// consumeFailure charges one failed authentication from ip for nodeID. It
// checks both failure budgets and, when neither is exhausted, consumes one
// token from each in the same critical section; otherwise it consumes nothing
// and returns retry, the time until a token refills. Doing the check and the
// charge atomically prevents a concurrent burst of failures from all passing
// the check before any of them is recorded. Valid tokens never call this.
func (l *authLimiter) consumeFailure(now time.Time, ip, nodeID string) (bool, time.Duration) {
	if l == nil {
		return true, 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	var wait time.Duration
	var ipBucket, pairBucket *tokenBucket
	if ip != "" {
		ipBucket = l.refillExistingLocked(l.ips, ip, l.ipCap, l.ipRefill, now)
		if ipBucket != nil && ipBucket.tokens < 1 {
			wait = maxDuration(wait, l.retryAfterLocked(ipBucket, l.ipRefill))
		}
	}
	var pairKey string
	if ip != "" && nodeID != "" {
		pairKey = authPairKey(ip, nodeID)
		pairBucket = l.refillExistingLocked(l.pairs, pairKey, l.pairCap, l.pairRate, now)
		if pairBucket != nil && pairBucket.tokens < 1 {
			wait = maxDuration(wait, l.retryAfterLocked(pairBucket, l.pairRate))
		}
	}
	if wait > 0 {
		return false, wait
	}
	if ip != "" {
		b := l.takeLocked(l.ips, ip, l.ipCap, l.ipRefill, now)
		if b.tokens > 0 {
			b.tokens--
		}
	}
	if ip != "" && nodeID != "" {
		b := l.takeLocked(l.pairs, pairKey, l.pairCap, l.pairRate, now)
		if b.tokens > 0 {
			b.tokens--
		}
	}
	return true, 0
}

func refillBucket(b *tokenBucket, cap, rate float64, now time.Time) {
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens = math.Min(cap, b.tokens+elapsed*rate)
		b.last = now
	}
}

// refillExistingLocked refills key if it is already tracked and returns its
// bucket; absent buckets are full and returned as nil without inserting.
func (l *authLimiter) refillExistingLocked(m map[string]*tokenBucket, key string, cap, rate float64, now time.Time) *tokenBucket {
	b, ok := m[key]
	if !ok {
		return nil
	}
	refillBucket(b, cap, rate, now)
	return b
}

// takeLocked returns key's bucket, creating it full when absent and evicting
// old entries when the map is bounded, and refills it at now.
func (l *authLimiter) takeLocked(m map[string]*tokenBucket, key string, cap, rate float64, now time.Time) *tokenBucket {
	b, ok := m[key]
	if !ok {
		if len(m) >= l.maxKeys {
			l.evictLocked(m, cap, rate, now)
		}
		b = &tokenBucket{tokens: cap, last: now}
		m[key] = b
		return b
	}
	refillBucket(b, cap, rate, now)
	return b
}

func (l *authLimiter) evictLocked(m map[string]*tokenBucket, cap, rate float64, now time.Time) {
	for k, b := range m {
		refillBucket(b, cap, rate, now)
		if b.tokens >= cap {
			delete(m, k)
		}
	}
	if len(m) < l.maxKeys {
		return
	}
	// Still full: drop one arbitrary entry to keep memory bounded.
	for k := range m {
		delete(m, k)
		break
	}
}

func (l *authLimiter) retryAfterLocked(b *tokenBucket, rate float64) time.Duration {
	if rate <= 0 {
		return time.Second
	}
	secs := (1 - b.tokens) / rate
	if secs <= 0 {
		return time.Second
	}
	d := time.Duration(math.Ceil(secs)) * time.Second
	if d < time.Second {
		d = time.Second
	}
	return d
}

// isUnknown reports whether nodeID is in the negative cache.
func (l *authLimiter) isUnknown(now time.Time, nodeID string) bool {
	if l == nil || nodeID == "" {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	exp, ok := l.neg[nodeID]
	if !ok {
		return false
	}
	if !now.Before(exp) {
		delete(l.neg, nodeID)
		return false
	}
	return true
}

// rememberUnknown caches an unknown node id for negTTL.
func (l *authLimiter) rememberUnknown(now time.Time, nodeID string) {
	if l == nil || nodeID == "" || l.negTTL <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.neg) >= l.maxKeys {
		for k, exp := range l.neg {
			if !now.Before(exp) {
				delete(l.neg, k)
			}
		}
		if len(l.neg) >= l.maxKeys {
			for k := range l.neg {
				delete(l.neg, k)
				break
			}
		}
	}
	l.neg[nodeID] = now.Add(l.negTTL)
}

func maxDuration(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}

// clientIP returns the remote IP without the port. Forwarded headers are not
// trusted for rate limits because a client can forge them.
func clientIP(remoteAddr string) string {
	host, _, err := net.SplitHostPort(strings.TrimSpace(remoteAddr))
	if err == nil {
		return strings.ToLower(host)
	}
	return strings.ToLower(strings.TrimSpace(remoteAddr))
}
