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
	defaultAuthNodeCapacity  = 30
	defaultAuthNodeRefillS   = 5
	defaultNegativeCacheTTL  = 30 * time.Second
	defaultLimiterMaxEntries = 4096
)

// tokenBucket is one refilling bucket of failed-auth credits.
type tokenBucket struct {
	tokens float64
	last   time.Time
}

// authLimiter implements cheap pre-auth rate limiting for failed auth
// attempts (per remote IP and per node id) plus a short negative cache for
// unknown node ids. Only failures consume tokens, and only unknown-node
// lookups are cached, so a valid token rotation grace entry is never treated
// as a failure or cached out.
type authLimiter struct {
	clk clock.Clock

	ipCap      float64
	ipRefill   float64 // tokens per second
	nodeCap    float64
	nodeRefill float64
	negTTL     time.Duration
	maxKeys    int

	mu   sync.Mutex
	ips  map[string]*tokenBucket
	node map[string]*tokenBucket
	neg  map[string]time.Time
}

func newAuthLimiter(clk clock.Clock) *authLimiter {
	if clk == nil {
		clk = clock.Real{}
	}
	return &authLimiter{
		clk:        clk,
		ipCap:      defaultAuthIPCapacity,
		ipRefill:   defaultAuthIPRefillPerS,
		nodeCap:    defaultAuthNodeCapacity,
		nodeRefill: defaultAuthNodeRefillS,
		negTTL:     defaultNegativeCacheTTL,
		maxKeys:    defaultLimiterMaxEntries,
		ips:        make(map[string]*tokenBucket),
		node:       make(map[string]*tokenBucket),
		neg:        make(map[string]time.Time),
	}
}

// allow reports whether a request from ip for nodeID may proceed to the auth
// lookup. It never consumes tokens; failures do via recordFailure. When a
// bucket is exhausted, retry is the time until one token refills.
func (l *authLimiter) allow(now time.Time, ip, nodeID string) (bool, time.Duration) {
	if l == nil {
		return true, 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	var wait time.Duration
	if ip != "" {
		if b := l.refillLocked(l.ips, ip, l.ipCap, l.ipRefill, now); b.tokens < 1 {
			wait = maxDuration(wait, l.retryAfterLocked(b, l.ipRefill))
		}
	}
	if nodeID != "" {
		if b := l.refillLocked(l.node, nodeID, l.nodeCap, l.nodeRefill, now); b.tokens < 1 {
			wait = maxDuration(wait, l.retryAfterLocked(b, l.nodeRefill))
		}
	}
	if wait > 0 {
		return false, wait
	}
	return true, 0
}

func (l *authLimiter) recordFailure(now time.Time, ip, nodeID string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if ip != "" {
		b := l.refillLocked(l.ips, ip, l.ipCap, l.ipRefill, now)
		if b.tokens > 0 {
			b.tokens--
		}
	}
	if nodeID != "" {
		b := l.refillLocked(l.node, nodeID, l.nodeCap, l.nodeRefill, now)
		if b.tokens > 0 {
			b.tokens--
		}
	}
}

func (l *authLimiter) refillLocked(m map[string]*tokenBucket, key string, cap, rate float64, now time.Time) *tokenBucket {
	b, ok := m[key]
	if !ok {
		if len(m) >= l.maxKeys {
			l.evictLocked(m, cap, rate, now)
		}
		b = &tokenBucket{tokens: cap, last: now}
		m[key] = b
		return b
	}
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens = math.Min(cap, b.tokens+elapsed*rate)
		b.last = now
	}
	return b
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

func (l *authLimiter) evictLocked(m map[string]*tokenBucket, cap, rate float64, now time.Time) {
	for k, b := range m {
		elapsed := now.Sub(b.last).Seconds()
		if elapsed > 0 {
			b.tokens = math.Min(cap, b.tokens+elapsed*rate)
			b.last = now
		}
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
