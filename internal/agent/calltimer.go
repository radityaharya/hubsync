package agent

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/wire"
)

// This file is the one place that times and counts the agent's hub calls
// (D-037). The HTTP client is wrapped once in New (instrumentCalls), so push,
// pull, ack, hello, config and load all pass through it and no call site
// carries timing code.

const (
	// telemetryWindow is the rolling window of the means and paced_seconds
	// reported in hello telemetry.
	telemetryWindow = 5 * time.Minute
	statsSlot       = 10 * time.Second
	statsSlots      = int(telemetryWindow / statsSlot)
)

type statsBucket struct {
	slot int64 // unix seconds / statsSlot; identifies which interval the bucket holds
	n    int64
	sum  float64 // milliseconds (stage means) or seconds (paced)
}

// windowStat aggregates samples into fixed time slots so the report covers the
// last telemetryWindow without storing individual samples.
type windowStat struct {
	mu      sync.Mutex
	buckets [statsSlots]statsBucket
}

func slotOf(t time.Time) int64 { return t.Unix() / int64(statsSlot/time.Second) }

func (w *windowStat) add(now time.Time, v float64) {
	slot := slotOf(now)
	w.mu.Lock()
	defer w.mu.Unlock()
	b := &w.buckets[int(slot%int64(statsSlots))]
	if b.slot != slot {
		*b = statsBucket{slot: slot}
	}
	b.n++
	b.sum += v
}

// read returns the sample count and sum inside the window ending at now.
func (w *windowStat) read(now time.Time) (n int64, sum float64) {
	cur := slotOf(now)
	w.mu.Lock()
	defer w.mu.Unlock()
	for i := range w.buckets {
		b := w.buckets[i]
		if b.n > 0 && b.slot > cur-int64(statsSlots) && b.slot <= cur {
			n += b.n
			sum += b.sum
		}
	}
	return n, sum
}

// callStats is every agent-side hub call measurement.
type callStats struct {
	push, pull, apply, paced windowStat
	attempts, retries        counter64
}

type counter64 struct {
	mu sync.Mutex
	v  int64
}

func (c *counter64) inc() {
	c.mu.Lock()
	c.v++
	c.mu.Unlock()
}

func (c *counter64) load() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.v
}

// fill adds the call gauges to a hello telemetry report. The means are absent
// when the window holds no sample; the totals and paced_seconds are always set.
func (s *callStats) fill(now time.Time, tel *wire.Telemetry) {
	mean := func(w *windowStat) *json.Number {
		n, sum := w.read(now)
		if n == 0 {
			return nil
		}
		return telemetryNumber(sum / float64(n))
	}
	tel.PushMeanMs = mean(&s.push)
	tel.PullMeanMs = mean(&s.pull)
	tel.ApplyMeanMs = mean(&s.apply)
	// Read retries first: a retry is counted after its attempt, so the
	// reported retries never exceed the reported attempts.
	retries := s.retries.load()
	tel.AttemptsTotal = telemetryInt64Ptr(s.attempts.load())
	tel.RetriesTotal = telemetryInt64Ptr(retries)
	_, pacedSum := s.paced.read(now)
	tel.PacedSeconds = telemetryNumber(pacedSum)
}

// timedTransport times and counts every round trip.
type timedTransport struct {
	orig  *http.Client // the caller's client; its Transport is read on every call so a swapped transport is honoured
	clk   clock.Clock
	stats *callStats
}

func (t *timedTransport) base() http.RoundTripper {
	if t.orig.Transport != nil {
		return t.orig.Transport
	}
	return http.DefaultTransport
}

func (t *timedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	start := t.clk.Now()
	resp, err := t.base().RoundTrip(req)
	end := t.clk.Now()
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			t.stats.attempts.inc()
			t.stats.retries.inc() // transport error or timeout: the agent repeats the call
		}
		return resp, err
	}
	t.stats.attempts.inc()
	switch {
	case resp.StatusCode == http.StatusTooManyRequests:
		t.stats.retries.inc()
		t.stats.paced.add(end, retryAfterSeconds(resp))
	case resp.StatusCode >= http.StatusInternalServerError:
		t.stats.retries.inc()
	case resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices:
		ms := float64(end.Sub(start)) / float64(time.Millisecond)
		switch {
		case req.URL.Path == "/v1/push":
			t.stats.push.add(end, ms)
		case req.URL.Path == "/v1/pull":
			t.stats.pull.add(end, ms)
		}
	}
	return resp, nil
}

// CloseIdleConnections keeps http.Client.CloseIdleConnections working.
func (t *timedTransport) CloseIdleConnections() {
	if c, ok := t.base().(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

func retryAfterSeconds(resp *http.Response) float64 {
	if n, err := strconv.Atoi(strings.TrimSpace(resp.Header.Get("Retry-After"))); err == nil && n > 0 {
		return float64(n)
	}
	return 1
}

// timedApplier measures the local apply of pulled batches. Only applied
// batches are samples; duplicates and failures are not.
type timedApplier struct {
	inner BatchApplier
	clk   clock.Clock
	stats *callStats
}

func (a timedApplier) Apply(ctx context.Context, peer string, dec *wire.Decoder) (apply.Result, error) {
	start := a.clk.Now()
	res, err := a.inner.Apply(ctx, peer, dec)
	if err == nil && res == apply.Applied {
		end := a.clk.Now()
		a.stats.apply.add(end, float64(end.Sub(start))/float64(time.Millisecond))
	}
	return res, err
}

// instrumentCalls wraps the agent's HTTP client and pull applier once. The
// caller's http.Client is copied, never mutated.
func (a *Agent) instrumentCalls() {
	stats := &a.telemetry.counters.calls
	c := *a.client
	c.Transport = &timedTransport{orig: a.client, clk: a.clock, stats: stats}
	a.client = &c
	if a.pull != nil && a.pull.applier != nil {
		a.pull.applier = timedApplier{inner: a.pull.applier, clk: a.clock, stats: stats}
	}
}
