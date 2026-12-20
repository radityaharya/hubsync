package hub

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
)

const admissionTestEpoch = "2026-12-16T10:00:00Z"

func admissionTestTime(t *testing.T) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339, admissionTestEpoch)
	if err != nil {
		t.Fatalf("parse epoch: %v", err)
	}
	return ts
}

type fakeAdmissionLoader struct {
	mu       sync.Mutex
	settings map[string]ChannelSettings
	loads    int
	err      error
}

func (f *fakeAdmissionLoader) LoadChannels(context.Context) (map[string]ChannelSettings, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loads++
	if f.err != nil {
		return nil, f.err
	}
	out := make(map[string]ChannelSettings, len(f.settings))
	for k, v := range f.settings {
		out[k] = v
	}
	return out, nil
}

func (f *fakeAdmissionLoader) set(settings map[string]ChannelSettings) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.settings = make(map[string]ChannelSettings, len(settings))
	for k, v := range settings {
		f.settings[k] = v
	}
}

func (f *fakeAdmissionLoader) loadCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.loads
}

func newTestAdmission(t *testing.T, workers int, clk *clock.Fake, settings map[string]ChannelSettings) (*Admission, *fakeAdmissionLoader, *prometheus.Registry) {
	t.Helper()
	if clk == nil {
		clk = &clock.Fake{T: admissionTestTime(t)}
	}
	loader := &fakeAdmissionLoader{settings: settings}
	reg := prometheus.NewRegistry()
	a, err := NewAdmission(AdmissionOptions{
		Workers:  workers,
		Clock:    clk,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Loader:   loader,
		Registry: reg,
	})
	if err != nil {
		t.Fatalf("NewAdmission: %v", err)
	}
	return a, loader, reg
}

func TestTCHAN2_PairStrictSerial(t *testing.T) {
	a, _, _ := newTestAdmission(t, 4, nil, map[string]ChannelSettings{
		"trading":   {Priority: 20},
		"stocktake": {Priority: 90},
	})
	hold, ok, _ := a.TryAcquire("store1", "trading")
	if !ok {
		t.Fatal("first acquire failed")
	}
	defer hold()

	cases := []struct {
		name      string
		node      string
		channel   string
		wantOK    bool
		wantRetry time.Duration
	}{
		{name: "same node same channel", node: "store1", channel: "trading", wantOK: false, wantRetry: pairBusyRetry},
		{name: "same node other channel", node: "store1", channel: "stocktake", wantOK: true},
		{name: "other node same channel", node: "store2", channel: "trading", wantOK: true},
		{name: "other node other channel", node: "store3", channel: "stocktake", wantOK: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rel, ok, retry := a.TryAcquire(tc.node, tc.channel)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v (retry %v)", ok, tc.wantOK, retry)
			}
			if tc.wantOK {
				if retry != 0 {
					t.Fatalf("retryAfter = %v, want 0", retry)
				}
				rel()
				return
			}
			if rel != nil {
				t.Fatal("rejected acquire returned a release function")
			}
			if retry != tc.wantRetry {
				t.Fatalf("retryAfter = %v, want %v", retry, tc.wantRetry)
			}
		})
	}
}

func TestTCHAN2_ReleaseIsIdempotent(t *testing.T) {
	a, _, _ := newTestAdmission(t, 1, nil, map[string]ChannelSettings{
		"trading": {Priority: 20},
	})
	rel, ok, _ := a.TryAcquire("store1", "trading")
	if !ok {
		t.Fatal("first acquire failed")
	}
	rel()
	rel()
	rel()

	rel2, ok, _ := a.TryAcquire("store2", "trading")
	if !ok {
		t.Fatal("slot not returned after release")
	}
	if _, ok, retry := a.TryAcquire("store3", "trading"); ok || retry != poolBusyRetry {
		t.Fatalf("third acquire = (ok=%v retry=%v), want busy_pool %v", ok, retry, poolBusyRetry)
	}
	rel2()
}

func TestTCHAN2_ReservationGuaranteeStocktakeCannotStarveTrading(t *testing.T) {
	settings := map[string]ChannelSettings{
		"catalog":   {Priority: 10, ReservedWorkers: 2},
		"trading":   {Priority: 20, ReservedWorkers: 8},
		"shared":    {Priority: 30, ReservedWorkers: 1},
		"stocktake": {Priority: 90, ReservedWorkers: 0},
	}
	a, _, _ := newTestAdmission(t, 16, nil, settings)

	var releases []func()
	defer func() {
		for _, r := range releases {
			r()
		}
	}()

	admitted := 0
	for i := 0; i < 50; i++ {
		rel, ok, retry := a.TryAcquire(fmt.Sprintf("stock%d", i), "stocktake")
		if !ok {
			if retry != poolBusyRetry {
				t.Fatalf("stocktake request %d retryAfter = %v, want %v", i, retry, poolBusyRetry)
			}
			continue
		}
		admitted++
		releases = append(releases, rel)
	}
	const sharedCapacity = 16 - 8 - 2 - 1
	if admitted > sharedCapacity {
		t.Fatalf("stocktake took %d slots, want at most %d shared slots", admitted, sharedCapacity)
	}
	if admitted != sharedCapacity {
		t.Fatalf("stocktake admitted = %d, want %d", admitted, sharedCapacity)
	}

	for i := 0; i < 8; i++ {
		rel, ok, retry := a.TryAcquire(fmt.Sprintf("trade%d", i), "trading")
		if !ok {
			t.Fatalf("trading request %d rejected (retry %v); reservation guarantee violated", i, retry)
		}
		releases = append(releases, rel)
	}
}

func TestTCHAN2_OverSubscribedReservationsScaleByPriority(t *testing.T) {
	cases := []struct {
		name     string
		workers  int
		settings map[string]ChannelSettings
		// probes are attempted in order; wantOK is checked for each.
		probes []struct {
			node, channel string
			wantOK        bool
		}
	}{
		{
			name:    "low priority gets the remainder",
			workers: 4,
			settings: map[string]ChannelSettings{
				"low":  {Priority: 20, ReservedWorkers: 3},
				"high": {Priority: 10, ReservedWorkers: 3},
			},
			probes: []struct {
				node, channel string
				wantOK        bool
			}{
				{"low-1", "low", true},
				{"low-2", "low", false},
				{"high-1", "high", true},
				{"high-2", "high", true},
				{"high-3", "high", true},
				{"high-4", "high", false},
			},
		},
		{
			name:    "lower priority is capped to zero",
			workers: 4,
			settings: map[string]ChannelSettings{
				"low":  {Priority: 20, ReservedWorkers: 3},
				"mid":  {Priority: 15, ReservedWorkers: 2},
				"high": {Priority: 10, ReservedWorkers: 2},
			},
			probes: []struct {
				node, channel string
				wantOK        bool
			}{
				{"low-1", "low", false},
				{"mid-1", "mid", true},
				{"mid-2", "mid", true},
				{"mid-3", "mid", false},
				{"high-1", "high", true},
				{"high-2", "high", true},
				{"high-3", "high", false},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, _, _ := newTestAdmission(t, tc.workers, nil, tc.settings)
			var releases []func()
			defer func() {
				for _, r := range releases {
					r()
				}
			}()
			for i, p := range tc.probes {
				rel, ok, retry := a.TryAcquire(p.node, p.channel)
				if ok != p.wantOK {
					t.Fatalf("probe %d (%s/%s): ok = %v, want %v (retry %v)", i, p.node, p.channel, ok, p.wantOK, retry)
				}
				if ok {
					releases = append(releases, rel)
					continue
				}
				if retry != poolBusyRetry {
					t.Fatalf("probe %d retryAfter = %v, want %v", i, retry, poolBusyRetry)
				}
			}
		})
	}
}

func TestTCHAN2_PriorityWaitingRule(t *testing.T) {
	settings := map[string]ChannelSettings{
		"hi":      {Priority: 10},
		"hi-same": {Priority: 10},
		"lo":      {Priority: 20},
		"filler":  {Priority: 50},
	}
	a, _, _ := newTestAdmission(t, 2, nil, settings)

	hold1, ok, _ := a.TryAcquire("fill1", "filler")
	if !ok {
		t.Fatal("fill1 acquire failed")
	}
	hold2, ok, _ := a.TryAcquire("fill2", "filler")
	if !ok {
		t.Fatal("fill2 acquire failed")
	}

	if _, ok, retry := a.TryAcquire("hi1", "hi"); ok || retry != poolBusyRetry {
		t.Fatalf("hi acquire = (ok=%v retry=%v), want busy_pool", ok, retry)
	}
	hold2()

	if _, ok, retry := a.TryAcquire("lo1", "lo"); ok || retry != poolBusyRetry {
		t.Fatalf("lo acquire while hi waiting = (ok=%v retry=%v), want busy_pool", ok, retry)
	}
	// Same priority as the waiter is not blocked by it.
	same, ok, retry := a.TryAcquire("same1", "hi-same")
	if !ok {
		t.Fatalf("same-priority acquire rejected (retry %v)", retry)
	}
	same()
	hold1()

	// hi is served and its waiting marker cleared.
	hi, ok, retry := a.TryAcquire("hi2", "hi")
	if !ok {
		t.Fatalf("hi acquire after slot free rejected (retry %v)", retry)
	}
	hi()
	lo, ok, retry := a.TryAcquire("lo2", "lo")
	if !ok {
		t.Fatalf("lo acquire after hi served rejected (retry %v)", retry)
	}
	lo()
}

func TestTCHAN2_WaitingMarkerExpires(t *testing.T) {
	clk := &clock.Fake{T: admissionTestTime(t)}
	settings := map[string]ChannelSettings{
		"hi":     {Priority: 10},
		"lo":     {Priority: 20},
		"filler": {Priority: 50},
	}
	a, _, _ := newTestAdmission(t, 1, clk, settings)

	hold, ok, _ := a.TryAcquire("fill", "filler")
	if !ok {
		t.Fatal("filler acquire failed")
	}
	if _, ok, _ := a.TryAcquire("hi1", "hi"); ok {
		t.Fatal("hi acquire should be rejected while pool is full")
	}
	hold()

	clk.Advance(poolBusyRetry - time.Second)
	if _, ok, retry := a.TryAcquire("lo1", "lo"); ok || retry != poolBusyRetry {
		t.Fatalf("lo inside waiting window = (ok=%v retry=%v), want busy_pool", ok, retry)
	}
	clk.Advance(time.Second)
	lo, ok, retry := a.TryAcquire("lo2", "lo")
	if !ok {
		t.Fatalf("lo after waiting marker expiry rejected (retry %v)", retry)
	}
	lo()
}

func TestTCHAN2_SettingsRefreshEvery10sAndOnMiss(t *testing.T) {
	clk := &clock.Fake{T: admissionTestTime(t)}
	initial := map[string]ChannelSettings{
		"trading": {Priority: 20, ReservedWorkers: 0},
	}
	a, loader, _ := newTestAdmission(t, 2, clk, initial)

	rel, ok, _ := a.TryAcquire("n1", "trading")
	if !ok {
		t.Fatal("first acquire failed")
	}
	rel()
	if got := loader.loadCount(); got != 1 {
		t.Fatalf("settings loads = %d, want 1", got)
	}

	loader.set(map[string]ChannelSettings{
		"trading": {Priority: 20, ReservedWorkers: 1},
	})

	rel, ok, _ = a.TryAcquire("n2", "trading")
	if !ok {
		t.Fatal("second acquire failed")
	}
	rel()
	clk.Advance(5 * time.Second)
	rel, ok, _ = a.TryAcquire("n3", "trading")
	if !ok {
		t.Fatal("third acquire failed")
	}
	rel()
	if got := loader.loadCount(); got != 1 {
		t.Fatalf("settings loads before 10s = %d, want 1", got)
	}

	clk.Advance(5 * time.Second)
	rel, ok, _ = a.TryAcquire("n4", "trading")
	if !ok {
		t.Fatal("acquire at refresh interval failed")
	}
	rel()
	if got := loader.loadCount(); got != 2 {
		t.Fatalf("settings loads after 10s = %d, want 2", got)
	}

	// A channel absent from the cache forces an immediate refresh even though
	// the periodic window has not elapsed.
	loader.set(map[string]ChannelSettings{
		"trading": {Priority: 20, ReservedWorkers: 1},
		"catalog": {Priority: 10, ReservedWorkers: 1},
	})
	rel, ok, _ = a.TryAcquire("n5", "catalog")
	if !ok {
		t.Fatal("new channel acquire after on-miss refresh failed")
	}
	rel()
	if got := loader.loadCount(); got != 3 {
		t.Fatalf("settings loads after miss = %d, want 3", got)
	}
}

func TestTCHAN2_UnknownChannelMissRefreshRateLimited(t *testing.T) {
	clk := &clock.Fake{T: admissionTestTime(t)}
	initial := map[string]ChannelSettings{
		"trading": {Priority: 20, ReservedWorkers: 1},
	}
	a, loader, _ := newTestAdmission(t, 4, clk, initial)

	// Warm the cache with a known channel.
	rel, ok, _ := a.TryAcquire("n1", "trading")
	if !ok {
		t.Fatal("known channel acquire failed")
	}
	rel()
	if got := loader.loadCount(); got != 1 {
		t.Fatalf("initial settings loads = %d, want 1", got)
	}

	// First miss on an unknown channel triggers one refresh; subsequent Busy +
	// TryAcquire calls for the same or distinct unknown channels within the
	// refresh window must not hit the loader again.
	if busy, _ := a.Busy("n1", "nonexistent"); busy {
		t.Fatal("nonexistent Busy = true, want false")
	}
	rel, ok, _ = a.TryAcquire("n1", "nonexistent")
	if !ok {
		t.Fatal("nonexistent acquire failed")
	}
	rel()
	for i := range 20 {
		ch := fmt.Sprintf("bogus_%d", i)
		if busy, _ := a.Busy("n1", ch); busy {
			t.Fatalf("%s Busy = true, want false", ch)
		}
		rel, ok, _ := a.TryAcquire("n1", ch)
		if !ok {
			t.Fatalf("%s acquire failed", ch)
		}
		rel()
	}
	if got := loader.loadCount(); got != 2 {
		t.Fatalf("settings loads after unknown flood = %d, want 2", got)
	}

	// Once the refresh window elapses, a new channel added to hs_channel is
	// picked up on the next request.
	loader.set(map[string]ChannelSettings{
		"trading": {Priority: 20, ReservedWorkers: 1},
		"billing": {Priority: 5, ReservedWorkers: 1},
	})
	clk.Advance(settingsRefreshInterval)
	rel, ok, _ = a.TryAcquire("n1", "billing")
	if !ok {
		t.Fatal("billing acquire after cooldown failed")
	}
	rel()
	if got := loader.loadCount(); got != 3 {
		t.Fatalf("settings loads after cooldown = %d, want 3", got)
	}
}

func TestTCHAN2_AdmissionMetrics(t *testing.T) {
	a, _, reg := newTestAdmission(t, 1, nil, map[string]ChannelSettings{
		"trading":   {Priority: 20},
		"stocktake": {Priority: 90},
	})
	rel, ok, _ := a.TryAcquire("n1", "trading")
	if !ok {
		t.Fatal("admitted acquire failed")
	}
	if _, ok, _ := a.TryAcquire("n1", "trading"); ok {
		t.Fatal("same-pair acquire should fail")
	}
	if _, ok, _ := a.TryAcquire("n2", "stocktake"); ok {
		t.Fatal("overflow acquire should fail")
	}
	rel()

	labels := func(channel, result string) map[string]string {
		return map[string]string{"channel": channel, "result": result}
	}
	if got := admissionMetricValue(t, reg, "hubsync_admission_total", labels("trading", "admitted")); got != 1 {
		t.Fatalf("admitted counter = %v, want 1", got)
	}
	if got := admissionMetricValue(t, reg, "hubsync_admission_total", labels("trading", "busy_pair")); got != 1 {
		t.Fatalf("busy_pair counter = %v, want 1", got)
	}
	if got := admissionMetricValue(t, reg, "hubsync_admission_total", labels("stocktake", "busy_pool")); got != 1 {
		t.Fatalf("busy_pool counter = %v, want 1", got)
	}
	if got := admissionMetricValue(t, reg, "hubsync_apply_workers_in_use", map[string]string{"channel": "trading"}); got != 0 {
		t.Fatalf("in-use gauge after release = %v, want 0", got)
	}
}

func TestTCHAN2_Concurrent64Goroutines(t *testing.T) {
	settings := map[string]ChannelSettings{
		"a": {Priority: 100, ReservedWorkers: 2},
		"b": {Priority: 100, ReservedWorkers: 2},
		"c": {Priority: 100, ReservedWorkers: 0},
	}
	a, _, _ := newTestAdmission(t, 8, nil, settings)

	const (
		goroutines = 64
		iters      = 100
	)
	var active atomic.Int64
	var maxSeen atomic.Int64
	channels := []string{"a", "b", "c"}
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				ch := channels[(g+i)%len(channels)]
				node := fmt.Sprintf("n%d", (g*7+i)%32)
				rel, ok, _ := a.TryAcquire(node, ch)
				if !ok {
					runtime.Gosched()
					continue
				}
				cur := active.Add(1)
				for {
					m := maxSeen.Load()
					if cur <= m || maxSeen.CompareAndSwap(m, cur) {
						break
					}
				}
				if cur > 8 {
					t.Errorf("in-flight slots = %d, want <= 8", cur)
				}
				runtime.Gosched()
				active.Add(-1)
				rel()
				if i%13 == 0 {
					rel()
				}
			}
		}(g)
	}
	wg.Wait()
	if got := active.Load(); got != 0 {
		t.Fatalf("active after wait = %d, want 0", got)
	}
	if got := maxSeen.Load(); got > 8 {
		t.Fatalf("max in-flight = %d, want <= 8", got)
	}

	// All slots are free again: 2 reserved for a, 2 for b and 4 shared for c.
	var releases []func()
	defer func() {
		for _, r := range releases {
			r()
		}
	}()
	for i := 0; i < 2; i++ {
		rel, ok, retry := a.TryAcquire(fmt.Sprintf("final-a%d", i), "a")
		if !ok {
			t.Fatalf("final a%d rejected (retry %v)", i, retry)
		}
		releases = append(releases, rel)
		rel, ok, retry = a.TryAcquire(fmt.Sprintf("final-b%d", i), "b")
		if !ok {
			t.Fatalf("final b%d rejected (retry %v)", i, retry)
		}
		releases = append(releases, rel)
	}
	for i := 0; i < 4; i++ {
		rel, ok, retry := a.TryAcquire(fmt.Sprintf("final-c%d", i), "c")
		if !ok {
			t.Fatalf("final c%d rejected (retry %v)", i, retry)
		}
		releases = append(releases, rel)
	}
	if _, ok, retry := a.TryAcquire("final-c4", "c"); ok || retry != poolBusyRetry {
		t.Fatalf("ninth final acquire = (ok=%v retry=%v), want busy_pool", ok, retry)
	}
}

func admissionMetricValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	base := name
	if len(base) > 6 && base[len(base)-6:] == "_total" {
		base = base[:len(base)-6]
	}
	for _, mf := range mfs {
		if mf.GetName() != name && mf.GetName() != base {
			continue
		}
		for _, m := range mf.GetMetric() {
			ok := true
			for lname, want := range labels {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == lname {
						found = true
						if lp.GetValue() != want {
							ok = false
						}
						break
					}
				}
				if !found {
					ok = false
				}
			}
			if !ok {
				continue
			}
			if m.GetCounter() != nil {
				return m.GetCounter().GetValue()
			}
			if m.GetGauge() != nil {
				return m.GetGauge().GetValue()
			}
			if m.GetHistogram() != nil {
				return m.GetHistogram().GetSampleSum()
			}
		}
	}
	return 0
}

func TestAcquireWait_TakesASlotReleasedWhileWaiting(t *testing.T) {
	a, _, reg := newTestAdmission(t, 1, &clock.Fake{T: admissionTestTime(t)}, map[string]ChannelSettings{"trading": {Priority: 20}})
	hold, ok, _ := a.TryAcquire("store1", "trading")
	if !ok {
		t.Fatal("first acquire failed")
	}
	go func() {
		time.Sleep(50 * time.Millisecond)
		hold()
	}()
	rel, ok, retry := a.AcquireWait(context.Background(), "store2", "trading", 5*time.Second)
	if !ok {
		t.Fatalf("AcquireWait = (ok=false retry=%v), want a slot once store1 released", retry)
	}
	rel()
	if got := admissionRegValue(t, reg, "trading", "admitted"); got != 2 {
		t.Fatalf("admitted = %v, want 2 (one per call, not per wake-up)", got)
	}
	if got := admissionRegValue(t, reg, "trading", "busy_pool"); got != 0 {
		t.Fatalf("busy_pool = %v, want 0 for a request that was admitted", got)
	}
}

func TestAcquireWait_RejectsAfterMaxWaitAndPairBusyAtOnce(t *testing.T) {
	a, _, reg := newTestAdmission(t, 1, &clock.Fake{T: admissionTestTime(t)}, map[string]ChannelSettings{"trading": {Priority: 20}})
	hold, ok, _ := a.TryAcquire("store1", "trading")
	if !ok {
		t.Fatal("first acquire failed")
	}
	defer hold()

	start := time.Now()
	if _, ok, retry := a.AcquireWait(context.Background(), "store1", "trading", 5*time.Second); ok || retry != pairBusyRetry {
		t.Fatalf("same pair = (ok=%v retry=%v), want an immediate pair-busy rejection", ok, retry)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("pair-busy rejection waited %v, want none", time.Since(start))
	}

	// The fake clock never advances, so a zero wait is the deadline case.
	if _, ok, retry := a.AcquireWait(context.Background(), "store2", "trading", 0); ok || retry != poolBusyRetry {
		t.Fatalf("full pool = (ok=%v retry=%v), want busy_pool %v", ok, retry, poolBusyRetry)
	}
	if got := admissionRegValue(t, reg, "trading", "busy_pool"); got != 1 {
		t.Fatalf("busy_pool = %v, want 1", got)
	}
}

func TestAcquireWait_ContextCancelStopsTheWait(t *testing.T) {
	a, _, _ := newTestAdmission(t, 1, &clock.Fake{T: admissionTestTime(t)}, map[string]ChannelSettings{"trading": {Priority: 20}})
	hold, _, _ := a.TryAcquire("store1", "trading")
	defer hold()
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()
	done := make(chan bool, 1)
	go func() {
		_, ok, _ := a.AcquireWait(ctx, "store2", "trading", time.Hour)
		done <- ok
	}()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("AcquireWait admitted with no free slot")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("AcquireWait ignored context cancellation")
	}
}

// One admitted trading waiter must not drop the priority protection of the
// trading waiters still parked: a stocktake waiter may not take the slot that
// the next release frees while a trading request is waiting for it.
func TestAcquireWait_PriorityHeldWhileAHigherChannelStillWaits(t *testing.T) {
	a, _, _ := newTestAdmission(t, 2, &clock.Fake{T: admissionTestTime(t)}, map[string]ChannelSettings{
		"trading":   {Priority: 20},
		"stocktake": {Priority: 90},
	})
	h1, ok1, _ := a.TryAcquire("s1", "stocktake")
	h2, ok2, _ := a.TryAcquire("s2", "stocktake")
	if !ok1 || !ok2 {
		t.Fatal("could not fill the pool")
	}

	type result struct {
		channel string
		ok      bool
	}
	out := make(chan result, 3)
	var releases sync.Map
	wait := func(node, channel string) {
		rel, ok, _ := a.AcquireWait(context.Background(), node, channel, 3*time.Second)
		if ok {
			releases.Store(node, rel)
		}
		out <- result{channel, ok}
	}
	parked := func(channel string, n int) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			a.mu.Lock()
			got := a.waiters[channel]
			a.mu.Unlock()
			if got == n {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("%s waiters never reached %d", channel, n)
	}
	go wait("t1", "trading")
	go wait("t2", "trading")
	parked("trading", 2)
	go wait("s3", "stocktake")
	parked("stocktake", 1)

	// Two slots free up one after the other: both must go to trading.
	h1()
	if r := <-out; r.channel != "trading" || !r.ok {
		t.Fatalf("first freed slot went to %+v, want a trading waiter", r)
	}
	h2()
	if r := <-out; r.channel != "trading" || !r.ok {
		t.Fatalf("second freed slot went to %+v, want the other trading waiter", r)
	}
	releases.Range(func(_, v any) bool { v.(func())(); return true })
	if r := <-out; r.channel != "stocktake" || !r.ok {
		t.Fatalf("stocktake waiter = %+v, want admitted once trading is done", r)
	}
}

// A priority marker that expires while a request waits must not make it sleep
// until its deadline on an idle pool: nothing releases a slot to wake it.
func TestAcquireWait_ExpiredPriorityMarkerAdmitsOnAnIdlePool(t *testing.T) {
	clk := &clock.Fake{T: admissionTestTime(t)}
	a, _, _ := newTestAdmission(t, 2, clk, map[string]ChannelSettings{
		"trading":   {Priority: 20},
		"stocktake": {Priority: 90},
	})
	a.ensureSettings("stocktake")
	a.mu.Lock()
	a.waiting["trading"] = clk.Now().Add(150 * time.Millisecond)
	a.mu.Unlock()

	done := make(chan bool, 1)
	go func() {
		_, ok, _ := a.AcquireWait(context.Background(), "s1", "stocktake", 5*time.Second)
		done <- ok
	}()
	time.Sleep(50 * time.Millisecond)
	clk.Advance(time.Second)
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("AcquireWait rejected on an idle pool after the marker expired")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("AcquireWait slept past the marker's expiry on an idle pool")
	}
}

// A waiter that gives up (its client went away) must not leave its priority
// marker behind: for up to poolBusyRetry the lower channels would be turned
// away on a pool that has free slots.
func TestAcquireWait_CancelledWaiterClearsItsPriorityMarker(t *testing.T) {
	a, _, _ := newTestAdmission(t, 1, &clock.Fake{T: admissionTestTime(t)}, map[string]ChannelSettings{
		"trading":   {Priority: 20},
		"stocktake": {Priority: 90},
	})
	hold, ok, _ := a.TryAcquire("s1", "stocktake")
	if !ok {
		t.Fatal("could not fill the pool")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.AcquireWait(ctx, "t1", "trading", time.Hour)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		a.mu.Lock()
		n := a.waiters["trading"]
		a.mu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the trading waiter never parked")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	hold()

	a.mu.Lock()
	_, marked := a.waiting["trading"]
	a.mu.Unlock()
	if marked {
		t.Fatal("a cancelled waiter left its priority marker: lower channels stay blocked on a free pool")
	}
	rel, ok, retry := a.TryAcquire("s2", "stocktake")
	if !ok {
		t.Fatalf("stocktake on a free pool = (ok=false retry=%v), want admitted", retry)
	}
	rel()
}

func admissionRegValue(t *testing.T, reg *prometheus.Registry, channel, result string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != "hubsync_admission_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			var ch, res string
			for _, l := range m.GetLabel() {
				switch l.GetName() {
				case "channel":
					ch = l.GetValue()
				case "result":
					res = l.GetValue()
				}
			}
			if ch == channel && res == result {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}
