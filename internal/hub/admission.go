package hub

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
	sqlfs "hubsync/sql"
)

// Admission policy comments (spec sections 6, 7, 8, 10, 12 T-CHAN-2).
//
// The hub apply worker pool has total = hub.apply_workers slots. A (node,
// channel) pair is strictly serial: while a push for that pair holds a slot,
// another request for the same pair is rejected without queueing. Each channel
// owns reserved_workers slots that only it may use while it has fewer than
// that many requests in flight; the remaining slots (total minus the sum of
// reservations) are shared by all channels. A channel at its reservation may
// still take shared slots. When reservations exceed the total, they are scaled
// down in priority order (lowest priority number keeps its reservation first)
// and one warning is logged.
//
// TryAcquire is non-blocking, so channel priority is enforced with short-lived
// waiting markers: when a request is rejected because the shared pool is full,
// waiting[channel] records an expiry of now + poolBusyRetry. A later request
// for channel C may take a shared slot only when no channel H with a strictly
// lower priority number (higher priority) has an unexpired waiting marker, and
// a channel's marker is cleared as soon as that channel is admitted. Markers
// expire by the injected clock, so a higher-priority channel that stops
// retrying cannot block the shared pool forever.
//
// Channel settings (priority, reserved_workers) are cached from hs_channel.
// The cache is refreshed every settingsRefreshInterval of injected-clock time
// and immediately on a miss for a channel not in the cache, rate-limited to at
// most one negative (still-unknown) miss refresh per settingsRefreshInterval so
// unknown channel floods cannot hammer the database. Unknown channels use
// priority 1000 and reserved_workers 0; the caller still rejects malformed
// channel names.

const (
	pairBusyRetry           = time.Second
	poolBusyRetry           = 2 * time.Second
	admissionMaxWait        = 2 * time.Second
	admissionRecheck        = 100 * time.Millisecond
	settingsRefreshInterval = 10 * time.Second
	settingsLoadTimeout     = 5 * time.Second
	unknownChannelPriority  = 1000
)

var hubAdmissionChannelsSQL = sqlfs.Must("hub_admission_channels.sql")

// ChannelSettings is the admission-relevant part of one hs_channel row.
type ChannelSettings struct {
	Priority        int
	ReservedWorkers int
}

// ChannelSettingsLoader loads admission settings keyed by channel name.
type ChannelSettingsLoader interface {
	LoadChannels(ctx context.Context) (map[string]ChannelSettings, error)
}

// AdmissionOptions configures an Admission pool.
type AdmissionOptions struct {
	Workers  int
	Clock    clock.Clock
	Logger   *slog.Logger
	Loader   ChannelSettingsLoader
	Registry *prometheus.Registry // optional; registers admission metrics
}

type admissionPair struct {
	node    string
	channel string
}

// Admission is the hub apply worker admission pool.
type Admission struct {
	total  int
	clk    clock.Clock
	log    *slog.Logger
	loader ChannelSettingsLoader

	refreshMu sync.Mutex
	mu        sync.Mutex

	settings        map[string]ChannelSettings
	loaded          bool
	lastRefresh     time.Time
	hasMissRefresh  bool
	lastMissRefresh time.Time
	generation      uint64
	reserved        map[string]int
	sharedCap       int
	warnedOversub   bool

	inUse   int
	used    map[string]int
	active  map[admissionPair]struct{}
	waiting map[string]time.Time
	// waiters counts the requests parked in AcquireWait per channel. A channel
	// with parked requests keeps its priority over lower ones even after one of
	// them was admitted and cleared its waiting marker.
	waiters map[string]int
	// changed is closed and replaced whenever a slot is released, so a request
	// waiting for a slot wakes without polling.
	changed chan struct{}

	admissions *prometheus.CounterVec
	inUseGauge *prometheus.GaugeVec
}

// NewAdmission builds an admission pool. It does not load channel settings
// until the first TryAcquire (or a refresh is due).
func NewAdmission(o AdmissionOptions) (*Admission, error) {
	if o.Workers <= 0 {
		o.Workers = defaultApplyWorkers
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.Loader == nil {
		return nil, errors.New("hub: admission: settings loader required")
	}
	a := &Admission{
		total:  o.Workers,
		clk:    o.Clock,
		log:    o.Logger,
		loader: o.Loader,
		// Until settings load, every slot is shared: an unreadable hs_channel
		// must not wedge pushes by advertising zero shared capacity.
		sharedCap: o.Workers,
		changed:   make(chan struct{}),
		settings:  map[string]ChannelSettings{},
		reserved:  map[string]int{},
		used:      map[string]int{},
		active:    map[admissionPair]struct{}{},
		waiting:   map[string]time.Time{},
		waiters:   map[string]int{},
	}
	if o.Registry != nil {
		counter := prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hubsync_admission_total",
			Help: "Admission decisions at the hub, by channel and result.",
		}, []string{"channel", "result"})
		if err := o.Registry.Register(counter); err != nil {
			var are prometheus.AlreadyRegisteredError
			if errors.As(err, &are) {
				existing, ok := are.ExistingCollector.(*prometheus.CounterVec)
				if !ok {
					return nil, fmt.Errorf("hub: register admission metric: %w", err)
				}
				counter = existing
			} else {
				return nil, fmt.Errorf("hub: register admission metric: %w", err)
			}
		}
		a.admissions = counter

		gauge := prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "hubsync_apply_workers_in_use",
			Help: "Hub apply workers currently held, by channel.",
		}, []string{"channel"})
		if err := o.Registry.Register(gauge); err != nil {
			var are prometheus.AlreadyRegisteredError
			if errors.As(err, &are) {
				existing, ok := are.ExistingCollector.(*prometheus.GaugeVec)
				if !ok {
					return nil, fmt.Errorf("hub: register apply_workers_in_use metric: %w", err)
				}
				gauge = existing
			} else {
				return nil, fmt.Errorf("hub: register apply_workers_in_use metric: %w", err)
			}
		}
		a.inUseGauge = gauge
	}
	return a, nil
}

// TryAcquire tries to reserve one apply slot for (node, channel) without
// blocking. On success it returns a release function that is safe to call more
// than once. On rejection it returns retryAfter (1s for the same pair, 2s when
// the pool has no free slot for this channel).
func (a *Admission) TryAcquire(node, channel string) (release func(), ok bool, retryAfter time.Duration) {
	return a.tryAcquire(node, channel, true)
}

// AcquireWait is TryAcquire that, when the pool (not the pair) is full, waits up
// to maxWait for a slot before rejecting. A fixed 2 s retry_after leaves apply
// workers idle while rejected spokes sleep: 100 spokes on 16 workers measured
// 2.4k to 4.8k rows/s locally, because each batch takes about 130 ms and every
// rejected spoke then waits 2 s. A pair that is already busy is still rejected
// at once, since waiting cannot help it. Metrics count one result per call, not
// one per wake-up.
func (a *Admission) AcquireWait(ctx context.Context, node, channel string, maxWait time.Duration) (release func(), ok bool, retryAfter time.Duration) {
	// The wait itself runs on real time: the injected clock only dates the
	// priority markers, and a frozen test clock must not turn the wait into a
	// loop that never ends.
	expired := time.NewTimer(maxWait)
	defer expired.Stop()
	parked := false
	cancelled := false
	defer func() {
		if !parked {
			return
		}
		a.mu.Lock()
		if a.waiters[channel]--; a.waiters[channel] <= 0 {
			delete(a.waiters, channel)
			// The last waiter of the channel is gone, so the priority it held
			// is too. A client that went away will not retry, and its marker
			// would turn lower channels away for up to poolBusyRetry.
			if cancelled {
				delete(a.waiting, channel)
			}
			// Waiters of lower channels were held back by it: wake them.
			close(a.changed)
			a.changed = make(chan struct{})
		}
		a.mu.Unlock()
	}()
	for {
		a.mu.Lock()
		changed := a.changed
		a.mu.Unlock()
		release, ok, retryAfter = a.tryAcquire(node, channel, false)
		if ok {
			a.noteResult(channel, "admitted")
			return release, true, 0
		}
		if retryAfter == pairBusyRetry || maxWait <= 0 {
			a.noteResult(channel, admissionRejection(retryAfter))
			return nil, false, retryAfter
		}
		if !parked {
			parked = true
			a.mu.Lock()
			a.waiters[channel]++
			a.mu.Unlock()
		}
		// A release wakes the wait, but a priority marker expiring or the pool
		// growing does not, so the wait also re-checks every admissionRecheck.
		recheck := time.NewTimer(admissionRecheck)
		select {
		case <-changed:
			recheck.Stop()
		case <-recheck.C:
		case <-expired.C:
			recheck.Stop()
			// One last try: a slot may have freed, or a marker expired, in the
			// instant the deadline passed.
			if release, ok, retryAfter = a.tryAcquire(node, channel, false); ok {
				a.noteResult(channel, "admitted")
				return release, true, 0
			}
			a.noteResult(channel, admissionRejection(retryAfter))
			return nil, false, retryAfter
		case <-ctx.Done():
			recheck.Stop()
			cancelled = true
			return nil, false, retryAfter
		}
	}
}

func admissionRejection(retryAfter time.Duration) string {
	if retryAfter == pairBusyRetry {
		return "busy_pair"
	}
	return "busy_pool"
}

// PairBusy is the part of Busy that does not depend on the pool: a push for a
// pair that already has one in flight cannot be admitted by waiting, so it is
// rejected before its body is read.
func (a *Admission) PairBusy(node, channel string) bool {
	a.mu.Lock()
	_, busy := a.active[admissionPair{node: node, channel: channel}]
	a.mu.Unlock()
	if busy {
		a.noteResult(channel, "busy_pair")
	}
	return busy
}

func (a *Admission) tryAcquire(node, channel string, note bool) (release func(), ok bool, retryAfter time.Duration) {
	a.ensureSettings(channel)

	a.mu.Lock()
	now := a.clk.Now()
	key := admissionPair{node: node, channel: channel}
	if _, busy := a.active[key]; busy {
		a.mu.Unlock()
		if note {
			a.noteResult(channel, "busy_pair")
		}
		return nil, false, pairBusyRetry
	}

	used := a.used[channel]
	limit := a.reserved[channel]
	admit := false
	if used < limit && a.inUse < a.total {
		admit = true
	} else {
		sharedUsed := a.sharedUsedLocked()
		if used >= limit && a.inUse < a.total && sharedUsed < a.sharedCap &&
			!a.higherPriorityWaitingLocked(channel, a.priorityLocked(channel), now) {
			admit = true
		} else if sharedUsed >= a.sharedCap {
			a.waiting[channel] = now.Add(poolBusyRetry)
		}
	}
	if !admit {
		a.mu.Unlock()
		if note {
			a.noteResult(channel, "busy_pool")
		}
		return nil, false, poolBusyRetry
	}

	a.active[key] = struct{}{}
	a.used[channel]++
	a.inUse++
	delete(a.waiting, channel)
	a.setInUse(channel, a.used[channel])
	a.mu.Unlock()

	if note {
		a.noteResult(channel, "admitted")
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			a.mu.Lock()
			delete(a.active, key)
			if a.used[channel] > 0 {
				a.used[channel]--
			}
			if a.inUse > 0 {
				a.inUse--
			}
			a.setInUse(channel, a.used[channel])
			close(a.changed)
			a.changed = make(chan struct{})
			a.mu.Unlock()
		})
	}, true, 0
}

// Busy is a cheap non-consuming pre-check for a push: it reports whether the
// (node, channel) pair is already active or whether the pool would reject this
// channel now. It does not take a slot, so the caller can reject a busy
// channel before reading the request body; TryAcquire still performs the real
// acquisition after spooling. Waiting markers and busy metrics are updated
// exactly as TryAcquire would so channel priority and admission metrics keep
// working for rejected pushes.
func (a *Admission) Busy(node, channel string) (bool, time.Duration) {
	a.ensureSettings(channel)

	a.mu.Lock()
	now := a.clk.Now()
	key := admissionPair{node: node, channel: channel}
	if _, busy := a.active[key]; busy {
		a.mu.Unlock()
		a.noteResult(channel, "busy_pair")
		return true, pairBusyRetry
	}
	used := a.used[channel]
	limit := a.reserved[channel]
	admit := false
	if used < limit && a.inUse < a.total {
		admit = true
	} else {
		sharedUsed := a.sharedUsedLocked()
		if used >= limit && a.inUse < a.total && sharedUsed < a.sharedCap &&
			!a.higherPriorityWaitingLocked(channel, a.priorityLocked(channel), now) {
			admit = true
		} else if sharedUsed >= a.sharedCap {
			a.waiting[channel] = now.Add(poolBusyRetry)
		}
	}
	a.mu.Unlock()
	if admit {
		return false, 0
	}
	a.noteResult(channel, "busy_pool")
	return true, poolBusyRetry
}

func (a *Admission) needsRefreshLocked(channel string, now time.Time) bool {
	if !a.loaded {
		return !a.hasMissRefresh || now.Sub(a.lastMissRefresh) >= settingsRefreshInterval
	}
	if now.Sub(a.lastRefresh) >= settingsRefreshInterval {
		return true
	}
	if _, ok := a.settings[channel]; ok {
		return false
	}
	return !a.hasMissRefresh || now.Sub(a.lastMissRefresh) >= settingsRefreshInterval
}

func (a *Admission) ensureSettings(channel string) {
	a.mu.Lock()
	if !a.needsRefreshLocked(channel, a.clk.Now()) {
		a.mu.Unlock()
		return
	}
	a.mu.Unlock()

	a.refreshMu.Lock()
	defer a.refreshMu.Unlock()
	a.mu.Lock()
	if !a.needsRefreshLocked(channel, a.clk.Now()) {
		a.mu.Unlock()
		return
	}
	a.mu.Unlock()
	a.loadSettings(channel)
}

func (a *Admission) loadSettings(channel string) {
	// TryAcquire is deliberately non-blocking with respect to apply workers
	// and has no context parameter; the settings load gets its own bounded
	// context so a slow database cannot stall the hub indefinitely.
	ctx, cancel := context.WithTimeout(context.Background(), settingsLoadTimeout)
	defer cancel()
	loaded, err := safeLoadChannels(ctx, a.loader)
	now := a.clk.Now()

	a.mu.Lock()
	defer a.mu.Unlock()
	a.lastRefresh = now
	a.generation++
	if err != nil {
		a.hasMissRefresh = true
		a.lastMissRefresh = now
		a.log.Warn("channel settings load failed", "error", err)
		return
	}
	a.applySettingsLocked(loaded, now)
	a.loaded = true
	if _, ok := a.settings[channel]; !ok {
		a.hasMissRefresh = true
		a.lastMissRefresh = now
	}
}

func safeLoadChannels(ctx context.Context, loader ChannelSettingsLoader) (settings map[string]ChannelSettings, err error) {
	defer func() {
		if r := recover(); r != nil {
			settings = nil
			err = fmt.Errorf("hub: admission: settings loader panicked: %v", r)
		}
	}()
	return loader.LoadChannels(ctx)
}

func (a *Admission) applySettingsLocked(settings map[string]ChannelSettings, now time.Time) {
	a.settings = make(map[string]ChannelSettings, len(settings))
	for channel, s := range settings {
		if s.ReservedWorkers < 0 {
			s.ReservedWorkers = 0
		}
		a.settings[channel] = s
	}

	type ranked struct {
		channel  string
		priority int
		reserved int
	}
	items := make([]ranked, 0, len(a.settings))
	reservedTotal := 0
	for channel, s := range a.settings {
		items = append(items, ranked{channel: channel, priority: s.Priority, reserved: s.ReservedWorkers})
		reservedTotal += s.ReservedWorkers
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].priority != items[j].priority {
			return items[i].priority < items[j].priority
		}
		return items[i].channel < items[j].channel
	})

	effective := make(map[string]int, len(items))
	if reservedTotal <= a.total {
		for _, it := range items {
			effective[it.channel] = it.reserved
		}
	} else {
		if !a.warnedOversub {
			a.warnedOversub = true
			a.log.Warn("channel reserved_workers exceed apply_workers; scaling reservations in priority order",
				"apply_workers", a.total, "reserved_total", reservedTotal)
		}
		remaining := a.total
		for _, it := range items {
			take := it.reserved
			if take > remaining {
				take = remaining
			}
			effective[it.channel] = take
			remaining -= take
		}
	}
	usedReserved := 0
	for _, v := range effective {
		usedReserved += v
	}
	shared := a.total - usedReserved
	if shared < 0 {
		shared = 0
	}
	a.reserved = effective
	a.sharedCap = shared
	a.lastRefresh = now
}

func (a *Admission) sharedUsedLocked() int {
	shared := 0
	for channel, n := range a.used {
		limit := a.reserved[channel]
		if n > limit {
			shared += n - limit
		}
	}
	return shared
}

func (a *Admission) priorityLocked(channel string) int {
	if s, ok := a.settings[channel]; ok {
		return s.Priority
	}
	return unknownChannelPriority
}

func (a *Admission) higherPriorityWaitingLocked(channel string, priority int, now time.Time) bool {
	blocked := false
	for other, n := range a.waiters {
		if n > 0 && other != channel && a.priorityLocked(other) < priority {
			blocked = true
		}
	}
	for other, expiry := range a.waiting {
		if !now.Before(expiry) {
			delete(a.waiting, other)
			continue
		}
		if other == channel {
			continue
		}
		if a.priorityLocked(other) < priority {
			blocked = true
		}
	}
	return blocked
}

func (a *Admission) noteResult(channel, result string) {
	if a.admissions != nil {
		a.admissions.WithLabelValues(channel, result).Inc()
	}
}

func (a *Admission) setInUse(channel string, n int) {
	if a.inUseGauge != nil {
		a.inUseGauge.WithLabelValues(channel).Set(float64(n))
	}
}

type staticChannelSettingsLoader struct {
	settings map[string]ChannelSettings
}

func (l staticChannelSettingsLoader) LoadChannels(context.Context) (map[string]ChannelSettings, error) {
	out := make(map[string]ChannelSettings, len(l.settings))
	for k, v := range l.settings {
		out[k] = v
	}
	return out, nil
}

type pgChannelSettingsLoader struct {
	pool *pgxpool.Pool
}

func (l pgChannelSettingsLoader) LoadChannels(ctx context.Context) (map[string]ChannelSettings, error) {
	if l.pool == nil {
		return nil, errors.New("hub: admission: nil pool")
	}
	rows, err := l.pool.Query(ctx, hubAdmissionChannelsSQL)
	if err != nil {
		return nil, fmt.Errorf("hub: admission query hs_channel: %w", err)
	}
	defer rows.Close()
	out := make(map[string]ChannelSettings)
	for rows.Next() {
		var channel string
		var s ChannelSettings
		if err := rows.Scan(&channel, &s.Priority, &s.ReservedWorkers); err != nil {
			return nil, fmt.Errorf("hub: admission scan hs_channel: %w", err)
		}
		out[channel] = s
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("hub: admission read hs_channel: %w", err)
	}
	return out, nil
}
