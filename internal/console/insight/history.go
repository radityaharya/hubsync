package insight

import (
	"fmt"
	"math"
	"sort"
	"sync"
	"time"
	"unsafe"

	"hubsync/internal/console/dto"
)

const (
	fineStep        = 15 * time.Second
	fineWindowHours = 6
	fineCap         = int(fineWindowHours * time.Hour / fineStep) // 1440

	coarseStep = time.Minute
	coarseCap  = int(7 * 24 * time.Hour / coarseStep) // 10080

	maxTrackedSpokes = 500
	maxAnnotations   = 4096
	annotationWindow = 7 * 24 * time.Hour
)

var nan32 = float32(math.NaN())

type fleetBucket struct {
	t       int64 // bucket start, unix seconds UTC
	median  float64
	p99     float64
	failing float64
	behind  float64
	n       int32 // samples merged (coarse buckets average over the minute)
}

type spokePoint struct {
	send float32
	recv float32
}

type spokeSeries struct {
	fine   []spokePoint
	coarse []spokePoint
}

// Memory implements dto.History in memory. Recent 6 h keep 15 s buckets and
// 7 d keep 1 min buckets (averaged), bounded to maxTrackedSpokes per-spoke
// series so the footprint stays under 60 MB at 500 spokes. It is safe for
// concurrent use and restarts empty with the process.
type Memory struct {
	mu sync.Mutex

	fineFleet   []fleetBucket
	fineStart   int
	fineLen     int
	coarseFleet []fleetBucket
	coarseStart int
	coarseLen   int

	spokes map[string]*spokeSeries

	annotations []dto.Annotation
	latest      time.Time

	havePrev   bool
	prevConfig int64
	prevStates map[string]string
}

// NewMemory returns an empty bounded in-memory history.
func NewMemory() *Memory {
	return &Memory{
		fineFleet:   make([]fleetBucket, fineCap),
		coarseFleet: make([]fleetBucket, coarseCap),
		spokes:      make(map[string]*spokeSeries),
		prevStates:  make(map[string]string),
	}
}

func newSpokeSeries() *spokeSeries {
	s := &spokeSeries{
		fine:   make([]spokePoint, fineCap),
		coarse: make([]spokePoint, coarseCap),
	}
	nan := spokePoint{send: nan32, recv: nan32}
	for i := range s.fine {
		s.fine[i] = nan
	}
	for i := range s.coarse {
		s.coarse[i] = nan
	}
	return s
}

func ringIndex(start, n, capacity, i int) int {
	return (start + i) % capacity
}

func ringAppend(start, n, capacity int) (idx, newStart, newN int) {
	if n < capacity {
		return (start + n) % capacity, start, n + 1
	}
	return start, (start + 1) % capacity, n
}

func (m *Memory) lastFineT() int64 {
	return m.fineFleet[ringIndex(m.fineStart, m.fineLen, fineCap, m.fineLen-1)].t
}

// Record stores one fleet snapshot: a 15 s fine bucket, a 1 min coarse bucket
// averaged over the minute, per-spoke lag series, and annotations for a config
// version change or a spoke that starts failing.
func (m *Memory) Record(s dto.FleetSnapshot) {
	if s.At.IsZero() {
		return
	}
	at := s.At.UTC()
	median, p99, failing, behind := aggregateSnapshot(s)
	fineT := at.Truncate(fineStep).Unix()
	coarseT := at.Truncate(coarseStep).Unix()

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.fineLen > 0 && fineT < m.lastFineT() {
		// Out-of-order sample: ignore so bucket timestamps stay ordered.
		return
	}

	m.annotateLocked(s, at)

	for _, sp := range s.Spokes {
		if _, ok := m.spokes[sp.ID]; ok {
			continue
		}
		if len(m.spokes) >= maxTrackedSpokes {
			continue
		}
		m.spokes[sp.ID] = newSpokeSeries()
	}

	// Fine bucket: replace when several samples land in one 15 s bucket.
	var fineIdx int
	if m.fineLen == 0 || fineT > m.lastFineT() {
		var idx int
		idx, m.fineStart, m.fineLen = ringAppend(m.fineStart, m.fineLen, fineCap)
		fineIdx = idx
		m.fineFleet[idx] = fleetBucket{t: fineT}
		nan := spokePoint{send: nan32, recv: nan32}
		for _, ss := range m.spokes {
			ss.fine[idx] = nan
		}
	} else {
		fineIdx = ringIndex(m.fineStart, m.fineLen, fineCap, m.fineLen-1)
	}
	fb := &m.fineFleet[fineIdx]
	fb.median = median
	fb.p99 = p99
	fb.failing = failing
	fb.behind = behind
	fb.n = 1
	for _, sp := range s.Spokes {
		ss := m.spokes[sp.ID]
		if ss == nil {
			continue
		}
		send := nan32
		if sp.LagSendSeconds != nil {
			send = float32(*sp.LagSendSeconds)
		}
		ss.fine[fineIdx] = spokePoint{
			send: send,
			recv: float32(sp.LagReceiveSeconds),
		}
	}

	// Coarse bucket: running mean over the minute, max for failing/behind.
	coarseIdx := -1
	merge := false
	if m.coarseLen > 0 {
		li := ringIndex(m.coarseStart, m.coarseLen, coarseCap, m.coarseLen-1)
		lt := m.coarseFleet[li].t
		switch {
		case coarseT == lt:
			coarseIdx = li
			merge = true
		case coarseT < lt:
			// Older than the newest coarse bucket (should not happen after the
			// fine ordering check); skip the coarse update.
		default:
		}
	}
	if coarseIdx < 0 && !merge {
		if m.coarseLen > 0 {
			li := ringIndex(m.coarseStart, m.coarseLen, coarseCap, m.coarseLen-1)
			if coarseT < m.coarseFleet[li].t {
				goto doneCoarse
			}
		}
		var idx int
		idx, m.coarseStart, m.coarseLen = ringAppend(m.coarseStart, m.coarseLen, coarseCap)
		coarseIdx = idx
		m.coarseFleet[idx] = fleetBucket{
			t:       coarseT,
			median:  median,
			p99:     p99,
			failing: failing,
			behind:  behind,
			n:       1,
		}
		nan := spokePoint{send: nan32, recv: nan32}
		for _, ss := range m.spokes {
			ss.coarse[idx] = nan
		}
		for _, sp := range s.Spokes {
			ss := m.spokes[sp.ID]
			if ss == nil {
				continue
			}
			send := nan32
			if sp.LagSendSeconds != nil {
				send = float32(*sp.LagSendSeconds)
			}
			ss.coarse[idx] = spokePoint{
				send: send,
				recv: float32(sp.LagReceiveSeconds),
			}
		}
	} else if merge {
		cf := &m.coarseFleet[coarseIdx]
		cf.n++
		n := float64(cf.n)
		cf.median += (median - cf.median) / n
		cf.p99 += (p99 - cf.p99) / n
		if failing > cf.failing {
			cf.failing = failing
		}
		if behind > cf.behind {
			cf.behind = behind
		}
		for _, sp := range s.Spokes {
			ss := m.spokes[sp.ID]
			if ss == nil {
				continue
			}
			p := &ss.coarse[coarseIdx]
			recv := float32(sp.LagReceiveSeconds)
			if math.IsNaN(float64(p.recv)) {
				p.recv = recv
			} else {
				p.recv += (recv - p.recv) / float32(n)
			}
			if sp.LagSendSeconds != nil {
				send := float32(*sp.LagSendSeconds)
				if math.IsNaN(float64(p.send)) {
					p.send = send
				} else {
					p.send += (send - p.send) / float32(n)
				}
			}
		}
	}

doneCoarse:
	if m.latest.IsZero() || at.After(m.latest) {
		m.latest = at
	}
}

func aggregateSnapshot(s dto.FleetSnapshot) (median, p99, failing, behind float64) {
	lags := make([]float64, 0, len(s.Spokes))
	for _, sp := range s.Spokes {
		lags = append(lags, sp.LagSeconds)
		switch {
		case behindState(sp.State):
			behind++
		case sp.State == dto.StateFailing:
			failing++
		}
	}
	sort.Float64s(lags)
	return medianOfSorted(lags), p99OfSorted(lags), failing, behind
}

func (m *Memory) annotateLocked(s dto.FleetSnapshot, at time.Time) {
	if m.havePrev && s.ConfigVersion != m.prevConfig {
		m.appendAnnotationLocked(dto.Annotation{
			T:     at.Unix(),
			Label: fmt.Sprintf("config v%d", s.ConfigVersion),
			Kind:  "config",
		})
	}
	for _, sp := range s.Spokes {
		prev, seen := m.prevStates[sp.ID]
		if sp.State == dto.StateFailing && (!seen || prev != dto.StateFailing) {
			m.appendAnnotationLocked(dto.Annotation{
				T:     at.Unix(),
				Label: sp.ID + " failing",
				Kind:  "failing",
			})
		}
		m.prevStates[sp.ID] = sp.State
	}
	m.prevConfig = s.ConfigVersion
	m.havePrev = true
	cutoff := at.Add(-annotationWindow).Unix()
	kept := m.annotations[:0]
	for _, a := range m.annotations {
		if a.T >= cutoff {
			kept = append(kept, a)
		}
	}
	if len(kept) > maxAnnotations {
		kept = kept[len(kept)-maxAnnotations:]
	}
	m.annotations = kept
}

func (m *Memory) appendAnnotationLocked(a dto.Annotation) {
	m.annotations = append(m.annotations, a)
}

// Since returns the oldest bucket still held, or the zero time when empty.
func (m *Memory) Since() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.coarseLen == 0 {
		return time.Time{}
	}
	return time.Unix(m.coarseFleet[m.coarseStart].t, 0).UTC()
}

func (m *Memory) eachBucketLocked(r dto.Range, fn func(idx int, b *fleetBucket, spokeOf func(*spokeSeries) *spokePoint)) {
	dur, err := rangeDuration(r)
	if err != nil || m.latest.IsZero() {
		return
	}
	cutoff := m.latest.Add(-dur).Unix()
	if dur <= fineWindowHours*time.Hour {
		for i := 0; i < m.fineLen; i++ {
			idx := ringIndex(m.fineStart, m.fineLen, fineCap, i)
			b := &m.fineFleet[idx]
			if b.t < cutoff {
				continue
			}
			fn(idx, b, func(ss *spokeSeries) *spokePoint { return &ss.fine[idx] })
		}
		return
	}
	for i := 0; i < m.coarseLen; i++ {
		idx := ringIndex(m.coarseStart, m.coarseLen, coarseCap, i)
		b := &m.coarseFleet[idx]
		if b.t < cutoff {
			continue
		}
		fn(idx, b, func(ss *spokeSeries) *spokePoint { return &ss.coarse[idx] })
	}
}

// Lag returns the fleet median and p99 lag per bucket.
func (m *Memory) Lag(r dto.Range) (median, p99 []dto.Point) {
	median = []dto.Point{}
	p99 = []dto.Point{}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.eachBucketLocked(r, func(_ int, b *fleetBucket, _ func(*spokeSeries) *spokePoint) {
		median = append(median, dto.Point{T: b.t, V: b.median})
		p99 = append(p99, dto.Point{T: b.t, V: b.p99})
	})
	return median, p99
}

// Counts returns the failing and behind spoke counts per bucket.
func (m *Memory) Counts(r dto.Range) (failing, behind []dto.Point) {
	failing = []dto.Point{}
	behind = []dto.Point{}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.eachBucketLocked(r, func(_ int, b *fleetBucket, _ func(*spokeSeries) *spokePoint) {
		failing = append(failing, dto.Point{T: b.t, V: b.failing})
		behind = append(behind, dto.Point{T: b.t, V: b.behind})
	})
	return failing, behind
}

// SpokeLag returns one spoke's total (worst direction), send and receive lag.
func (m *Memory) SpokeLag(id string, r dto.Range) (total, send, receive []dto.Point) {
	total = []dto.Point{}
	send = []dto.Point{}
	receive = []dto.Point{}
	m.mu.Lock()
	defer m.mu.Unlock()
	ss := m.spokes[id]
	if ss == nil {
		return total, send, receive
	}
	m.eachBucketLocked(r, func(_ int, b *fleetBucket, spokeOf func(*spokeSeries) *spokePoint) {
		p := spokeOf(ss)
		if math.IsNaN(float64(p.recv)) {
			return
		}
		rc := float64(p.recv)
		receive = append(receive, dto.Point{T: b.t, V: rc})
		worst := rc
		if !math.IsNaN(float64(p.send)) {
			s := float64(p.send)
			send = append(send, dto.Point{T: b.t, V: s})
			if s > worst {
				worst = s
			}
		}
		total = append(total, dto.Point{T: b.t, V: worst})
	})
	return total, send, receive
}

// Annotations returns config changes and spokes that started failing in range.
func (m *Memory) Annotations(r dto.Range) []dto.Annotation {
	out := []dto.Annotation{}
	dur, err := rangeDuration(r)
	if err != nil {
		return out
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.latest.IsZero() {
		return out
	}
	cutoff := m.latest.Add(-dur).Unix()
	for _, a := range m.annotations {
		if a.T >= cutoff {
			out = append(out, a)
		}
	}
	return out
}

// EstimatedBytes estimates the retained memory of the history rings, spokes
// and annotations. It is used by tests to hold the 500-spoke budget.
func (m *Memory) EstimatedBytes() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	total := int64(len(m.fineFleet)+len(m.coarseFleet)) * int64(unsafe.Sizeof(fleetBucket{}))
	spokeBytes := int64(fineCap+coarseCap) * int64(unsafe.Sizeof(spokePoint{}))
	for id := range m.spokes {
		total += spokeBytes + int64(len(id)) + 64
	}
	total += int64(cap(m.annotations)) * int64(unsafe.Sizeof(dto.Annotation{}))
	return total
}
