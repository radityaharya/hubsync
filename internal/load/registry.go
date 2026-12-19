// Package load implements the hub-side snapshot load registry (held snapshot
// transactions, load ids and TTL release) and helpers shared by the hub load
// endpoints and the agent loader.
package load

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"hubsync/internal/clock"
)

const (
	defaultTTL               = 30 * time.Minute
	defaultMaxConcurrent     = 2
	defaultFinishedRetention = time.Minute
)

// ErrBusy is returned by Registry.Begin when max_concurrent_loads is reached.
var ErrBusy = errors.New("load: too many concurrent loads")

// ErrNotFound is returned when a load session is unknown, expired or belongs
// to another node.
var ErrNotFound = errors.New("load: session not found")

// Releaser rolls back and releases one held snapshot connection.
type Releaser interface {
	Release(ctx context.Context)
}

// BeginSpec is the data needed to open a load session.
type BeginSpec struct {
	NodeID   string
	Snapshot string
	Channels map[string]int64
	Tables   map[string]string // table -> route filter
}

// Session is one active load. The exported fields are immutable after Begin.
type Session struct {
	ID        string
	NodeID    string
	Snapshot  string
	Channels  map[string]int64
	Tables    map[string]string
	IssuedAt  time.Time
	ExpiresAt time.Time

	rel          Releaser
	once         sync.Once
	finishMu     sync.Mutex
	streamActive atomic.Bool
}

// TryAcquireStream reserves the single active table stream slot for this
// session. The returned release function is idempotent and safe to call
// concurrently.
func (s *Session) TryAcquireStream() (release func(), ok bool) {
	if s == nil {
		return nil, false
	}
	if !s.streamActive.CompareAndSwap(false, true) {
		return nil, false
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			s.streamActive.Store(false)
		})
	}, true
}

func (s *Session) release(ctx context.Context) {
	if s == nil {
		return
	}
	s.once.Do(func() {
		if s.rel != nil {
			s.rel.Release(ctx)
		}
	})
}

type finishedRecord struct {
	nodeID string
	at     time.Time
}

// RegistryOptions configures a Registry.
type RegistryOptions struct {
	Clock             clock.Clock
	TTL               time.Duration // default 30 min
	MaxConcurrent     int           // default 2
	NewID             func() (string, error)
	SweepInterval     time.Duration // default derived from TTL
	FinishedRetention time.Duration // default 1 min
}

// Registry holds active load sessions keyed by load_id. It is safe for
// concurrent use.
type Registry struct {
	clk      clock.Clock
	ttl      time.Duration
	max      int
	newID    func() (string, error)
	sweep    time.Duration
	finished time.Duration

	mu       sync.Mutex
	sessions map[string]*Session
	done     map[string]finishedRecord
}

// NewRegistry builds a Registry with defaults for zero-valued options.
func NewRegistry(o RegistryOptions) *Registry {
	clk := o.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	ttl := o.TTL
	if ttl <= 0 {
		ttl = defaultTTL
	}
	max := o.MaxConcurrent
	if max <= 0 {
		max = defaultMaxConcurrent
	}
	newID := o.NewID
	if newID == nil {
		newID = NewRandomID
	}
	sweep := o.SweepInterval
	if sweep <= 0 {
		sweep = defaultSweep(ttl)
	}
	fin := o.FinishedRetention
	if fin <= 0 {
		fin = defaultFinishedRetention
	}
	return &Registry{
		clk:      clk,
		ttl:      ttl,
		max:      max,
		newID:    newID,
		sweep:    sweep,
		finished: fin,
		sessions: make(map[string]*Session),
		done:     make(map[string]finishedRecord),
	}
}

func defaultSweep(ttl time.Duration) time.Duration {
	s := ttl / 4
	if s > 10*time.Second {
		s = 10 * time.Second
	}
	if s < 5*time.Millisecond {
		s = 5 * time.Millisecond
	}
	return s
}

// Begin registers a new session for spec and returns it. If the node already
// has an active session it is replaced and released (a restarted load). When
// max_concurrent_loads loads other than this node's previous one are active,
// Begin returns ErrBusy and leaves the existing session untouched.
func (r *Registry) Begin(ctx context.Context, spec BeginSpec, rel Releaser) (*Session, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("load: begin: %w", err)
	}
	id, err := r.newID()
	if err != nil {
		return nil, fmt.Errorf("load: generate load_id: %w", err)
	}
	if id == "" {
		return nil, errors.New("load: empty load_id")
	}

	channels := make(map[string]int64, len(spec.Channels))
	for k, v := range spec.Channels {
		channels[k] = v
	}
	tables := make(map[string]string, len(spec.Tables))
	for k, v := range spec.Tables {
		tables[k] = v
	}
	now := r.clk.Now()
	sess := &Session{
		ID:        id,
		NodeID:    spec.NodeID,
		Snapshot:  spec.Snapshot,
		Channels:  channels,
		Tables:    tables,
		IssuedAt:  now,
		ExpiresAt: now.Add(r.ttl),
		rel:       rel,
	}

	r.mu.Lock()
	var old *Session
	for sid, s := range r.sessions {
		if s.NodeID == spec.NodeID {
			old = s
			delete(r.sessions, sid)
			break
		}
	}
	if len(r.sessions) >= r.max {
		if old != nil {
			r.sessions[old.ID] = old
		}
		r.mu.Unlock()
		return nil, ErrBusy
	}
	if _, dup := r.sessions[id]; dup {
		if old != nil {
			r.sessions[old.ID] = old
		}
		r.mu.Unlock()
		return nil, fmt.Errorf("load: duplicate load_id %q", id)
	}
	r.sessions[id] = sess
	r.mu.Unlock()

	if old != nil {
		old.release(context.WithoutCancel(ctx))
	}
	return sess, nil
}

// Lookup returns the active session loadID for nodeID. An expired session is
// removed and released and Lookup returns ErrNotFound.
func (r *Registry) Lookup(ctx context.Context, loadID, nodeID string) (*Session, error) {
	r.mu.Lock()
	s, ok := r.sessions[loadID]
	if !ok || s.NodeID != nodeID {
		r.mu.Unlock()
		return nil, ErrNotFound
	}
	if !r.clk.Now().Before(s.ExpiresAt) {
		delete(r.sessions, loadID)
		r.mu.Unlock()
		s.release(context.WithoutCancel(ctx))
		return nil, ErrNotFound
	}
	r.mu.Unlock()
	return s, nil
}

// Complete removes and releases the active session for loadID and records it
// as finished for one minute. Completing an already-finished load within the
// window is a no-op success; an unknown or expired load returns ErrNotFound.
func (r *Registry) Complete(ctx context.Context, loadID, nodeID string) error {
	now := r.clk.Now()
	r.mu.Lock()
	s, ok := r.sessions[loadID]
	if ok {
		if s.NodeID != nodeID {
			r.mu.Unlock()
			return ErrNotFound
		}
		delete(r.sessions, loadID)
		r.done[loadID] = finishedRecord{nodeID: nodeID, at: now}
		r.mu.Unlock()
		s.release(ctx)
		return nil
	}
	if rec, found := r.done[loadID]; found && now.Before(rec.at.Add(r.finished)) {
		if rec.nodeID != nodeID {
			r.mu.Unlock()
			return ErrNotFound
		}
		r.mu.Unlock()
		return nil
	}
	r.mu.Unlock()
	return ErrNotFound
}

// Abort removes and releases the active session loadID for nodeID without
// recording it as finished. It is a no-op if the session is already gone or
// belongs to another node.
func (r *Registry) Abort(ctx context.Context, loadID, nodeID string) {
	r.mu.Lock()
	s, ok := r.sessions[loadID]
	if !ok || s.NodeID != nodeID {
		r.mu.Unlock()
		return
	}
	delete(r.sessions, loadID)
	r.mu.Unlock()
	s.release(ctx)
}

// Finish runs fn for the active session loadID belonging to nodeID, serialized
// per session. If loadID was already completed within the idempotency window,
// Finish returns nil without calling fn. When fn returns nil, Finish completes
// and releases the session and records it as finished. When fn returns an
// error, Finish returns it without marking the session finished.
func (r *Registry) Finish(ctx context.Context, loadID, nodeID string, fn func(*Session) error) error {
	s, err := r.Lookup(ctx, loadID, nodeID)
	if err != nil {
		if errors.Is(err, ErrNotFound) && r.Finished(loadID, nodeID) {
			return nil
		}
		return err
	}
	s.finishMu.Lock()
	defer s.finishMu.Unlock()
	if r.Finished(loadID, nodeID) {
		return nil
	}
	if _, err := r.Lookup(ctx, loadID, nodeID); err != nil {
		return err
	}
	if err := fn(s); err != nil {
		return err
	}
	if err := r.Complete(context.WithoutCancel(ctx), loadID, nodeID); err != nil && errors.Is(err, ErrNotFound) {
		now := r.clk.Now()
		r.mu.Lock()
		r.done[loadID] = finishedRecord{nodeID: nodeID, at: now}
		r.mu.Unlock()
	}
	return nil
}

// Finished reports whether loadID was completed for nodeID within the
// idempotency window.
func (r *Registry) Finished(loadID, nodeID string) bool {
	now := r.clk.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.done[loadID]
	if !ok {
		return false
	}
	if !now.Before(rec.at.Add(r.finished)) {
		delete(r.done, loadID)
		return false
	}
	return rec.nodeID == nodeID
}

// Sweep releases expired sessions and forgets old finish records.
func (r *Registry) Sweep(ctx context.Context) {
	now := r.clk.Now()
	var expired []*Session
	r.mu.Lock()
	for id, s := range r.sessions {
		if !now.Before(s.ExpiresAt) {
			delete(r.sessions, id)
			expired = append(expired, s)
		}
	}
	for id, rec := range r.done {
		if !now.Before(rec.at.Add(r.finished)) {
			delete(r.done, id)
		}
	}
	r.mu.Unlock()
	for _, s := range expired {
		s.release(context.WithoutCancel(ctx))
	}
}

// Run is the registry janitor: it calls Sweep periodically until ctx ends.
func (r *Registry) Run(ctx context.Context) {
	t := time.NewTicker(r.sweep)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.Sweep(ctx)
		}
	}
}

// Shutdown releases every active session. It is meant for server shutdown.
func (r *Registry) Shutdown(ctx context.Context) {
	var active []*Session
	r.mu.Lock()
	for id, s := range r.sessions {
		delete(r.sessions, id)
		active = append(active, s)
	}
	r.mu.Unlock()
	for _, s := range active {
		s.release(ctx)
	}
}
