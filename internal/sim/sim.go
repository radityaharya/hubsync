package sim

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
)

type Seed uint64

type Config struct {
	Seed        Seed
	Spokes      int           // 0 = derived from seed: 3 + r.IntN(18)
	SimDuration time.Duration // simulated time, default 10m
	Out         io.Writer     // progress + failure report
	// NodeClocks configures per-node clock skew by node id. Unset nodes run on
	// the shared world clock with zero offset, drift and jumps.
	NodeClocks map[string]ClockSkew
}

// ClockSkew configures one node's view of simulated time relative to the
// shared world clock. Offset is a constant skew, Drift is extra skew seconds
// gained per simulated second, and Jumps are one-shot forward (positive) or
// backward (negative) steps applied once the world clock has advanced At past
// the world start.
type ClockSkew struct {
	Offset time.Duration
	Drift  float64
	Jumps  []ClockJump
}

// ClockJump is a scheduled clock step. At is measured from the world start.
type ClockJump struct {
	At    time.Duration
	Delta time.Duration
}

// NodeClock is one node's skewed view of the shared world clock. It implements
// clock.Clock and supports runtime offset/drift changes and forward or
// backward jumps. Offsets and jumps are per node, so changing one node's clock
// never moves any other node.
type NodeClock struct {
	mu       sync.Mutex
	base     *clock.Fake
	start    time.Time
	offset   time.Duration
	drift    float64 // skew seconds per simulated second
	manual   time.Duration
	jumps    []ClockJump
	applied  int
	jumpSum  time.Duration
	worstGap time.Duration
}

func newNodeClock(base *clock.Fake, start time.Time, cfg ClockSkew) *NodeClock {
	jumps := append([]ClockJump(nil), cfg.Jumps...)
	sort.SliceStable(jumps, func(i, j int) bool { return jumps[i].At < jumps[j].At })
	return &NodeClock{
		base:   base,
		start:  start,
		offset: cfg.Offset,
		drift:  cfg.Drift,
		jumps:  jumps,
	}
}

// Now returns the node's skewed simulated time.
func (c *NodeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	baseNow := c.base.Now()
	elapsed := baseNow.Sub(c.start)
	for c.applied < len(c.jumps) && elapsed >= c.jumps[c.applied].At {
		c.jumpSum += c.jumps[c.applied].Delta
		c.applied++
	}
	skew := c.offset + time.Duration(float64(elapsed)*c.drift) + c.manual + c.jumpSum
	if skew < 0 {
		if -skew > c.worstGap {
			c.worstGap = -skew
		}
	} else if skew > c.worstGap {
		c.worstGap = skew
	}
	return baseNow.Add(skew)
}

// Base returns the unskewed shared world clock reading.
func (c *NodeClock) Base() time.Time { return c.base.Now() }

// Offset returns the current skew (node time minus base time). Scheduled,
// not-yet-fired jumps are not included; once a jump fires it is part of the
// cumulative offset.
func (c *NodeClock) Offset() time.Duration {
	return c.Now().Sub(c.base.Now())
}

// SetOffset replaces the constant clock offset.
func (c *NodeClock) SetOffset(d time.Duration) {
	c.mu.Lock()
	c.offset = d
	c.mu.Unlock()
}

// SetDrift replaces the clock drift rate in skew seconds per simulated second.
func (c *NodeClock) SetDrift(perSecond float64) {
	c.mu.Lock()
	c.drift = perSecond
	c.mu.Unlock()
}

// Jump steps the node clock by d (positive forward, negative backward).
func (c *NodeClock) Jump(d time.Duration) {
	c.mu.Lock()
	c.manual += d
	c.mu.Unlock()
}

// SetConfig replaces offset, drift and scheduled jumps and resets any manual
// jumps.
func (c *NodeClock) SetConfig(cfg ClockSkew) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.offset = cfg.Offset
	c.drift = cfg.Drift
	c.manual = 0
	c.jumps = append([]ClockJump(nil), cfg.Jumps...)
	sort.SliceStable(c.jumps, func(i, j int) bool { return c.jumps[i].At < c.jumps[j].At })
	c.applied = 0
	c.jumpSum = 0
}

// MaxSkew returns the largest absolute skew seen on the node clock so far.
func (c *NodeClock) MaxSkew() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.worstGap
}

type Node struct {
	ID    string        // "hub" or "store-NNN"
	Group string        // "hub" | "store"
	Pool  *pgxpool.Pool // nil in the M0 skeleton (no DB yet)
	Clock *NodeClock    // per-node skewed view of the world clock
}

type World struct {
	Seed   Seed
	Rand   *rand.Rand  // math/rand/v2, the only randomness source
	Clock  *clock.Fake // start 2026-01-01T00:00:00Z
	Hub    *Node
	Spokes []*Node
}

// NewWorld builds the deterministic node topology for cfg.Seed. The same seed
// always yields the same spoke count, node IDs and RNG stream.
func NewWorld(cfg Config) *World {
	base := &clock.Fake{
		T: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	start := base.Now()
	w := &World{
		Seed:  cfg.Seed,
		Rand:  rand.New(rand.NewPCG(uint64(cfg.Seed), 0x6873796e63)), //nolint:gosec // deterministic simulator RNG, not security-sensitive
		Clock: base,
		Hub:   &Node{ID: "hub", Group: "hub", Clock: newNodeClock(base, start, cfg.NodeClocks["hub"])},
	}
	n := cfg.Spokes
	if n == 0 {
		n = 3 + w.Rand.IntN(18)
	}
	if n < 0 {
		n = 0
	}
	w.Spokes = make([]*Node, 0, n)
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("store-%03d", i)
		w.Spokes = append(w.Spokes, &Node{
			ID:    id,
			Group: "store",
			Clock: newNodeClock(base, start, cfg.NodeClocks[id]),
		})
	}
	return w
}

// Node returns the node with id ("hub" or a spoke id), or nil.
func (w *World) Node(id string) *Node {
	if w == nil {
		return nil
	}
	if w.Hub != nil && w.Hub.ID == id {
		return w.Hub
	}
	for _, s := range w.Spokes {
		if s != nil && s.ID == id {
			return s
		}
	}
	return nil
}

// ConfigureClock installs a clock skew configuration on an existing node.
func (w *World) ConfigureClock(nodeID string, cfg ClockSkew) error {
	n := w.Node(nodeID)
	if n == nil {
		return fmt.Errorf("sim: node %q not found", nodeID)
	}
	if n.Clock == nil {
		start := w.Clock.Now()
		n.Clock = newNodeClock(w.Clock, start, cfg)
		return nil
	}
	n.Clock.SetConfig(cfg)
	return nil
}

// NodeNow returns a node's current skewed clock time, falling back to the
// shared world clock for an unknown node.
func (w *World) NodeNow(nodeID string) time.Time {
	if n := w.Node(nodeID); n != nil && n.Clock != nil {
		return n.Clock.Now()
	}
	if w != nil && w.Clock != nil {
		return w.Clock.Now()
	}
	return time.Time{}
}

// MaxAbsClockSkew returns the largest absolute current skew between any two
// nodes in the world.
func (w *World) MaxAbsClockSkew() time.Duration {
	nodes := w.allNodes()
	var times []time.Time
	for _, n := range nodes {
		if n.Clock != nil {
			times = append(times, n.Clock.Now())
		}
	}
	if len(times) < 2 {
		return 0
	}
	minT, maxT := times[0], times[0]
	for _, t := range times[1:] {
		if t.Before(minT) {
			minT = t
		}
		if t.After(maxT) {
			maxT = t
		}
	}
	return maxT.Sub(minT)
}

func (w *World) allNodes() []*Node {
	if w == nil {
		return nil
	}
	var out []*Node
	if w.Hub != nil {
		out = append(out, w.Hub)
	}
	for _, s := range w.Spokes {
		if s != nil {
			out = append(out, s)
		}
	}
	return out
}

type Result struct {
	Seed          Seed
	Violations    []Violation
	Err           error
	FaultsFired   int
	FaultsPlanned int
	FaultsMissed  []string
	Faults        []FaultRecord
}

// Run builds the world for cfg and checks every invariant. M0 has no workload
// yet; the invariant checks are stubs.
func Run(ctx context.Context, cfg Config) Result {
	return runWithInvariants(ctx, cfg, NewWorld(cfg), Invariants())
}

func runWithInvariants(ctx context.Context, cfg Config, w *World, invs []Invariant) Result {
	out := cfg.Out
	if out == nil {
		out = io.Discard
	}
	res := Result{Seed: cfg.Seed}
	_, _ = fmt.Fprintf(out, "seed=%d\n", cfg.Seed)

	if err := ctx.Err(); err != nil {
		res.Err = fmt.Errorf("sim: seed %d: %w", cfg.Seed, err)
		return res
	}
	vs, err := checkInvariants(ctx, w, invs)
	res.Violations = vs
	if err != nil {
		res.Err = err
	}
	for _, v := range vs {
		_, _ = fmt.Fprintf(out, "FAIL seed=%d invariant=%s: %s\n", cfg.Seed, v.Invariant, v.Detail)
	}
	return res
}

func checkInvariants(ctx context.Context, w *World, invs []Invariant) ([]Violation, error) {
	var all []Violation
	var errs []error
	for _, inv := range invs {
		if err := ctx.Err(); err != nil {
			errs = append(errs, fmt.Errorf("sim: invariant %s: %w", inv.Name(), err))
			break
		}
		vs, err := inv.Check(ctx, w)
		all = append(all, vs...)
		if err != nil {
			errs = append(errs, fmt.Errorf("sim: invariant %s: %w", inv.Name(), err))
		}
	}
	return all, errors.Join(errs...)
}
