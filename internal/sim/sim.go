package sim

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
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
}

type Node struct {
	ID    string        // "hub" or "store-NNN"
	Group string        // "hub" | "store"
	Pool  *pgxpool.Pool // nil in the M0 skeleton (no DB yet)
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
	w := &World{
		Seed: cfg.Seed,
		Rand: rand.New(rand.NewPCG(uint64(cfg.Seed), 0x6873796e63)), //nolint:gosec // deterministic simulator RNG, not security-sensitive
		Clock: &clock.Fake{
			T: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		},
		Hub: &Node{ID: "hub", Group: "hub"},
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
		w.Spokes = append(w.Spokes, &Node{
			ID:    fmt.Sprintf("store-%03d", i),
			Group: "store",
		})
	}
	return w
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
