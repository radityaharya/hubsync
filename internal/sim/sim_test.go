package sim

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSim_SeedDeterminism(t *testing.T) {
	for _, seed := range []Seed{1, 42, 123456789} {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			a := NewWorld(Config{Seed: seed})
			b := NewWorld(Config{Seed: seed})

			if a.Seed != seed || b.Seed != seed {
				t.Fatalf("seed not stored: %d %d", a.Seed, b.Seed)
			}
			if a.Hub.ID != "hub" || a.Hub.Group != "hub" {
				t.Fatalf("hub = %+v", a.Hub)
			}
			if len(a.Spokes) != len(b.Spokes) {
				t.Fatalf("spokes count differs: %d vs %d", len(a.Spokes), len(b.Spokes))
			}
			for i := range a.Spokes {
				if a.Spokes[i].ID != b.Spokes[i].ID || a.Spokes[i].Group != b.Spokes[i].Group {
					t.Fatalf("spoke %d differs: %+v vs %+v", i, a.Spokes[i], b.Spokes[i])
				}
				if a.Spokes[i].Group != "store" {
					t.Fatalf("spoke group = %q", a.Spokes[i].Group)
				}
			}
			wantStart := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			if !a.Clock.Now().Equal(wantStart) || !b.Clock.Now().Equal(wantStart) {
				t.Fatalf("clock start = %v / %v, want %v", a.Clock.Now(), b.Clock.Now(), wantStart)
			}
			for i := 0; i < 100; i++ {
				ga, gb := a.Rand.Int64N(1<<62), b.Rand.Int64N(1<<62)
				if ga != gb {
					t.Fatalf("draw %d differs: %d vs %d", i, ga, gb)
				}
			}
		})
	}

	t.Run("different seeds differ", func(t *testing.T) {
		a := NewWorld(Config{Seed: 1})
		b := NewWorld(Config{Seed: 2})
		same := true
		for i := 0; i < 100; i++ {
			if a.Rand.Int64N(1<<62) != b.Rand.Int64N(1<<62) {
				same = false
				break
			}
		}
		if same {
			t.Fatal("different seeds produced the same Rand stream")
		}
	})
}

func TestSim_SeedDeterminism_RunOutput(t *testing.T) {
	runSeed := func(seed Seed) string {
		t.Helper()
		var buf bytes.Buffer
		res := Run(context.Background(), Config{Seed: seed, Out: &buf})
		if res.Err != nil {
			t.Fatalf("seed %d: %v", seed, res.Err)
		}
		if len(res.Violations) != 0 {
			t.Fatalf("seed %d: unexpected violations: %v", seed, res.Violations)
		}
		if res.Seed != seed {
			t.Fatalf("result seed = %d, want %d", res.Seed, seed)
		}
		return buf.String()
	}

	for _, seed := range []Seed{7, 42, 999} {
		first := runSeed(seed)
		second := runSeed(seed)
		if first != second {
			t.Fatalf("seed %d output not deterministic:\nfirst:\n%s\nsecond:\n%s", seed, first, second)
		}
		if want := fmt.Sprintf("seed=%d\n", seed); !strings.Contains(first, want) {
			t.Fatalf("output %q does not contain %q", first, want)
		}
	}

	if runSeed(1) == runSeed(2) {
		t.Fatal("different seeds produced identical run output")
	}
}

func TestSim_SpokesDerivedFromSeed(t *testing.T) {
	counts := map[int]bool{}
	for seed := Seed(1); seed <= 200; seed++ {
		w := NewWorld(Config{Seed: seed})
		n := len(w.Spokes)
		if n < 3 || n > 20 {
			t.Fatalf("seed %d: spokes = %d, want 3..20", seed, n)
		}
		counts[n] = true

		w2 := NewWorld(Config{Seed: seed})
		if len(w2.Spokes) != n {
			t.Fatalf("seed %d: spokes not derived only from seed: %d vs %d", seed, n, len(w2.Spokes))
		}
		seen := map[string]bool{w.Hub.ID: true}
		for _, s := range w.Spokes {
			if s.ID == "" || seen[s.ID] {
				t.Fatalf("seed %d: duplicate or empty spoke ID %q", seed, s.ID)
			}
			seen[s.ID] = true
		}
	}
	if len(counts) < 2 {
		t.Fatalf("spoke counts never varied across seeds: %v", counts)
	}

	t.Run("override", func(t *testing.T) {
		w := NewWorld(Config{Seed: 42, Spokes: 5})
		if len(w.Spokes) != 5 {
			t.Fatalf("spokes = %d, want 5", len(w.Spokes))
		}
	})
}

func TestSim_InvariantNames(t *testing.T) {
	want := []string{
		"I1_spoke_rows_on_hub",
		"I2_hub_rows_on_spokes",
		"I3_shared_tables_identical",
		"I4_commit_order_whole_txn",
		"I5_no_stuck_batch",
		"I6_conflict_log_explains_lww",
		"I7_old_partitions_droppable",
		"I8_lww_convergence",
	}
	invs := Invariants()
	if len(invs) != len(want) {
		t.Fatalf("got %d invariants, want %d", len(invs), len(want))
	}
	seen := map[string]bool{}
	w := NewWorld(Config{Seed: 1})
	for i, inv := range invs {
		if inv.Name() != want[i] {
			t.Fatalf("invariant %d = %q, want %q", i, inv.Name(), want[i])
		}
		if seen[inv.Name()] {
			t.Fatalf("duplicate invariant %q", inv.Name())
		}
		seen[inv.Name()] = true
		vs, err := inv.Check(context.Background(), w)
		if err != nil {
			t.Fatalf("%s: %v", inv.Name(), err)
		}
		if len(vs) != 0 {
			t.Fatalf("%s: M0 stub returned violations: %v", inv.Name(), vs)
		}
	}
}

type fakeInvariant struct {
	name  string
	vs    []Violation
	err   error
	calls *int
}

func (f fakeInvariant) Name() string { return f.name }

func (f fakeInvariant) Check(ctx context.Context, w *World) ([]Violation, error) {
	if f.calls != nil {
		*f.calls++
	}
	return f.vs, f.err
}

func TestSim_CheckerRunsAllAndAggregates(t *testing.T) {
	calls := 0
	sentinelA := errors.New("boom A")
	sentinelB := errors.New("boom B")
	invs := []Invariant{
		fakeInvariant{name: "A", calls: &calls},
		fakeInvariant{name: "B", calls: &calls, vs: []Violation{{Invariant: "B", Detail: "bad"}}},
		fakeInvariant{name: "C", calls: &calls, err: sentinelA},
		fakeInvariant{name: "D", calls: &calls, vs: []Violation{{Invariant: "D", Detail: "worse"}}, err: sentinelB},
	}
	w := NewWorld(Config{Seed: 1})
	vs, err := checkInvariants(context.Background(), w, invs)
	if calls != len(invs) {
		t.Fatalf("called %d invariants, want %d", calls, len(invs))
	}
	if len(vs) != 2 || vs[0].Invariant != "B" || vs[1].Invariant != "D" {
		t.Fatalf("violations = %v", vs)
	}
	if !errors.Is(err, sentinelA) || !errors.Is(err, sentinelB) {
		t.Fatalf("error = %v, want both sentinels", err)
	}
	if !strings.Contains(err.Error(), "C") || !strings.Contains(err.Error(), "D") {
		t.Fatalf("error %q does not name the failing invariants", err)
	}

	t.Run("all seven stubs run", func(t *testing.T) {
		var buf bytes.Buffer
		res := runWithInvariants(context.Background(), Config{Seed: 5, Out: &buf}, w, Invariants())
		if res.Err != nil || len(res.Violations) != 0 {
			t.Fatalf("stub run failed: %+v", res)
		}
	})

	t.Run("failure report", func(t *testing.T) {
		var buf bytes.Buffer
		res := runWithInvariants(context.Background(), Config{Seed: 9, Out: &buf}, w, []Invariant{
			fakeInvariant{name: "I1_spoke_rows_on_hub", vs: []Violation{{Invariant: "I1_spoke_rows_on_hub", Detail: "missing row"}}},
		})
		if len(res.Violations) != 1 {
			t.Fatalf("violations = %v", res.Violations)
		}
		want := "FAIL seed=9 invariant=I1_spoke_rows_on_hub: missing row"
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("output %q does not contain %q", buf.String(), want)
		}
	})
}

func TestSim_NoWallClockOrGlobalRand(t *testing.T) {
	forbidden := []string{"time.Now(", "rand.Intn(", "rand.Int(", `"math/rand"`}
	var files []string
	err := filepath.WalkDir(".", func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		files = append(files, path)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range files {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		src := string(b)
		for _, f := range forbidden {
			if strings.Contains(src, f) {
				t.Errorf("%s contains forbidden %q", path, f)
			}
		}
	}
}

func TestSim_NodeClocksOffsetDriftAndJumps(t *testing.T) {
	cfg := ClockSkew{
		Offset: 500 * time.Millisecond,
		Drift:  0.01, // 1s per 100 simulated seconds
		Jumps: []ClockJump{
			{At: 30 * time.Second, Delta: 5 * time.Second},
			{At: 60 * time.Second, Delta: -20 * time.Second},
		},
	}
	w := NewWorld(Config{Seed: 1, Spokes: 2, NodeClocks: map[string]ClockSkew{
		"store-001": cfg,
		"store-002": {Offset: -1 * time.Second},
	}})
	hub := w.Hub.Clock
	s1 := w.Spokes[0].Clock
	s2 := w.Spokes[1].Clock
	_ = hub.Offset()

	check := func(label string, wantHub, want1, want2 time.Duration) {
		t.Helper()
		now := w.Clock.Now()
		if got := hub.Now().Sub(now); got != wantHub {
			t.Fatalf("%s: hub skew = %s, want %s", label, got, wantHub)
		}
		if got := s1.Now().Sub(now); got != want1 {
			t.Fatalf("%s: store-001 skew = %s, want %s", label, got, want1)
		}
		if got := s2.Now().Sub(now); got != want2 {
			t.Fatalf("%s: store-002 skew = %s, want %s", label, got, want2)
		}
	}

	check("start", 0, 500*time.Millisecond, -1*time.Second)
	w.Clock.Advance(30 * time.Second)
	// drift = 0.3s, first jump +5s
	check("after 30s and first jump", 0, 500*time.Millisecond+300*time.Millisecond+5*time.Second, -1*time.Second)
	w.Clock.Advance(30 * time.Second)
	// drift = 0.6s, first +5s and second -20s
	check("after 60s and backward jump", 0, 500*time.Millisecond+600*time.Millisecond+5*time.Second-20*time.Second, -1*time.Second)

	// Runtime changes only affect the chosen node.
	s2.SetOffset(2 * time.Second)
	s2.SetDrift(0.02)
	s2.Jump(-500 * time.Millisecond)
	w.Clock.Advance(10 * time.Second)
	// s2: offset 2s + drift 70s*0.02=1.4s + manual -0.5s = 2.9s
	check("runtime reconfig", 0, 500*time.Millisecond+700*time.Millisecond+5*time.Second-20*time.Second, 2900*time.Millisecond)

	if err := w.ConfigureClock("nope", cfg); err == nil {
		t.Fatal("ConfigureClock unknown node succeeded")
	}
	if err := w.ConfigureClock("store-002", ClockSkew{}); err != nil {
		t.Fatalf("ConfigureClock: %v", err)
	}
	if got := s2.Now().Sub(w.Clock.Now()); got != 0 {
		t.Fatalf("reconfigured store-002 skew = %s, want 0", got)
	}
	if got := w.NodeNow("store-001").Sub(w.Clock.Now()); got != s1.Now().Sub(w.Clock.Now()) {
		t.Fatalf("NodeNow mismatch: %s", got)
	}
	if w.Node("hub") == nil || w.Node("store-001") == nil || w.Node("missing") != nil {
		t.Fatal("World.Node lookup failed")
	}
	if got := w.MaxAbsClockSkew(); got <= LWWClockSkewBound {
		t.Fatalf("MaxAbsClockSkew = %s, want > %s", got, LWWClockSkewBound)
	}
}
