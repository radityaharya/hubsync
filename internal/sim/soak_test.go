package sim

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"hubsync/internal/clock"
)

// fakeSoakEnv is an in-memory soakEnv for schedule and failure tests. It never
// touches Postgres and records the planned work of each epoch.
type fakeSoakEnv struct {
	world *World
	clk   *clock.Fake

	prepareErr   error
	prepareCalls int

	runCalls       int
	quiesceCalls   int
	invariantCalls int
	cleaned        bool

	runOps    [][]WorkloadOp
	runFaults [][]faultPlan

	runErr           map[int]error
	quiesceViolation map[int]Violation
	violations       map[int][]Violation
	faults           func(call int) []FaultRecord

	runWork     time.Duration
	quiesceWork time.Duration
	current     FaultReport
}

func (f *fakeSoakEnv) soakWorld() *World { return f.world }

func (f *fakeSoakEnv) soakPrepare(context.Context) error {
	f.prepareCalls++
	return f.prepareErr
}

func (f *fakeSoakEnv) soakRunEpoch(_ context.Context, ops []WorkloadOp, faults []faultPlan) error {
	f.runCalls++
	call := f.runCalls
	f.runOps = append(f.runOps, append([]WorkloadOp(nil), ops...))
	f.runFaults = append(f.runFaults, append([]faultPlan(nil), faults...))
	var recs []FaultRecord
	if f.faults != nil {
		recs = f.faults(call)
	} else {
		recs = []FaultRecord{{Kind: faultHoldTx, Fired: true}}
	}
	f.current = FaultReport{Records: append([]FaultRecord(nil), recs...)}
	if f.clk != nil && f.runWork > 0 {
		f.clk.Advance(f.runWork)
	}
	if f.runErr != nil {
		if err := f.runErr[call]; err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeSoakEnv) soakQuiesce(context.Context, time.Duration) (*Violation, error) {
	f.quiesceCalls++
	call := f.quiesceCalls
	if f.clk != nil && f.quiesceWork > 0 {
		f.clk.Advance(f.quiesceWork)
	}
	if f.quiesceViolation != nil {
		if v, ok := f.quiesceViolation[call]; ok {
			vv := v
			return &vv, nil
		}
	}
	return nil, nil
}

func (f *fakeSoakEnv) soakCheckInvariants(context.Context) ([]Violation, error) {
	f.invariantCalls++
	return f.violations[f.invariantCalls], nil
}

func (f *fakeSoakEnv) soakFaults() FaultReport {
	return FaultReport{Records: append([]FaultRecord(nil), f.current.Records...)}
}

func (f *fakeSoakEnv) soakCleanup() { f.cleaned = true }

func newFakeSoakHooks(cfg *SoakConfig, env *fakeSoakEnv, fc *clock.Fake, stats func() (int64, int)) soakHooks {
	return soakHooks{
		newEnv: func(norm SoakConfig) (soakEnv, error) {
			*cfg = norm
			env.world = NewWorld(Config{Seed: norm.Seed, Spokes: norm.Spokes, SimDuration: norm.Duration})
			env.clk = fc
			return env, nil
		},
		clock:   fc,
		sleeper: clock.FakeSleeper{C: fc},
		stats:   stats,
	}
}

func TestSoak_ConfigDefaults(t *testing.T) {
	cfg, err := normalizeSoakConfig(SoakConfig{})
	if err != nil {
		t.Fatalf("normalizeSoakConfig: %v", err)
	}
	if cfg.Spokes != 20 {
		t.Errorf("Spokes = %d, want 20", cfg.Spokes)
	}
	if cfg.Duration != 72*time.Hour {
		t.Errorf("Duration = %s, want 72h", cfg.Duration)
	}
	if cfg.Epoch != time.Hour {
		t.Errorf("Epoch = %s, want 1h", cfg.Epoch)
	}
	if cfg.NightInterval != 24*time.Hour {
		t.Errorf("NightInterval = %s, want 24h", cfg.NightInterval)
	}
	if cfg.FaultInterval != 15*time.Minute {
		t.Errorf("FaultInterval = %s, want 15m", cfg.FaultInterval)
	}
	if cfg.QuiesceTimeout != simQuiesceTimeout {
		t.Errorf("QuiesceTimeout = %s, want %s", cfg.QuiesceTimeout, simQuiesceTimeout)
	}
	if cfg.MinFiredRatio != DefaultMinFiredRatio {
		t.Errorf("MinFiredRatio = %v, want %v", cfg.MinFiredRatio, DefaultMinFiredRatio)
	}
	if cfg.Out == nil {
		t.Error("Out = nil, want io.Discard")
	}
	if cfg.WorkloadOps != 40 {
		t.Errorf("WorkloadOps = %d, want 40 for 20 spokes", cfg.WorkloadOps)
	}

	small, err := normalizeSoakConfig(SoakConfig{Spokes: 4, WorkloadOps: 7})
	if err != nil {
		t.Fatalf("normalizeSoakConfig small: %v", err)
	}
	if small.Spokes != 4 || small.WorkloadOps != 7 {
		t.Errorf("explicit small config = %+v", small)
	}
}

func TestSoak_NightScheduling(t *testing.T) {
	t.Setenv("HS_SIM_STOCKTAKE_LINES", "300")
	fc := &clock.Fake{T: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	env := &fakeSoakEnv{}
	var gotCfg SoakConfig
	var out bytes.Buffer
	res := runSoak(context.Background(), SoakConfig{
		Seed:          11,
		Spokes:        4,
		Duration:      2 * time.Minute,
		Epoch:         20 * time.Second,
		NightInterval: 45 * time.Second,
		FaultInterval: time.Hour,
		WorkloadOps:   12,
		Out:           &out,
	}, newFakeSoakHooks(&gotCfg, env, fc, func() (int64, int) { return 1024, 100 }))
	if res.Err != nil {
		t.Fatalf("runSoak: %v\n%s", res.Err, out.String())
	}
	if len(res.Violations) != 0 {
		t.Fatalf("violations: %+v", res.Violations)
	}
	if len(env.runOps) != 6 {
		t.Fatalf("epochs = %d, want 6", len(env.runOps))
	}
	if !env.cleaned {
		t.Error("env cleanup was not called")
	}
	if gotCfg.Spokes != 4 || gotCfg.Duration != 2*time.Minute {
		t.Errorf("normalized config passed to env = %+v", gotCfg)
	}

	for i, ops := range env.runOps {
		// Every epoch has the seeded steady mix: a sale, a catalogue write, a
		// price change and shared customer edits.
		counts := map[OpKind]int{}
		for _, op := range ops {
			counts[op.Kind]++
		}
		for _, kind := range []OpKind{OpSale, OpProduct, OpPrice, OpCustomer} {
			if counts[kind] == 0 {
				t.Errorf("epoch %d has no %s op", i+1, kind)
			}
		}
	}

	// Nights fall at t=45s (epoch 3, window 40-60s) and t=90s (epoch 5,
	// window 80-100s). The rotating subset is 2 of 4 spokes: [0,1] then [2,3].
	wantNights := map[int][]int{
		3: {0, 1},
		5: {2, 3},
	}
	for i, ops := range env.runOps {
		epochNo := i + 1
		var gotSpokes []int
		for _, op := range ops {
			if op.Kind != OpStocktake {
				continue
			}
			gotSpokes = append(gotSpokes, op.Spoke)
			if op.Lines != 300 {
				t.Errorf("epoch %d stocktake lines = %d, want 300", epochNo, op.Lines)
			}
			if len(op.Chunks) == 0 {
				t.Errorf("epoch %d stocktake has no chunks", epochNo)
			}
			sum := 0
			for _, c := range op.Chunks {
				sum += c
			}
			if sum != op.Lines {
				t.Errorf("epoch %d stocktake chunk sum = %d, want %d", epochNo, sum, op.Lines)
			}
		}
		want, ok := wantNights[epochNo]
		if !ok {
			if len(gotSpokes) != 0 {
				t.Errorf("epoch %d has stocktakes on spokes %v, want none (not a night)", epochNo, gotSpokes)
			}
			continue
		}
		if fmt.Sprint(gotSpokes) != fmt.Sprint(want) {
			t.Errorf("epoch %d stocktake spokes = %v, want %v", epochNo, gotSpokes, want)
		}
	}
}

func TestSoak_EpochAccounting(t *testing.T) {
	fc := &clock.Fake{T: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	env := &fakeSoakEnv{quiesceWork: 10 * time.Millisecond}
	var gotCfg SoakConfig
	var out bytes.Buffer
	res := runSoak(context.Background(), SoakConfig{
		Seed:          3,
		Spokes:        3,
		Duration:      time.Minute,
		Epoch:         25 * time.Second,
		NightInterval: 24 * time.Hour,
		FaultInterval: time.Hour,
		WorkloadOps:   8,
		Out:           &out,
	}, newFakeSoakHooks(&gotCfg, env, fc, func() (int64, int) { return 2048, 50 }))
	if res.Err != nil {
		t.Fatalf("runSoak: %v\n%s", res.Err, out.String())
	}
	if len(res.Violations) != 0 {
		t.Fatalf("violations: %+v", res.Violations)
	}
	if len(res.Epochs) != 3 {
		t.Fatalf("Epochs = %d, want 3 (1m / 25s)", len(res.Epochs))
	}
	if len(env.runOps) != 3 || len(env.runFaults) != 3 {
		t.Fatalf("env calls: ops=%d faults=%d, want 3 each", len(env.runOps), len(env.runFaults))
	}
	if res.Elapsed != time.Minute {
		t.Errorf("Elapsed = %s, want 1m", res.Elapsed)
	}
	for i, ep := range res.Epochs {
		if ep.Epoch != i+1 {
			t.Errorf("epoch %d number = %d, want %d", i, ep.Epoch, i+1)
		}
		if ep.Ops != len(env.runOps[i]) || ep.Ops == 0 {
			t.Errorf("epoch %d ops = %d, want %d", ep.Epoch, ep.Ops, len(env.runOps[i]))
		}
		if ep.FaultsFired != 1 || ep.FaultsPlanned != 1 {
			t.Errorf("epoch %d faults = %d/%d, want 1/1", ep.Epoch, ep.FaultsFired, ep.FaultsPlanned)
		}
		if ep.QuiesceTime != 10*time.Millisecond {
			t.Errorf("epoch %d quiesce time = %s, want 10ms", ep.Epoch, ep.QuiesceTime)
		}
		if ep.InvariantsChecked != len(Invariants()) {
			t.Errorf("epoch %d invariants checked = %d, want %d", ep.Epoch, ep.InvariantsChecked, len(Invariants()))
		}
		if ep.RSSBytes != 2048 || ep.Goroutines != 50 {
			t.Errorf("epoch %d stats = rss %d goroutines %d", ep.Epoch, ep.RSSBytes, ep.Goroutines)
		}
		wantElapsed := time.Minute
		if ep.Epoch < 3 {
			wantElapsed = time.Duration(ep.Epoch) * 25 * time.Second
		}
		if ep.Elapsed != wantElapsed {
			t.Errorf("epoch %d elapsed = %s, want %s", ep.Epoch, ep.Elapsed, wantElapsed)
		}
		wantLine := fmt.Sprintf("soak epoch=%d elapsed=%s ops=%d faults=1/1 violations=0",
			ep.Epoch, wantElapsed, ep.Ops)
		if !strings.Contains(out.String(), wantLine) {
			t.Errorf("output missing progress line %q; got:\n%s", wantLine, out.String())
		}
	}
	if res.FaultsFired != 3 || res.FaultsPlanned != 3 {
		t.Errorf("total faults = %d/%d, want 3/3", res.FaultsFired, res.FaultsPlanned)
	}
	if res.Stocktakes != 0 {
		t.Errorf("Stocktakes = %d, want 0 without a night", res.Stocktakes)
	}
}

type soakFaultTarget struct {
	rss        int64
	goroutines int
}

func soakTestStats(seq []soakFaultTarget) func() (int64, int) {
	i := 0
	return func() (int64, int) {
		if len(seq) == 0 {
			return 0, 1
		}
		idx := i
		if idx >= len(seq) {
			idx = len(seq) - 1
		}
		i++
		return seq[idx].rss, seq[idx].goroutines
	}
}

func TestSoak_FailFast(t *testing.T) {
	baseCfg := func() SoakConfig {
		return SoakConfig{
			Seed:          7,
			Spokes:        3,
			Duration:      100 * time.Second,
			Epoch:         20 * time.Second,
			NightInterval: 24 * time.Hour,
			FaultInterval: time.Hour,
			WorkloadOps:   8,
			MinFiredRatio: 0.75,
		}
	}

	t.Run("invariant violation stops at first failing epoch", func(t *testing.T) {
		fc := &clock.Fake{T: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
		v := Violation{Invariant: "I1_spoke_rows_on_hub", Detail: "rows=1 missing=1 table=public.sale"}
		env := &fakeSoakEnv{violations: map[int][]Violation{2: {v}}}
		var out bytes.Buffer
		cfg := baseCfg()
		cfg.Out = &out
		var gotCfg SoakConfig
		res := runSoak(context.Background(), cfg,
			newFakeSoakHooks(&gotCfg, env, fc, soakTestStats(nil)))
		if res.Err != nil {
			t.Fatalf("runSoak: %v", res.Err)
		}
		if env.runCalls != 2 {
			t.Fatalf("run calls = %d, want 2 (stop after first failing epoch)", env.runCalls)
		}
		if len(res.Epochs) != 2 {
			t.Fatalf("Epochs = %d, want 2", len(res.Epochs))
		}
		if len(res.Violations) != 1 || res.Violations[0] != v {
			t.Fatalf("Violations = %+v, want %+v", res.Violations, v)
		}
		if !env.cleaned {
			t.Error("env cleanup was not called")
		}
		outStr := out.String()
		wantProgress := "soak epoch=2 elapsed=20s ops="
		if !strings.Contains(outStr, wantProgress) {
			t.Errorf("output missing failing epoch progress %q:\n%s", wantProgress, outStr)
		}
		wantFail := "FAIL seed=7 epoch=2 invariant=I1_spoke_rows_on_hub: rows=1 missing=1 table=public.sale"
		if !strings.Contains(outStr, wantFail) {
			t.Errorf("output missing fail line %q:\n%s", wantFail, outStr)
		}
		if strings.Contains(outStr, "soak epoch=3") {
			t.Errorf("output ran past first violation:\n%s", outStr)
		}
	})

	t.Run("quiesce timeout violation stops immediately", func(t *testing.T) {
		fc := &clock.Fake{T: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
		v := Violation{Invariant: "I5_no_stuck_batch", Detail: "quiesce timeout after 60s: stuck=1"}
		env := &fakeSoakEnv{quiesceViolation: map[int]Violation{1: v}}
		var out bytes.Buffer
		cfg := baseCfg()
		cfg.Out = &out
		var gotCfg SoakConfig
		res := runSoak(context.Background(), cfg,
			newFakeSoakHooks(&gotCfg, env, fc, soakTestStats(nil)))
		if res.Err != nil {
			t.Fatalf("runSoak: %v", res.Err)
		}
		if env.runCalls != 1 || len(res.Epochs) != 1 {
			t.Fatalf("run calls=%d epochs=%d, want 1", env.runCalls, len(res.Epochs))
		}
		if len(res.Violations) != 1 || res.Violations[0] != v {
			t.Fatalf("Violations = %+v, want %+v", res.Violations, v)
		}
		wantFail := "FAIL seed=7 epoch=1 invariant=I5_no_stuck_batch: quiesce timeout after 60s: stuck=1"
		if !strings.Contains(out.String(), wantFail) {
			t.Errorf("output missing %q:\n%s", wantFail, out.String())
		}
		if len(env.runOps) != 1 {
			t.Fatalf("env run calls = %d, want 1", len(env.runOps))
		}
		ep := res.Epochs[0]
		if ep.FaultsPlanned != 1 || ep.Ops == 0 {
			t.Errorf("failing epoch accounting = %+v", ep)
		}
	})

	t.Run("workload error stops and is returned", func(t *testing.T) {
		fc := &clock.Fake{T: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
		boom := errors.New("boom")
		env := &fakeSoakEnv{runErr: map[int]error{1: boom}}
		var out bytes.Buffer
		cfg := baseCfg()
		cfg.Out = &out
		var gotCfg SoakConfig
		res := runSoak(context.Background(), cfg,
			newFakeSoakHooks(&gotCfg, env, fc, soakTestStats(nil)))
		if !errors.Is(res.Err, boom) {
			t.Fatalf("Err = %v, want wrapped boom", res.Err)
		}
		if env.runCalls != 1 {
			t.Fatalf("run calls = %d, want 1", env.runCalls)
		}
	})
}

func TestSoak_GoroutineGrowthGuard(t *testing.T) {
	baseCfg := func() SoakConfig {
		return SoakConfig{
			Seed:          5,
			Spokes:        3,
			Duration:      100 * time.Second,
			Epoch:         20 * time.Second,
			NightInterval: 24 * time.Hour,
			FaultInterval: time.Hour,
			WorkloadOps:   8,
			MinFiredRatio: 0.75,
		}
	}

	t.Run("monotonic growth past bound fails", func(t *testing.T) {
		fc := &clock.Fake{T: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
		env := &fakeSoakEnv{}
		var out bytes.Buffer
		cfg := baseCfg()
		cfg.Out = &out
		var gotCfg SoakConfig
		stats := soakTestStats([]soakFaultTarget{
			{rss: 1000, goroutines: 100},
			{rss: 2000, goroutines: 350},
			{rss: 3000, goroutines: 700},
			{rss: 4000, goroutines: 1000},
		})
		res := runSoak(context.Background(), cfg,
			newFakeSoakHooks(&gotCfg, env, fc, stats))
		if res.Err != nil {
			t.Fatalf("runSoak: %v", res.Err)
		}
		if len(res.Epochs) != 3 {
			t.Fatalf("Epochs = %d, want 3 (fail once growth passes bound)", len(res.Epochs))
		}
		if len(res.Violations) != 1 {
			t.Fatalf("Violations = %+v, want 1 goroutine guard violation", res.Violations)
		}
		v := res.Violations[0]
		if v.Invariant != soakGoroutineInvariant {
			t.Errorf("violation invariant = %q, want %q", v.Invariant, soakGoroutineInvariant)
		}
		for _, want := range []string{
			fmt.Sprintf("baseline=%d", 100),
			fmt.Sprintf("current=%d", 700),
			fmt.Sprintf("bound=%d", 100+soakGoroutineGrowthBound),
		} {
			if !strings.Contains(v.Detail, want) {
				t.Errorf("violation detail %q missing %q", v.Detail, want)
			}
		}
		wantFail := fmt.Sprintf("FAIL seed=5 epoch=3 invariant=%s:", soakGoroutineInvariant)
		if !strings.Contains(out.String(), wantFail) {
			t.Errorf("output missing %q:\n%s", wantFail, out.String())
		}
		// RSS is recorded for every epoch even though only goroutines gate.
		if res.Epochs[0].RSSBytes != 1000 || res.Epochs[2].RSSBytes != 3000 {
			t.Errorf("epoch RSS = %d, %d", res.Epochs[0].RSSBytes, res.Epochs[2].RSSBytes)
		}
		if res.Epochs[2].Goroutines != 700 {
			t.Errorf("epoch 3 goroutines = %d, want 700", res.Epochs[2].Goroutines)
		}
	})

	t.Run("stable goroutines pass", func(t *testing.T) {
		fc := &clock.Fake{T: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
		env := &fakeSoakEnv{}
		var out bytes.Buffer
		cfg := baseCfg()
		cfg.Out = &out
		var gotCfg SoakConfig
		stats := soakTestStats([]soakFaultTarget{
			{rss: 1000, goroutines: 120},
			{rss: 1000, goroutines: 121},
			{rss: 1000, goroutines: 119},
			{rss: 1000, goroutines: 121},
			{rss: 1000, goroutines: 119},
		})
		res := runSoak(context.Background(), cfg,
			newFakeSoakHooks(&gotCfg, env, fc, stats))
		if res.Err != nil {
			t.Fatalf("runSoak: %v", res.Err)
		}
		if len(res.Epochs) != 5 {
			t.Fatalf("Epochs = %d, want 5", len(res.Epochs))
		}
		if len(res.Violations) != 0 {
			t.Fatalf("Violations = %+v, want none", res.Violations)
		}
	})
}

func TestSoak_QuiesceTimeoutDetailKeepsLastViolation(t *testing.T) {
	if got, want := quiesceTimeoutDetail(errors.New("db: begin: deadline"), ""), "quiesce timeout: db: begin: deadline"; got != want {
		t.Fatalf("quiesceTimeoutDetail(no previous) = %q, want %q", got, want)
	}
	got := quiesceTimeoutDetail(errors.New("db: begin: deadline"), "node=store1 table=hs_batch status=sent")
	if !strings.Contains(got, "db: begin: deadline") || !strings.Contains(got, "last violation: node=store1 table=hs_batch status=sent") {
		t.Fatalf("quiesceTimeoutDetail = %q, want error and last violation", got)
	}
}
