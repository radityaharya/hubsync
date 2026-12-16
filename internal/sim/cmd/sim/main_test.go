package main

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"hubsync/internal/sim"
)

func fakeFailing(ctx context.Context, cfg sim.Config) sim.Result {
	fmt.Fprintf(cfg.Out, "FAIL seed=%d invariant=I1_spoke_rows_on_hub: boom\n", cfg.Seed)
	return sim.Result{
		Seed:       cfg.Seed,
		Violations: []sim.Violation{{Invariant: "I1_spoke_rows_on_hub", Detail: "boom"}},
	}
}

func fakeFailingAll(ctx context.Context, cfg sim.Config) sim.Result {
	fmt.Fprintf(cfg.Out, "FAIL seed=%d invariant=I2_hub_rows_on_spokes: boom\n", cfg.Seed)
	return sim.Result{
		Seed:       cfg.Seed,
		Violations: []sim.Violation{{Invariant: "I2_hub_rows_on_spokes", Detail: "boom"}},
	}
}

func TestSim_Flags(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		runner     simRunner
		wantCode   int
		wantOut    []string
		forbidOut  []string
		wantSeeds  []string
		forbidSeed []string
	}{
		{
			name:      "seeds 1..N",
			args:      []string{"-seeds", "3"},
			wantCode:  0,
			wantOut:   []string{"seed=1\n", "seed=2\n", "seed=3\n"},
			forbidOut: []string{"seed=4\n"},
		},
		{
			name:       "seed override ignores -seeds",
			args:       []string{"-seeds", "20", "-seed", "42"},
			wantCode:   0,
			wantOut:    []string{"seed=42\n"},
			forbidSeed: []string{"seed=1\n", "seed=41\n", "seed=43\n"},
		},
		{
			name:     "spokes and duration overrides",
			args:     []string{"-seed", "7", "-spokes", "5", "-duration", "30s"},
			wantCode: 0,
			wantOut:  []string{"seed=7\n"},
		},
		{
			name:     "bad flag",
			args:     []string{"-nope"},
			wantCode: 2,
		},
		{
			name:     "failing seed prints replay command",
			args:     []string{"-seed", "42"},
			runner:   fakeFailing,
			wantCode: 1,
			wantOut: []string{
				"FAIL seed=42 invariant=I1_spoke_rows_on_hub: boom",
				"make sim SEEDS=1 SEED=42",
			},
		},
		{
			name:     "each failing seed has a replay command",
			args:     []string{"-seeds", "2"},
			runner:   fakeFailingAll,
			wantCode: 1,
			wantOut: []string{
				"make sim SEEDS=1 SEED=1",
				"make sim SEEDS=1 SEED=2",
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			runner := tc.runner
			if runner == nil {
				runner = sim.Run
			}
			code := runWith(context.Background(), tc.args, &stdout, &stderr, runner)
			if code != tc.wantCode {
				t.Fatalf("exit code = %d, want %d (stdout=%q stderr=%q)", code, tc.wantCode, stdout.String(), stderr.String())
			}
			for _, want := range tc.wantOut {
				if !strings.Contains(stdout.String(), want) {
					t.Errorf("stdout %q does not contain %q", stdout.String(), want)
				}
			}
			for _, bad := range tc.forbidOut {
				if strings.Contains(stdout.String(), bad) {
					t.Errorf("stdout %q unexpectedly contains %q", stdout.String(), bad)
				}
			}
			for _, bad := range tc.forbidSeed {
				if strings.Contains(stdout.String(), bad) {
					t.Errorf("stdout %q unexpectedly contains %q", stdout.String(), bad)
				}
			}
		})
	}
}

func TestSim_FlagsSeedsCount(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-seeds", "3"}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit code = %d, stderr=%q", code, stderr.String())
	}
	got := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(got) != 3 {
		t.Fatalf("seed lines = %q, want 3 lines", stdout.String())
	}
}

func TestSim_DBFlags(t *testing.T) {
	var got sim.DBConfig
	var stdout, stderr bytes.Buffer
	code := runWithBoth(context.Background(),
		[]string{"-db", "-seed", "9", "-spokes", "4", "-duration", "30s", "-dsn", "postgres://sim"},
		&stdout, &stderr, sim.Run,
		func(ctx context.Context, cfg sim.DBConfig) sim.Result {
			got = cfg
			fmt.Fprintf(cfg.Out, "FAIL seed=%d invariant=I2_hub_rows_on_spokes: boom\n", cfg.Seed)
			return sim.Result{
				Seed:       cfg.Seed,
				Violations: []sim.Violation{{Invariant: "I2_hub_rows_on_spokes", Detail: "boom"}},
			}
		})
	if code != 1 {
		t.Fatalf("exit code = %d, want 1 (stdout=%q stderr=%q)", code, stdout.String(), stderr.String())
	}
	if got.Seed != 9 || got.Spokes != 4 || got.DSN != "postgres://sim" || got.SimDuration != 30*time.Second || got.Out == nil {
		t.Fatalf("DBConfig = %+v", got)
	}
	if got.MinFiredRatio != sim.DefaultMinFiredRatio {
		t.Fatalf("MinFiredRatio = %v, want default %v", got.MinFiredRatio, sim.DefaultMinFiredRatio)
	}
	for _, want := range []string{
		"FAIL seed=9 invariant=I2_hub_rows_on_spokes: boom",
		"make sim-db SEEDS=1 SEED=9",
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("stdout %q does not contain %q", stdout.String(), want)
		}
	}
}

func TestSim_DBFlagsMinFiredAndOps(t *testing.T) {
	var got sim.DBConfig
	var stdout, stderr bytes.Buffer
	code := runWithBoth(context.Background(),
		[]string{"-db", "-seed", "4", "-ops", "37", "-min-fired", "0.5", "-spokes", "3", "-dsn", "postgres://sim"},
		&stdout, &stderr, sim.Run,
		func(ctx context.Context, cfg sim.DBConfig) sim.Result {
			got = cfg
			return sim.Result{Seed: cfg.Seed}
		})
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stdout=%q stderr=%q)", code, stdout.String(), stderr.String())
	}
	if got.MinFiredRatio != 0.5 || got.WorkloadOps != 37 {
		t.Fatalf("DBConfig = %+v, want MinFiredRatio 0.5 WorkloadOps 37", got)
	}
}

func TestSim_SoakFlags(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		result   func(sim.SoakConfig) sim.SoakResult
		wantCode int
		wantOut  []string
		wantErr  string
		checkCfg func(t *testing.T, cfg sim.SoakConfig)
	}{
		{
			name:     "soak parses duration, spokes, seed and schedule flags",
			args:     []string{"-soak", "-hours", "0.25", "-spokes", "8", "-seed", "7", "-night-interval", "3m", "-epoch", "60s", "-dsn", "postgres://sim"},
			wantCode: 0,
			checkCfg: func(t *testing.T, cfg sim.SoakConfig) {
				t.Helper()
				if cfg.Seed != 7 || cfg.Spokes != 8 || cfg.Duration != 15*time.Minute ||
					cfg.NightInterval != 3*time.Minute || cfg.Epoch != time.Minute ||
					cfg.DSN != "postgres://sim" || cfg.Out == nil {
					t.Fatalf("SoakConfig = %+v", cfg)
				}
			},
		},
		{
			name:     "soak default hours is 72 and default seed is 1",
			args:     []string{"-soak", "-dsn", "postgres://sim"},
			wantCode: 0,
			checkCfg: func(t *testing.T, cfg sim.SoakConfig) {
				t.Helper()
				if cfg.Duration != 72*time.Hour || cfg.Seed != 1 {
					t.Fatalf("SoakConfig = %+v, want 72h seed 1", cfg)
				}
				if cfg.NightInterval != 24*time.Hour || cfg.Epoch != time.Hour {
					t.Fatalf("SoakConfig schedule = %+v, want 24h night / 1h epoch", cfg)
				}
			},
		},
		{
			name:     "soak duration overrides hours",
			args:     []string{"-soak", "-hours", "72", "-duration", "45s", "-dsn", "postgres://sim"},
			wantCode: 0,
			checkCfg: func(t *testing.T, cfg sim.SoakConfig) {
				t.Helper()
				if cfg.Duration != 45*time.Second {
					t.Fatalf("Duration = %s, want 45s", cfg.Duration)
				}
			},
		},
		{
			name:     "violation exits non-zero",
			args:     []string{"-soak", "-seed", "9", "-dsn", "postgres://sim"},
			wantCode: 1,
			result: func(cfg sim.SoakConfig) sim.SoakResult {
				fmt.Fprintf(cfg.Out, "FAIL seed=%d epoch=2 invariant=I1_spoke_rows_on_hub: boom\n", cfg.Seed)
				return sim.SoakResult{
					Seed:       cfg.Seed,
					Violations: []sim.Violation{{Invariant: "I1_spoke_rows_on_hub", Detail: "boom"}},
				}
			},
			wantOut: []string{"FAIL seed=9 epoch=2 invariant=I1_spoke_rows_on_hub: boom"},
		},
		{
			name:     "error exits non-zero",
			args:     []string{"-soak", "-seed", "4", "-dsn", "postgres://sim"},
			wantCode: 1,
			result: func(cfg sim.SoakConfig) sim.SoakResult {
				return sim.SoakResult{Seed: cfg.Seed, Err: fmt.Errorf("connect refused")}
			},
			wantOut: []string{"ERROR soak seed=4: connect refused"},
		},
		{
			name:     "non-positive hours is rejected",
			args:     []string{"-soak", "-hours", "0", "-dsn", "postgres://sim"},
			wantCode: 2,
			wantErr:  "-hours must be > 0",
		},
		{
			name:     "negative duration is rejected",
			args:     []string{"-soak", "-duration", "-1s", "-dsn", "postgres://sim"},
			wantCode: 2,
			wantErr:  "-duration must be > 0",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotCfg sim.SoakConfig
			called := false
			var stdout, stderr bytes.Buffer
			runner := func(ctx context.Context, cfg sim.SoakConfig) sim.SoakResult {
				called = true
				gotCfg = cfg
				if tc.result != nil {
					return tc.result(cfg)
				}
				return sim.SoakResult{Seed: cfg.Seed}
			}
			code := runWithAll(context.Background(), tc.args, &stdout, &stderr,
				sim.Run, sim.RunDB, runner)
			if code != tc.wantCode {
				t.Fatalf("exit code = %d, want %d (stdout=%q stderr=%q)", code, tc.wantCode, stdout.String(), stderr.String())
			}
			if tc.wantCode == 2 {
				if called {
					t.Error("soak runner was called for invalid flags")
				}
				if tc.wantErr != "" && !strings.Contains(stderr.String(), tc.wantErr) {
					t.Errorf("stderr %q does not contain %q", stderr.String(), tc.wantErr)
				}
				return
			}
			if !called {
				t.Fatal("soak runner was not called")
			}
			if tc.checkCfg != nil {
				tc.checkCfg(t, gotCfg)
			}
			for _, want := range tc.wantOut {
				if !strings.Contains(stdout.String(), want) {
					t.Errorf("stdout %q does not contain %q", stdout.String(), want)
				}
			}
		})
	}
}
