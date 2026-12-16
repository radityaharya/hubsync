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
			name:     "soak exits 2",
			args:     []string{"-soak"},
			wantCode: 2,
			wantOut:  []string{"soak: not implemented until M4"},
		},
		{
			name:     "soak accepts hours",
			args:     []string{"-soak", "-hours", "1"},
			wantCode: 2,
			wantOut:  []string{"soak: not implemented until M4"},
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
