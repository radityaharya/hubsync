package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hubsync/internal/admin"
	"hubsync/internal/config"
	"hubsync/internal/console/dto"
)

func dxReport(states ...string) admin.StatusReport {
	rep := admin.StatusReport{FormatVersion: 1, GeneratedAt: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC),
		Spokes: []admin.StatusSpoke{}, Totals: admin.StatusTotals{ByState: map[string]int{}}, Health: admin.StatusHealthy}
	for i, s := range states {
		rep.Spokes = append(rep.Spokes, admin.StatusSpoke{ID: "s" + string(rune('a'+i)), State: s})
		rep.Totals.Spokes++
		rep.Totals.ByState[s]++
	}
	return rep
}

func TestDX1_StatusCmd_Registration(t *testing.T) {
	root := newRootCmd()
	sub, _, err := root.Find([]string{"status"})
	if err != nil || sub.Name() != "status" {
		t.Fatalf("status not registered: %v", err)
	}
	for flag, def := range map[string]string{"json": "false", "watch": "0s"} {
		f := sub.Flags().Lookup(flag)
		if f == nil || f.DefValue != def {
			t.Errorf("flag --%s = %v, want default %q", flag, f, def)
		}
	}
	if !strings.Contains(sub.Long, "Exit codes: 0 healthy, 1 any spoke behind or disconnected, 2 any spoke failing or blocked") {
		t.Errorf("Long help must document the exit codes:\n%s", sub.Long)
	}
	if !strings.Contains(sub.Long, "format_version") {
		t.Errorf("Long help must document the JSON contract:\n%s", sub.Long)
	}
}

func TestDX1_RunStatus_Once(t *testing.T) {
	cfg := config.Default()
	cfg.Role = config.RoleHub
	calls := 0
	deps := statusDeps{
		fetch: func(context.Context, *config.Config) (admin.StatusReport, error) {
			calls++
			return dxReport(dto.StateFailing, dto.StateInSync), nil
		},
		isTTY: func() bool { return true },
	}
	var out bytes.Buffer
	code, err := runStatus(context.Background(), cfg, statusFlags{}, &out, deps)
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 {
		t.Errorf("code = %d, want the report's exit code (0 from the stub)", code)
	}
	if calls != 1 || strings.Contains(out.String(), "\x1b[") {
		t.Errorf("calls = %d, escape codes in plain mode: %q", calls, out.String())
	}
	if !strings.Contains(out.String(), "SPOKE") {
		t.Errorf("no table:\n%s", out.String())
	}
}

func TestDX1_RunStatus_JSON(t *testing.T) {
	cfg := config.Default()
	cfg.Role = config.RoleHub
	rep := dxReport(dto.StateBehind)
	rep.ExitCode = 1
	deps := statusDeps{fetch: func(context.Context, *config.Config) (admin.StatusReport, error) { return rep, nil }, isTTY: func() bool { return false }}
	var out bytes.Buffer
	code, err := runStatus(context.Background(), cfg, statusFlags{json: true}, &out, deps)
	if err != nil || code != 1 {
		t.Fatalf("code = %d err = %v", code, err)
	}
	if !strings.HasPrefix(out.String(), "{") || strings.Count(out.String(), "\n") != 1 {
		t.Errorf("--json must be exactly one JSON line, got %q", out.String())
	}
	if !strings.Contains(out.String(), `"format_version":1`) {
		t.Errorf("no format_version: %s", out.String())
	}
}

func TestDX1_RunStatus_WrongRole(t *testing.T) {
	cfg := config.Default()
	cfg.Role = config.RoleAgent
	_, err := runStatus(context.Background(), cfg, statusFlags{}, &bytes.Buffer{}, statusDeps{})
	if err == nil || !strings.Contains(err.Error(), `config role is "agent", want "hub"`) {
		t.Fatalf("err = %v", err)
	}
	h, ok := hintFor(err)
	if !ok || !strings.Contains(h.Cause, `role "agent"`) {
		t.Errorf("no role hint for %v", err)
	}
}

func TestDX1_RunStatus_FetchError(t *testing.T) {
	cfg := config.Default()
	cfg.Role = config.RoleHub
	boom := errors.New("boom")
	_, err := runStatus(context.Background(), cfg, statusFlags{}, &bytes.Buffer{},
		statusDeps{fetch: func(context.Context, *config.Config) (admin.StatusReport, error) { return admin.StatusReport{}, boom }})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want wrapped boom", err)
	}
}

func TestDX1_RunStatus_WatchWithoutTTYPrintsOneSnapshot(t *testing.T) {
	cfg := config.Default()
	cfg.Role = config.RoleHub
	var calls atomic.Int32
	deps := statusDeps{
		fetch: func(context.Context, *config.Config) (admin.StatusReport, error) {
			calls.Add(1)
			return dxReport(dto.StateInSync), nil
		},
		isTTY: func() bool { return false },
		sleep: func(context.Context, time.Duration) error { t.Error("slept without a TTY"); return context.Canceled },
	}
	var out bytes.Buffer
	if _, err := runStatus(context.Background(), cfg, statusFlags{watch: 2 * time.Second}, &out, deps); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Errorf("fetch calls = %d, want 1", calls.Load())
	}
	if strings.Contains(out.String(), "\x1b[") {
		t.Errorf("escape codes without a TTY: %q", out.String())
	}
}

func TestDX1_RunStatus_WatchRedrawsOnTTY(t *testing.T) {
	cfg := config.Default()
	cfg.Role = config.RoleHub
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls int
	var slept []time.Duration
	deps := statusDeps{
		fetch: func(context.Context, *config.Config) (admin.StatusReport, error) {
			calls++
			if calls == 1 {
				return dxReport(dto.StateInSync), nil
			}
			rep := dxReport(dto.StateFailing)
			rep.ExitCode = 2
			rep.Health = admin.StatusCritical
			return rep, nil
		},
		isTTY: func() bool { return true },
		sleep: func(_ context.Context, d time.Duration) error {
			slept = append(slept, d)
			if len(slept) == 2 {
				cancel()
				return context.Canceled
			}
			return nil
		},
	}
	var out bytes.Buffer
	code, err := runStatus(ctx, cfg, statusFlags{watch: 2 * time.Second}, &out, deps)
	if err != nil {
		t.Fatalf("a cancelled watch is a normal stop, got %v", err)
	}
	if code != 2 {
		t.Errorf("code = %d, want the last report's code 2", code)
	}
	if got := strings.Count(out.String(), "\x1b[H\x1b[2J"); got != 2 {
		t.Errorf("redraws = %d, want 2:\n%q", got, out.String())
	}
	if len(slept) != 2 || slept[0] != 2*time.Second {
		t.Errorf("sleeps = %v", slept)
	}
}

func TestDX1_RunStatus_WatchTooFast(t *testing.T) {
	cfg := config.Default()
	cfg.Role = config.RoleHub
	_, err := runStatus(context.Background(), cfg, statusFlags{watch: 10 * time.Millisecond}, &bytes.Buffer{}, statusDeps{})
	if err == nil {
		t.Fatal("no error")
	}
	h, ok := hintFor(err)
	if !ok || h.Cause != "--watch 10ms is too fast: the minimum is 500ms" || h.Fix != "use --watch 2s, or leave it out for a single snapshot" {
		t.Errorf("hint = %+v ok=%v (err %v); a validation error must not dump the usage text", h, ok, err)
	}
}
