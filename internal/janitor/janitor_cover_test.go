package janitor

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestJanitorNew_OptionValidationAndDefaults(t *testing.T) {
	pool := new(pgxpool.Pool)
	valid := Options{Pool: pool}

	errCases := []struct {
		name        string
		opts        Options
		wantErrPart string
	}{
		{name: "nil pool", opts: Options{}, wantErrPart: "Pool"},
		{name: "negative interval", opts: Options{Pool: pool, Interval: -time.Second}, wantErrPart: "interval"},
		{name: "negative days ahead", opts: Options{Pool: pool, DaysAhead: -1}, wantErrPart: "days ahead"},
		{name: "negative max outbox age", opts: Options{Pool: pool, MaxOutboxAge: -time.Second}, wantErrPart: "max outbox age"},
		{name: "negative batch retention", opts: Options{Pool: pool, BatchRetention: -time.Second}, wantErrPart: "batch retention"},
		{name: "negative applied retention", opts: Options{Pool: pool, AppliedRetention: -time.Second}, wantErrPart: "applied retention"},
		{name: "invalid local group", opts: Options{Pool: pool, LocalGroup: "branch"}, wantErrPart: "local group"},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(tc.opts)
			if err == nil {
				t.Fatalf("New(%+v) = nil error, want error containing %q", tc.opts, tc.wantErrPart)
			}
			if !containsStr(err.Error(), tc.wantErrPart) {
				t.Errorf("New error = %q, want substring %q", err, tc.wantErrPart)
			}
		})
	}

	j, err := New(valid)
	if err != nil {
		t.Fatalf("New(valid): %v", err)
	}
	if j.interval != defaultInterval || j.daysAhead != defaultDaysAhead ||
		j.maxOutboxAge != defaultMaxOutboxAge ||
		j.batchRetention != defaultBatchRetention ||
		j.appliedRetention != defaultAppliedRetention {
		t.Errorf("defaults not applied: %+v", j)
	}
	if j.clock == nil || j.logger == nil || j.sleeper == nil {
		t.Errorf("nil collaborator defaults: clock=%v logger=%v sleeper=%v", j.clock, j.logger, j.sleeper)
	}

	for _, group := range []string{localGroupHub, localGroupStore} {
		j, err := New(Options{
			Pool:             pool,
			LocalGroup:       group,
			Interval:         time.Minute,
			DaysAhead:        2,
			MaxOutboxAge:     time.Hour,
			BatchRetention:   2 * time.Hour,
			AppliedRetention: 3 * time.Hour,
		})
		if err != nil {
			t.Fatalf("New(local group %q): %v", group, err)
		}
		if j.localGroup != group || j.interval != time.Minute || j.daysAhead != 2 ||
			j.maxOutboxAge != time.Hour || j.batchRetention != 2*time.Hour ||
			j.appliedRetention != 3*time.Hour {
			t.Errorf("explicit options not preserved: %+v", j)
		}
	}
}

func TestJanitorIsLockTimeout(t *testing.T) {
	lock := &pgconn.PgError{Code: "55P03"}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "plain error", err: errors.New("boom"), want: false},
		{name: "lock timeout", err: lock, want: true},
		{name: "wrapped lock timeout", err: fmt.Errorf("step: %w", lock), want: true},
		{name: "deadlock", err: &pgconn.PgError{Code: "40P01"}, want: true},
		{name: "other pg error", err: &pgconn.PgError{Code: "23505"}, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isLockTimeout(tc.err); got != tc.want {
				t.Fatalf("isLockTimeout(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestJanitorRunOnceAndRun_CancelBeforeDatabase(t *testing.T) {
	j, err := New(Options{Pool: new(pgxpool.Pool)})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	res, err := j.RunOnce(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunOnce canceled err = %v, want context.Canceled", err)
	}
	if res.Failed == nil || res.Retained == nil || res.Cleaned == nil || res.DefaultRows == nil {
		t.Errorf("RunOnce canceled result maps not initialized: %+v", res)
	}
	if err := j.Run(ctx); err != nil {
		t.Fatalf("Run canceled err = %v, want nil", err)
	}
}

func containsStr(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
