package apply

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
	"hubsync/internal/wire"
)

// TestDeadLetter_BisectFailures property-tests the transaction bisection
// helper: for random failing sets of size 0..5 among 1..200 transactions the
// helper must find exactly the injected failures, in order, within the
// O(f log n) attempt bound.
func TestDeadLetter_BisectFailures(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x5eed, 0xb15e))
	for trial := 0; trial < 300; trial++ {
		n := 1 + rng.IntN(200)
		f := rng.IntN(6)
		if f > n {
			f = n
		}
		injected := make(map[int]bool, f)
		for len(injected) < f {
			injected[rng.IntN(n)] = true
		}
		want := make([]int, 0, f)
		for i := 0; i < n; i++ {
			if injected[i] {
				want = append(want, i)
			}
		}
		attempts := 0
		got, err := bisectFailures(n, defaultDeadLetterCap, func(lo, hi int) error {
			attempts++
			for i := lo; i <= hi; i++ {
				if injected[i] {
					return fmt.Errorf("range %d..%d fails", lo, hi)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("trial %d (n=%d f=%d): unexpected error: %v", trial, n, f, err)
		}
		if len(got) != len(want) {
			t.Fatalf("trial %d (n=%d f=%d): got failures %v, want %v", trial, n, f, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("trial %d (n=%d f=%d): got failures %v, want %v", trial, n, f, got, want)
			}
		}
		bound := 1
		if f > 0 {
			depth := 1
			for m := n; m > 1; m = (m + 1) / 2 {
				depth++
			}
			bound = 1 + 2*f*depth
		}
		if attempts > bound {
			t.Fatalf("trial %d (n=%d f=%d): %d attempts exceeds bound %d", trial, n, f, attempts, bound)
		}
	}
}

func TestDeadLetter_BisectFailuresCapAndFatal(t *testing.T) {
	// More failures than the cap aborts the whole bisection.
	got, err := bisectFailures(10, 3, func(lo, hi int) error {
		return errors.New("fails")
	})
	if !errors.Is(err, errDeadLetterCapExceeded) {
		t.Fatalf("cap error = %v (fails %v), want errDeadLetterCapExceeded", err, got)
	}
	if got != nil {
		t.Fatalf("cap fails = %v, want nil", got)
	}

	// Up to the cap is accepted.
	got, err = bisectFailures(3, 3, func(lo, hi int) error {
		return errors.New("fails")
	})
	if err != nil {
		t.Fatalf("at cap error = %v, want nil", err)
	}
	if len(got) != 3 {
		t.Fatalf("at cap fails = %v, want 3", got)
	}

	// A fatal error stops the search immediately and is preserved.
	sentinel := errors.New("transient")
	attempts := 0
	_, err = bisectFailures(16, defaultDeadLetterCap, func(lo, hi int) error {
		attempts++
		if lo <= 9 && 9 <= hi {
			return &bisectFatalError{err: sentinel}
		}
		return errors.New("fails")
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("fatal error = %v, want %v", err, sentinel)
	}
	if attempts >= 10 {
		t.Fatalf("fatal search made %d attempts, want early stop", attempts)
	}
}

func TestDeadLetter_ErrorHandling(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "check violation", err: &pgconn.PgError{Code: "23514"}, want: true},
		{name: "unique violation", err: &pgconn.PgError{Code: "23505"}, want: true},
		{name: "foreign key violation", err: &pgconn.PgError{Code: "23503"}, want: true},
		{name: "wrapped check violation", err: fmt.Errorf("apply: table app.t: %w", &pgconn.PgError{Code: "23514"}), want: true},
		{name: "serialization failure", err: &pgconn.PgError{Code: "40001"}, want: false},
		{name: "deadlock", err: &pgconn.PgError{Code: "40P01"}, want: false},
		{name: "query canceled", err: &pgconn.PgError{Code: "57014"}, want: false},
		{name: "connection exception", err: &pgconn.PgError{Code: "08006"}, want: false},
		{name: "schema mismatch", err: fmt.Errorf("%w: unknown column", wire.ErrSchemaMismatch), want: false},
		{name: "bad batch", err: fmt.Errorf("%w: invalid op", wire.ErrBadBatch), want: false},
		{name: "apply failed sentinel", err: fmt.Errorf("%w: LWW delete", wire.ErrApplyFailed), want: true},
		{name: "context canceled", err: context.Canceled, want: false},
		{name: "plain error", err: errors.New("boom"), want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isDeadLetterable(tc.err); got != tc.want {
				t.Fatalf("isDeadLetterable(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}

	const secret = "secret_row_value_abc123"
	pgErr := &pgconn.PgError{
		Code:           "23514",
		Message:        "new row violates check " + secret,
		Detail:         "Failing row contains (" + secret + ")",
		ConstraintName: "chk_ok",
	}
	text := deadLetterErrorText(fmt.Errorf("apply: table app.t: %w", pgErr))
	if strings.Contains(text, secret) {
		t.Fatalf("dead letter error leaked row contents: %q", text)
	}
	if !strings.Contains(text, "23514") || !strings.Contains(text, "chk_ok") {
		t.Fatalf("dead letter error = %q, want code and constraint name", text)
	}
	fut := deadLetterErrorText(&futureTimestampError{table: "app.t", count: 1})
	if fut != "apply: future_updated_at" {
		t.Fatalf("future dead letter error = %q, want distinct future classification", fut)
	}
	lww := deadLetterErrorText(fmt.Errorf("%w: LWW table app.t: hard delete for pk %s", wire.ErrApplyFailed, secret))
	if strings.Contains(lww, secret) {
		t.Fatalf("dead letter error leaked pk value: %q", lww)
	}
	long := truncateDeadLetterRunes(strings.Repeat("x", 2000))
	if n := len([]rune(long)); n != maxDeadLetterErrorRunes {
		t.Fatalf("truncated length = %d runes, want %d", n, maxDeadLetterErrorRunes)
	}
}

// TestDeadLetter_DeferredConstraintErrorClassifier proves that only SQLSTATE
// class 23 failures from forcing deferred constraints are dead-letterable;
// other errors (undefined constraint race, permission denied, cancellation)
// become fatal bisection errors so the whole batch rolls back.
func TestDeadLetter_DeferredConstraintErrorClassifier(t *testing.T) {
	if got := classifyDeferredConstraintError(nil); got != nil {
		t.Fatalf("classifyDeferredConstraintError(nil) = %v, want nil", got)
	}
	normal := []struct {
		name string
		err  error
	}{
		{"fk 23503", fmt.Errorf("apply: check deferred: %w", &pgconn.PgError{Code: "23503", ConstraintName: "fk_child"})},
		{"check 23514", &pgconn.PgError{Code: "23514", ConstraintName: "chk_v"}},
		{"unique 23505", &pgconn.PgError{Code: "23505"}},
		{"exclusion 23P01", &pgconn.PgError{Code: "23P01"}},
	}
	for _, tc := range normal {
		t.Run("normal/"+tc.name, func(t *testing.T) {
			got := classifyDeferredConstraintError(tc.err)
			if got != tc.err {
				t.Fatalf("got %v, want original error %v", got, tc.err)
			}
			var fatal *bisectFatalError
			if errors.As(got, &fatal) {
				t.Fatalf("error %v classified as fatal, want normal integrity failure", got)
			}
			if !isDeadLetterable(got) {
				t.Fatalf("isDeadLetterable(%v) = false, want true", got)
			}
		})
	}
	fatalCases := []struct {
		name string
		err  error
	}{
		{"undefined constraint 42704", &pgconn.PgError{Code: "42704", Message: "constraint does not exist"}},
		{"insufficient privilege 42501", &pgconn.PgError{Code: "42501", Message: "permission denied"}},
		{"canceled", context.Canceled},
		{"plain error", errors.New("boom")},
	}
	for _, tc := range fatalCases {
		t.Run("fatal/"+tc.name, func(t *testing.T) {
			got := classifyDeferredConstraintError(tc.err)
			var fatal *bisectFatalError
			if !errors.As(got, &fatal) {
				t.Fatalf("got %v, want *bisectFatalError", got)
			}
			if isDeadLetterable(got) {
				t.Fatalf("isDeadLetterable(%v) = true, want false for fatal error", got)
			}
			if !errors.Is(got, tc.err) {
				t.Fatalf("fatal error %v does not wrap original %v", got, tc.err)
			}
		})
	}
}

// TestDeadLetter_SavepointNames keeps the bisection and fast-path savepoints
// distinct: the old bisection reused hs_fast, so its nested fallback rollback
// targeted the wrong scope and reverted the staged range.
func TestDeadLetter_SavepointNames(t *testing.T) {
	cases := []struct {
		name                string
		save, rollback, rel string
		want                string
	}{
		{"fast", savepointSQL, rollbackSavepointSQL, releaseSavepointSQL, "hs_fast"},
		{"bisect", bisectSavepointSQL, bisectRollbackSQL, bisectReleaseSQL, "hs_bisect"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "bisect" && tc.save == savepointSQL {
				t.Fatal("bisection savepoint reuses the fast-path savepoint statement")
			}
			if got, want := strings.TrimSpace(tc.save), "SAVEPOINT "+tc.want; got != want {
				t.Fatalf("savepoint SQL = %q, want %q", got, want)
			}
			if got, want := strings.TrimSpace(tc.rollback), "ROLLBACK TO SAVEPOINT "+tc.want; got != want {
				t.Fatalf("rollback SQL = %q, want %q", got, want)
			}
			if got, want := strings.TrimSpace(tc.rel), "RELEASE SAVEPOINT "+tc.want; got != want {
				t.Fatalf("release SQL = %q, want %q", got, want)
			}
		})
	}
}

func TestDeadLetter_ModeCacheAndDefaults(t *testing.T) {
	var logs strings.Builder
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)}
	calls := 0
	value := rowErrorDeadLetter
	var hookErr error
	a, err := New(Options{
		Pool:   &pgxpool.Pool{},
		Clock:  clk,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
		OnRowError: func(ctx context.Context, tx pgx.Tx) (string, error) {
			calls++
			return value, hookErr
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	mode, err := a.rowErrorMode(context.Background(), nil)
	if err != nil || mode != rowErrorDeadLetter || calls != 1 {
		t.Fatalf("first rowErrorMode = (%q, %v) calls=%d, want (%q, nil) calls=1",
			mode, err, calls, rowErrorDeadLetter)
	}
	// Within the 10 s cache the hook is not called again.
	clk.Advance(9 * time.Second)
	mode, err = a.rowErrorMode(context.Background(), nil)
	if err != nil || mode != rowErrorDeadLetter || calls != 1 {
		t.Fatalf("cached rowErrorMode = (%q, %v) calls=%d, want (%q, nil) calls=1",
			mode, err, calls, rowErrorDeadLetter)
	}
	// After the TTL it is read again; an unknown value becomes block + WARN.
	clk.Advance(2 * time.Second)
	value = "skip"
	mode, err = a.rowErrorMode(context.Background(), nil)
	if err != nil || mode != rowErrorBlock || calls != 2 {
		t.Fatalf("invalid rowErrorMode = (%q, %v) calls=%d, want (%q, nil) calls=2",
			mode, err, calls, rowErrorBlock)
	}
	if !strings.Contains(logs.String(), "unknown on_row_error") {
		t.Fatalf("logs missing unknown on_row_error warning: %q", logs.String())
	}
	// A hook error is returned and not cached.
	clk.Advance(11 * time.Second)
	value = rowErrorDeadLetter
	hookErr = errors.New("meta read failed")
	if _, err := a.rowErrorMode(context.Background(), nil); !errors.Is(err, hookErr) {
		t.Fatalf("hook error = %v, want %v", err, hookErr)
	}
	hookErr = nil
	mode, err = a.rowErrorMode(context.Background(), nil)
	if err != nil || mode != rowErrorDeadLetter {
		t.Fatalf("after hook error rowErrorMode = (%q, %v), want (%q, nil)", mode, err, rowErrorDeadLetter)
	}

	// New defaults: no hook uses the hs_meta reader, nil clock is real, and the
	// dead-letter metric registers and reuses an existing collector.
	reg := prometheus.NewRegistry()
	a2, err := New(Options{Pool: &pgxpool.Pool{}, Registry: reg})
	if err != nil {
		t.Fatalf("New defaults: %v", err)
	}
	if a2.onRowError == nil || a2.clk == nil || a2.deadLetterCap != defaultDeadLetterCap {
		t.Fatalf("New defaults missing: onRowError=%v clk=%v cap=%d", a2.onRowError != nil, a2.clk, a2.deadLetterCap)
	}
	if _, err := New(Options{Pool: &pgxpool.Pool{}, Registry: reg}); err != nil {
		t.Fatalf("New reusing registry: %v", err)
	}
	// A dead-letter metric conflict is an error.
	badReg := prometheus.NewRegistry()
	if err := badReg.Register(prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hubsync_dead_letter_txns_total",
		Help: "conflict",
	}, []string{"channel"})); err != nil {
		t.Fatalf("register conflicting metric: %v", err)
	}
	if _, err := New(Options{Pool: &pgxpool.Pool{}, Registry: badReg, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}); err == nil {
		t.Fatal("New with conflicting dead letter metric type succeeded, want error")
	}
}
