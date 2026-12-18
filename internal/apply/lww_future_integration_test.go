//go:build integration

package apply_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/wire"
)

func TestLWW_FutureTimestampGuard(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	within := base.Add(5 * time.Minute).Format(time.RFC3339)
	future := base.Add(5*time.Minute + time.Second).Format(time.RFC3339)

	t.Run("within skew applies", func(t *testing.T) {
		for _, forceSeq := range []bool{false, true} {
			pool := setupLWWDB(t)
			clk := &clock.Fake{T: base}
			a := newApplier(t, pool, func(o *apply.Options) {
				o.Clock = clk
				o.MaxFutureSkew = 5 * time.Minute
				o.ForceSequential = forceSeq
			})
			body := encodeBatch(t, header(uuid.New(), 0, 1, 1, 1),
				batchRow{c: 1, seq: 1, origin: "storeA", table: lwwTable, op: "I", pk: lwwPKJSON("c1"),
					row: lwwRowJSON("c1", "ok", within, "storeA")})
			if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
				t.Fatalf("apply within skew (seq=%v) = (%q, %v)", forceSeq, res, err)
			}
		}
	})

	t.Run("beyond skew rejected in block mode", func(t *testing.T) {
		for _, forceSeq := range []bool{false, true} {
			t.Run(fmt.Sprintf("seq=%v", forceSeq), func(t *testing.T) {
				pool := setupLWWDB(t)
				clk := &clock.Fake{T: base}
				reg := prometheus.NewRegistry()
				a := newApplier(t, pool, func(o *apply.Options) {
					o.Clock = clk
					o.MaxFutureSkew = 5 * time.Minute
					o.ForceSequential = forceSeq
					o.Registry = reg
				})
				const secret = "future_secret_value_42"
				body := encodeBatch(t, header(uuid.New(), 0, 1, 1, 1),
					batchRow{c: 1, seq: 1, origin: "storeA", table: lwwTable, op: "I", pk: lwwPKJSON("c1"),
						row: lwwRowJSON("c1", secret, future, "storeA")})
				res, err := applyBatch(t, a, body)
				if res != "" || !errors.Is(err, wire.ErrApplyFailed) || !errors.Is(err, apply.ErrFutureTimestamp) {
					t.Fatalf("apply future = (%q, %v), want apply_failed + ErrFutureTimestamp", res, err)
				}
				if status, code := wire.Status(err); status != 422 || code != "apply_failed" {
					t.Fatalf("wire.Status = (%d, %q), want (422, apply_failed)", status, code)
				}
				if strings.Contains(err.Error(), secret) {
					t.Fatalf("error leaked row contents: %q", err)
				}
				if got := mustCount(t, pool, `SELECT count(*) FROM app.customer`); got != 0 {
					t.Fatalf("customer rows = %d, want 0 (rejected, not clamped)", got)
				}
				if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 0 {
					t.Fatalf("hs_applied_batch rows = %d, want 0", got)
				}
				if got := counterValue(t, reg, "hubsync_lww_future_rejected_total",
					map[string]string{"table": lwwTable}); got != 1 {
					t.Fatalf("hubsync_lww_future_rejected_total = %v, want 1", got)
				}
			})
		}
	})

	t.Run("zero skew disables guard", func(t *testing.T) {
		pool := setupLWWDB(t)
		clk := &clock.Fake{T: base}
		a := newApplier(t, pool, func(o *apply.Options) {
			o.Clock = clk
			o.MaxFutureSkew = 0
		})
		body := encodeBatch(t, header(uuid.New(), 0, 1, 1, 1),
			batchRow{c: 1, seq: 1, origin: "storeA", table: lwwTable, op: "I", pk: lwwPKJSON("c1"),
				row: lwwRowJSON("c1", "far", "2099-01-01T00:00:00Z", "storeA")})
		if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
			t.Fatalf("apply with guard disabled = (%q, %v), want applied", res, err)
		}
	})

	t.Run("dead_letter rejects whole future transaction", func(t *testing.T) {
		pool := setupLWWDB(t)
		clk := &clock.Fake{T: base}
		reg := prometheus.NewRegistry()
		a := newApplier(t, pool, func(o *apply.Options) {
			o.Clock = clk
			o.MaxFutureSkew = 5 * time.Minute
			o.Registry = reg
		})
		setOnRowErrorMode(t, pool, "dead_letter")
		body := encodeBatch(t, header(uuid.New(), 0, 2, 2, 2),
			batchRow{c: 1, seq: 1, origin: "storeA", table: lwwTable, op: "I", pk: lwwPKJSON("c1"),
				row: lwwRowJSON("c1", "valid", within, "storeA")},
			batchRow{c: 2, seq: 1, origin: "storeA", table: lwwTable, op: "I", pk: lwwPKJSON("c2"),
				row: lwwRowJSON("c2", "poison", future, "storeA")})
		res, err := applyBatch(t, a, body)
		if err != nil || res != apply.Applied {
			t.Fatalf("dead_letter apply = (%q, %v), want applied", res, err)
		}
		if got := a.LastDeadLettered(); got != 1 {
			t.Fatalf("LastDeadLettered = %d, want 1", got)
		}
		if got := mustCount(t, pool, `SELECT count(*) FROM app.customer WHERE customer_id = 'c1'`); got != 1 {
			t.Fatalf("valid row c1 = %d, want 1", got)
		}
		if got := mustCount(t, pool, `SELECT count(*) FROM app.customer WHERE customer_id = 'c2'`); got != 0 {
			t.Fatalf("future row c2 = %d, want 0", got)
		}
		if got := mustCount(t, pool, `SELECT count(*) FROM hs_dead_letter
			WHERE error = 'apply: future_updated_at' AND commit_no = 2`); got != 1 {
			t.Fatalf("future dead letter rows = %d, want 1 with distinct error text", got)
		}
		if got := counterValue(t, reg, "hubsync_lww_future_rejected_total",
			map[string]string{"table": lwwTable}); got != 1 {
			t.Fatalf("hubsync_lww_future_rejected_total = %v, want 1", got)
		}
	})
}
