//go:build integration

package apply_test

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"hubsync/internal/apply"
	"hubsync/internal/wire"
)

type advOutcome struct {
	res apply.Result
	err error
}

// advRace runs fn(i) on n goroutines released together.
func advRace(n int, fn func(i int) advOutcome) []advOutcome {
	out := make([]advOutcome, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			out[i] = fn(i)
		}()
	}
	close(start)
	wg.Wait()
	return out
}

// TestAdvConcurrent_SameBatchTwice: the same (peer, batch_id) delivered by
// many goroutines at once (separate Appliers and a shared one) is applied
// exactly once and every other delivery is Duplicate; with Relay the relay
// rows are written once (spec section 8: applying the same batch twice has the
// same effect as applying it once).
func TestAdvConcurrent_SameBatchTwice(t *testing.T) {
	for _, relay := range []bool{false, true} {
		name := "plain"
		if relay {
			name = "relay"
		}
		t.Run(name, func(t *testing.T) {
			pool := setupFastPathDB(t)
			if relay {
				addRelayRoute(t, pool, "app.items")
				addStoreToHubRoute(t, pool, "app.items")
			}
			shared := newApplier(t, pool, func(o *apply.Options) { o.Relay = relay })
			body := advBody(t,
				advI("app.items", `{"id":1}`, `{"id":1,"name":"a","qty":1}`),
				advU("app.items", `{"id":1}`, `{"id":1,"name":"b","qty":2}`),
				advI("app.items", `{"id":2}`, `{"id":2,"name":"c","qty":3}`),
				advI("app.kv", `{"k":"x"}`, `{"k":"x","v":"1"}`))
			const n = 8
			out := advRace(n, func(i int) advOutcome {
				a := shared
				if i%2 == 1 {
					a = newApplier(t, pool, func(o *apply.Options) { o.Relay = relay })
				}
				res, err := a.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewReader(body)))
				return advOutcome{res, err}
			})
			applied, dup := 0, 0
			for i, o := range out {
				switch {
				case o.err != nil:
					t.Fatalf("delivery %d: %v", i, o.err)
				case o.res == apply.Applied:
					applied++
				case o.res == apply.Duplicate:
					dup++
				}
			}
			if applied != 1 || dup != n-1 {
				t.Fatalf("applied=%d duplicate=%d, want 1 and %d", applied, dup, n-1)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 1 {
				t.Fatalf("hs_applied_batch rows = %d", got)
			}
			if got := advScalar(t, pool, `SELECT string_agg(id||name||qty, ',' ORDER BY id) FROM app.items`); got != "1b2,2c3" {
				t.Fatalf("items = %s", got)
			}
			if relay {
				if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.items'`); got != 2 {
					t.Fatalf("relayed rows = %d, want 2 (written once)", got)
				}
				if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn WHERE commit_no IS NOT NULL`); got != 1 {
					t.Fatalf("hub transactions = %d, want 1", got)
				}
			}
		})
	}
}

// TestAdvConcurrent_SameFailingBatchLeavesNothing: when the batch fails, every
// concurrent delivery fails, none is reported Applied or Duplicate, and no
// trace remains.
func TestAdvConcurrent_SameFailingBatchLeavesNothing(t *testing.T) {
	pool := setupFastPathDB(t)
	mustExec(t, pool, `ALTER TABLE app.items ADD CONSTRAINT q_small CHECK (qty < 10)`)
	body := advBody(t,
		advI("app.kv", `{"k":"x"}`, `{"k":"x","v":"1"}`),
		advI("app.items", `{"id":1}`, `{"id":1,"name":"a","qty":99}`))
	out := advRace(6, func(i int) advOutcome {
		a := newApplier(t, pool)
		res, err := a.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewReader(body)))
		return advOutcome{res, err}
	})
	for i, o := range out {
		if !errors.Is(o.err, wire.ErrApplyFailed) {
			t.Fatalf("delivery %d = (%q, %v), want apply_failed", i, o.res, o.err)
		}
	}
	advNothingApplied(t, pool, "app.items", "app.kv")
}

// TestAdvConcurrent_SuccessorWaitsForMidFlightPredecessor: batch B (the
// successor, same key) is applied while batch A is still inside its
// transaction. B must wait for A's row lock, then apply on top of A: no error,
// no lost update, final value from B.
func TestAdvConcurrent_SuccessorWaitsForMidFlightPredecessor(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupFastPathDB(t)
			mustExec(t, pool, `CREATE FUNCTION app.slow_row() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN IF NEW.name = 'A' THEN PERFORM pg_sleep(1.5); END IF; RETURN NULL; END $$`)
			mustExec(t, pool, `CREATE TRIGGER slow_row AFTER INSERT OR UPDATE ON app.items
				FOR EACH ROW EXECUTE FUNCTION app.slow_row()`)
			a1 := advApplier(t, pool, p.force)
			a2 := advApplier(t, pool, p.force)
			bodyA := advBody(t, advI("app.items", `{"id":1}`, `{"id":1,"name":"A","qty":1}`),
				advI("app.items", `{"id":2}`, `{"id":2,"name":"A","qty":1}`))
			bodyB := advBody(t, advU("app.items", `{"id":1}`, `{"id":1,"name":"B","qty":2}`),
				advI("app.kv", `{"k":"x"}`, `{"k":"x","v":"after"}`))

			aDone := make(chan advOutcome, 1)
			aStarted := time.Now()
			go func() {
				res, err := a1.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewReader(bodyA)))
				aDone <- advOutcome{res, err}
			}()
			time.Sleep(400 * time.Millisecond) // A is mid-transaction: its AFTER trigger sleeps while the id=1 row is written but uncommitted
			bRes, bErr := a2.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewReader(bodyB)))
			bWaited := time.Since(aStarted)
			aOut := <-aDone
			if aOut.err != nil || aOut.res != apply.Applied {
				t.Fatalf("predecessor = (%q, %v)", aOut.res, aOut.err)
			}
			if bErr != nil || bRes != apply.Applied {
				t.Fatalf("successor = (%q, %v)", bRes, bErr)
			}
			if bWaited < time.Second {
				t.Fatalf("successor finished after %s: it did not wait for the predecessor's lock", bWaited)
			}
			if got := advScalar(t, pool, `SELECT name||qty FROM app.items WHERE id=1`); got != "B2" {
				t.Fatalf("id1 = %s, want B2 (successor applied on top)", got)
			}
			if got := advScalar(t, pool, `SELECT name FROM app.items WHERE id=2`); got != "A" {
				t.Fatalf("id2 = %s", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 2 {
				t.Fatalf("hs_applied_batch rows = %d, want 2", got)
			}
		})
	}
}

// TestAdvConcurrent_ManyDisjointBatchesAndOneHotKey: 12 distinct batches race;
// half touch one hot key, all must apply (deadlock-free: rows in one table are
// upserted in a fixed order per batch), counts and uniqueness hold.
func TestAdvConcurrent_ManyDisjointBatchesAndOneHotKey(t *testing.T) {
	pool := setupFastPathDB(t)
	const n = 12
	bodies := make([][]byte, n)
	for i := range bodies {
		rows := []batchRow{
			advI("app.kv", `{"k":"hot"}`, `{"k":"hot","v":"`+string(rune('a'+i))+`"}`),
		}
		for j := 0; j < 20; j++ {
			id := i*100 + j + 1
			rows = append(rows, advI("app.items", `{"id":`+strconv.Itoa(id)+`}`, `{"id":`+strconv.Itoa(id)+`,"name":"n","qty":1}`))
		}
		bodies[i] = advBody(t, rows...)
	}
	out := advRace(n, func(i int) advOutcome {
		a := newApplier(t, pool)
		res, err := a.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewReader(bodies[i])))
		return advOutcome{res, err}
	})
	for i, o := range out {
		if o.err != nil || o.res != apply.Applied {
			t.Fatalf("batch %d = (%q, %v)", i, o.res, o.err)
		}
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.items`); got != n*20 {
		t.Fatalf("items = %d, want %d", got, n*20)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.kv WHERE k = 'hot'`); got != 1 {
		t.Fatalf("hot rows = %d", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != n {
		t.Fatalf("hs_applied_batch = %d, want %d", got, n)
	}
}
