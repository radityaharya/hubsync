//go:build integration

package chaos

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/hub"
	"hubsync/internal/syncconf"
)

var modes = []string{"row", "statement"}

// Delete everything and re-insert the same keys in one transaction, plus
// insert-then-delete and key flip-flop inside one transaction.
func TestChaosDeleteAllThenReinsertSameKeys(t *testing.T) {
	t.Parallel()
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, 1)
			r.ddl(`CREATE TABLE public.hv (id int PRIMARY KEY, v text, w int)`)
			r.applySync(syncYAML(mode, "public.hv"))
			sp := r.spoke().Pool
			mustExec(t, sp, `INSERT INTO public.hv SELECT g, 'old' || g, g FROM generate_series(1, 200) g`)
			r.converge(40*time.Second, verifyOpts{})

			if err := inTx(sp, func(tx pgx.Tx) error {
				if err := txExec(tx, `DELETE FROM public.hv`); err != nil {
					return err
				}
				// same keys, different values; plus keys that never existed
				if err := txExec(tx, `INSERT INTO public.hv SELECT g, 'new' || g, -g FROM generate_series(1, 200) g`); err != nil {
					return err
				}
				// insert then delete in the same transaction: net nothing
				if err := txExec(tx, `INSERT INTO public.hv VALUES (1000, 'ghost', 1)`); err != nil {
					return err
				}
				if err := txExec(tx, `DELETE FROM public.hv WHERE id = 1000`); err != nil {
					return err
				}
				// delete + insert + delete + insert of one key
				if err := txExec(tx, `DELETE FROM public.hv WHERE id = 7`); err != nil {
					return err
				}
				if err := txExec(tx, `INSERT INTO public.hv VALUES (7, 'flip', 1)`); err != nil {
					return err
				}
				if err := txExec(tx, `DELETE FROM public.hv WHERE id = 7`); err != nil {
					return err
				}
				return txExec(tx, `INSERT INTO public.hv VALUES (7, 'flop', 2)`)
			}); err != nil {
				t.Fatal(err)
			}
			r.converge(40*time.Second, verifyOpts{})
			r.waitStrict(10*time.Second, "public.hv", "id")
			if got := queryStr(t, r.hub.Pool, `SELECT v FROM public.hv WHERE id = 7`); got != "flop" {
				t.Fatalf("hub id=7 v=%q, want flop", got)
			}
			// delete everything, commit, then re-insert in the next transaction
			mustExec(t, sp, `DELETE FROM public.hv`)
			mustExec(t, sp, `INSERT INTO public.hv SELECT g, 'third', g FROM generate_series(1, 50) g`)
			r.converge(40*time.Second, verifyOpts{})
			r.waitStrict(10*time.Second, "public.hv", "id")
			r.assertNothingStuck()
		})
	}
}

// Update of a primary key. Row mode captures it as D(old)+I(new); statement
// mode refuses it at write time.
func TestChaosPrimaryKeyUpdate(t *testing.T) {
	t.Parallel()
	t.Run("row", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, 1)
		r.ddl(`CREATE TABLE public.hv (id int PRIMARY KEY, v text)`)
		r.applySync(syncYAML("row", "public.hv"))
		sp := r.spoke().Pool
		mustExec(t, sp, `INSERT INTO public.hv SELECT g, 'v' || g FROM generate_series(1, 10) g`)
		r.converge(30*time.Second, verifyOpts{})
		mustExec(t, sp, `UPDATE public.hv SET id = id + 1000 WHERE id <= 5`)
		r.converge(30*time.Second, verifyOpts{})
		// key swap through a temporary key, in one transaction
		if err := inTx(sp, func(tx pgx.Tx) error {
			for _, q := range []string{
				`UPDATE public.hv SET id = 99 WHERE id = 6`,
				`UPDATE public.hv SET id = 6 WHERE id = 7`,
				`UPDATE public.hv SET id = 7 WHERE id = 99`,
				`UPDATE public.hv SET id = 8, v = 'moved' WHERE id = 8`, // no-op key, value change
				`UPDATE public.hv SET id = 2000 WHERE id = 1001`,
				`UPDATE public.hv SET id = 1001 WHERE id = 2000`, // back again
			} {
				if err := txExec(tx, q); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		r.converge(30*time.Second, verifyOpts{})
		r.waitStrict(10*time.Second, "public.hv", "id")
		if got := queryStr(t, r.hub.Pool, `SELECT v FROM public.hv WHERE id = 6`); got != "v7" {
			t.Fatalf("hub id=6 v=%q after the swap, want v7", got)
		}
		r.assertNothingStuck()
	})
	t.Run("statement_rejected_at_write", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, 1)
		r.ddl(`CREATE TABLE public.hv (id int PRIMARY KEY, v text)`)
		r.applySync(syncYAML("statement", "public.hv"))
		sp := r.spoke().Pool
		mustExec(t, sp, `INSERT INTO public.hv VALUES (1, 'a'), (2, 'b')`)
		r.converge(30*time.Second, verifyOpts{})
		_, err := sp.Exec(ctxBG(), `UPDATE public.hv SET id = 10 WHERE id = 1`)
		if err == nil || !strings.Contains(err.Error(), "primary key of public.hv cannot change in statement mode") {
			t.Fatalf("pk update in statement mode: %v", err)
		}
		obs(t, "pk update, statement mode: %v", err)
		r.converge(30*time.Second, verifyOpts{})
		r.assertNothingStuck()
	})
}

// TRUNCATE on a captured table is blocked outside the loader (spec section 4).
func TestChaosTruncateCapturedTable(t *testing.T) {
	t.Parallel()
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, 1)
			r.ddl(`CREATE TABLE public.hv (id int PRIMARY KEY, v int)`,
				`CREATE TABLE public.other (id int PRIMARY KEY)`,
				`CREATE TABLE public.par (id int PRIMARY KEY)`,
				`CREATE TABLE public.kid (id int PRIMARY KEY, par_id int REFERENCES public.par DEFERRABLE INITIALLY IMMEDIATE)`)
			r.applySync(syncYAML(mode, "public.hv", "public.par", "public.kid"))
			sp := r.spoke().Pool
			mustExec(t, sp, `INSERT INTO public.hv VALUES (1, 1), (2, 2)`)
			mustExec(t, sp, `INSERT INTO public.par VALUES (1)`)
			mustExec(t, sp, `INSERT INTO public.kid VALUES (1, 1)`)
			r.converge(30*time.Second, verifyOpts{})
			for _, q := range []string{`TRUNCATE public.hv`, `TRUNCATE public.hv RESTART IDENTITY`, `TRUNCATE public.hv, public.other`, `TRUNCATE public.par, public.kid`, `TRUNCATE public.kid`} {
				_, err := sp.Exec(ctxBG(), q)
				if err == nil {
					t.Fatalf("%s succeeded on a captured table", q)
				}
				if !strings.Contains(err.Error(), "hubsync: TRUNCATE is not allowed on synced table") {
					t.Fatalf("%s: unclear error: %v", q, err)
				}
				obs(t, "%s (%s mode): %v", q, mode, err)
			}
			// a table that is only referenced by a synced FK: PostgreSQL itself refuses first
			_, err := sp.Exec(ctxBG(), `TRUNCATE public.par`)
			if err == nil {
				t.Fatal("TRUNCATE public.par succeeded")
			}
			obs(t, "TRUNCATE of a referenced synced table (%s mode): %v", mode, err)
			// a non-synced table is untouched by the guard
			mustExec(t, sp, `TRUNCATE public.other`)
			if n := queryInt(t, sp, `SELECT count(*) FROM public.hv`); n != 2 {
				t.Fatalf("rows after blocked truncates = %d", n)
			}
			r.converge(30*time.Second, verifyOpts{})
			r.assertNothingStuck()
		})
	}
}

// ON DELETE CASCADE chain across 4 tables.
func TestChaosCascadeChain4(t *testing.T) {
	t.Parallel()
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, 1)
			r.ddl(
				`CREATE TABLE public.c1 (id int PRIMARY KEY, v text)`,
				`CREATE TABLE public.c2 (id int PRIMARY KEY, p int NOT NULL REFERENCES public.c1 ON DELETE CASCADE DEFERRABLE INITIALLY IMMEDIATE, v text)`,
				`CREATE TABLE public.c3 (id int PRIMARY KEY, p int NOT NULL REFERENCES public.c2 ON DELETE CASCADE DEFERRABLE INITIALLY IMMEDIATE, v text)`,
				`CREATE TABLE public.c4 (id int PRIMARY KEY, p int NOT NULL REFERENCES public.c3 ON DELETE CASCADE DEFERRABLE INITIALLY IMMEDIATE, v text)`,
			)
			r.applySync(syncYAML(mode, "public.c1", "public.c2", "public.c3", "public.c4"))
			sp := r.spoke().Pool
			mustExec(t, sp, `INSERT INTO public.c1 SELECT g, 'a' FROM generate_series(1, 20) g`)
			mustExec(t, sp, `INSERT INTO public.c2 SELECT g, (g % 20) + 1, 'b' FROM generate_series(1, 100) g`)
			mustExec(t, sp, `INSERT INTO public.c3 SELECT g, (g % 100) + 1, 'c' FROM generate_series(1, 400) g`)
			mustExec(t, sp, `INSERT INTO public.c4 SELECT g, (g % 400) + 1, 'd' FROM generate_series(1, 1000) g`)
			r.converge(60*time.Second, verifyOpts{})
			// delete half of the roots: cascades through 3 levels
			mustExec(t, sp, `DELETE FROM public.c1 WHERE id % 2 = 0`)
			r.converge(60*time.Second, verifyOpts{})
			left := queryInt(t, sp, `SELECT count(*) FROM public.c4`)
			if left == 1000 || left == 0 {
				t.Fatalf("cascade did not run as expected on the spoke: c4 rows %d", left)
			}
			// one transaction: delete a root and re-insert the whole subtree under the same keys
			if err := inTx(sp, func(tx pgx.Tx) error {
				if err := txExec(tx, `DELETE FROM public.c1 WHERE id = 3`); err != nil {
					return err
				}
				if err := txExec(tx, `INSERT INTO public.c1 VALUES (3, 'again')`); err != nil {
					return err
				}
				if err := txExec(tx, `INSERT INTO public.c2 VALUES (5001, 3, 'again')`); err != nil {
					return err
				}
				if err := txExec(tx, `INSERT INTO public.c3 VALUES (5001, 5001, 'again')`); err != nil {
					return err
				}
				return txExec(tx, `INSERT INTO public.c4 VALUES (5001, 5001, 'again')`)
			}); err != nil {
				t.Fatal(err)
			}
			mustExec(t, sp, `DELETE FROM public.c1`)
			r.converge(60*time.Second, verifyOpts{})
			for _, tb := range []string{"c1", "c2", "c3", "c4"} {
				if n := queryInt(t, r.hub.Pool, `SELECT count(*) FROM public.`+tb); n != 0 {
					t.Fatalf("hub %s rows = %d after deleting every root", tb, n)
				}
			}
			r.assertNothingStuck()
		})
	}
}

// Self-referencing FK, including a cycle, inserted and deleted out of order in
// one transaction (constraints deferred by the application).
func TestChaosSelfReferencingFK(t *testing.T) {
	t.Parallel()
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, 1)
			r.ddl(`CREATE TABLE public.tree (id int PRIMARY KEY, parent int REFERENCES public.tree DEFERRABLE INITIALLY IMMEDIATE, name text)`)
			r.applySync(syncYAML(mode, "public.tree"))
			sp := r.spoke().Pool
			// children before parents, a root, and a two-row cycle
			if err := inTx(sp, func(tx pgx.Tx) error {
				if err := txExec(tx, `SET CONSTRAINTS ALL DEFERRED`); err != nil {
					return err
				}
				return txExec(tx, `INSERT INTO public.tree VALUES (5, 4, 'e'), (4, 3, 'd'), (3, 2, 'c'), (2, 1, 'b'), (1, NULL, 'a'), (10, 11, 'x'), (11, 10, 'y')`)
			}); err != nil {
				t.Fatal(err)
			}
			r.converge(40*time.Second, verifyOpts{})
			// re-parent and delete a branch in one transaction
			if err := inTx(sp, func(tx pgx.Tx) error {
				if err := txExec(tx, `SET CONSTRAINTS ALL DEFERRED`); err != nil {
					return err
				}
				if err := txExec(tx, `DELETE FROM public.tree WHERE id IN (2, 3)`); err != nil {
					return err
				}
				return txExec(tx, `UPDATE public.tree SET parent = 1 WHERE id = 4`)
			}); err != nil {
				t.Fatal(err)
			}
			r.converge(40*time.Second, verifyOpts{})
			// break the cycle and delete everything
			if err := inTx(sp, func(tx pgx.Tx) error {
				if err := txExec(tx, `SET CONSTRAINTS ALL DEFERRED`); err != nil {
					return err
				}
				return txExec(tx, `DELETE FROM public.tree`)
			}); err != nil {
				t.Fatal(err)
			}
			r.converge(40*time.Second, verifyOpts{})
			r.assertNothingStuck()
		})
	}
}

// Deferred FKs (INITIALLY DEFERRED on both sides) and a NOT DEFERRABLE FK.
func TestChaosDeferredAndNotDeferrableFK(t *testing.T) {
	t.Parallel()
	for _, mode := range modes {
		t.Run(mode+"/initially_deferred", func(t *testing.T) {
			t.Parallel()
			r := newRig(t, 1)
			r.ddl(`CREATE TABLE public.par (id int PRIMARY KEY, v int)`,
				`CREATE TABLE public.kid (id int PRIMARY KEY, par_id int NOT NULL REFERENCES public.par DEFERRABLE INITIALLY DEFERRED)`)
			r.applySync(syncYAML(mode, "public.par", "public.kid"))
			sp := r.spoke().Pool
			// child first, parent later in the same transaction
			if err := inTx(sp, func(tx pgx.Tx) error {
				if err := txExec(tx, `INSERT INTO public.kid SELECT g, g FROM generate_series(1, 50) g`); err != nil {
					return err
				}
				return txExec(tx, `INSERT INTO public.par SELECT g, 1 FROM generate_series(1, 50) g`)
			}); err != nil {
				t.Fatal(err)
			}
			r.converge(40*time.Second, verifyOpts{})
			// parent deleted before its child in the same transaction
			if err := inTx(sp, func(tx pgx.Tx) error {
				if err := txExec(tx, `DELETE FROM public.par`); err != nil {
					return err
				}
				return txExec(tx, `DELETE FROM public.kid`)
			}); err != nil {
				t.Fatal(err)
			}
			r.converge(40*time.Second, verifyOpts{})
			r.assertNothingStuck()
		})
		// A NOT DEFERRABLE key between synced tables is rejected by plan
		// (TestChaosPlanRejectsNotDeferrableFK); the spec form is DEFERRABLE
		// INITIALLY IMMEDIATE, exercised here with the same plain batches.
		t.Run(mode+"/initially_immediate_plain_batches", func(t *testing.T) {
			t.Parallel()
			r := newRig(t, 1)
			r.ddl(`CREATE TABLE public.par (id int PRIMARY KEY, v int)`,
				`CREATE TABLE public.kid (id int PRIMARY KEY, par_id int NOT NULL REFERENCES public.par DEFERRABLE INITIALLY IMMEDIATE)`)
			r.applySync(syncYAML(mode, "public.par", "public.kid"))
			sp := r.spoke().Pool
			mustExec(t, sp, `INSERT INTO public.par SELECT g, 1 FROM generate_series(1, 30) g`)
			mustExec(t, sp, `INSERT INTO public.kid SELECT g, g FROM generate_series(1, 30) g`)
			mustExec(t, sp, `DELETE FROM public.kid WHERE id <= 10`)
			mustExec(t, sp, `DELETE FROM public.par WHERE id <= 10`)
			mustExec(t, sp, `INSERT INTO public.par VALUES (100, 1)`)
			mustExec(t, sp, `INSERT INTO public.kid VALUES (100, 100)`)
			r.converge(40*time.Second, verifyOpts{})
			r.assertNothingStuck()
		})
	}
}

// A batch that deletes child rows and inserts a new parent plus a new child
// broke on a NOT DEFERRABLE foreign key. Spec section 3 requires DEFERRABLE
// and admin plan now rejects such a config, so the scenario is unreachable.
func TestChaosNotDeferrableFKMixedBatch(t *testing.T) {
	t.Parallel()
	t.Skip("NOT DEFERRABLE keys between synced tables are now rejected by admin plan (spec section 3), so this config cannot be applied; before that, a batch of [delete child rows] + [new parent and child] failed with apply_failed 23503 and blocked the channel")
	r := newRig(t, 1)
	r.ddl(`CREATE TABLE public.par (id int PRIMARY KEY, v int)`,
		`CREATE TABLE public.kid (id int PRIMARY KEY, par_id int NOT NULL REFERENCES public.par)`)
	r.applySync(syncYAML("row", "public.par", "public.kid"))
	sp := r.spoke().Pool
	mustExec(t, sp, `INSERT INTO public.par SELECT g, 1 FROM generate_series(1, 30) g`)
	mustExec(t, sp, `INSERT INTO public.kid SELECT g, g FROM generate_series(1, 30) g`)
	r.converge(30*time.Second, verifyOpts{})
	r.spokes[0].stop(t) // everything below lands in one batch
	mustExec(t, sp, `DELETE FROM public.kid WHERE id <= 10`)
	mustExec(t, sp, `INSERT INTO public.par VALUES (100, 1)`)
	mustExec(t, sp, `INSERT INTO public.kid VALUES (100, 100)`)
	r.spokes[0].start(t)
	r.converge(40*time.Second, verifyOpts{})
	r.assertNothingStuck()
}

// TestChaosPlanRejectsNotDeferrableFK: spec section 3, plan rejects a NOT
// DEFERRABLE foreign key between synced tables and apply refuses the config.
func TestChaosPlanRejectsNotDeferrableFK(t *testing.T) {
	t.Parallel()
	r := newRig(t, 0)
	r.ddl(`CREATE TABLE public.par (id int PRIMARY KEY)`, `CREATE TABLE public.kid (id int PRIMARY KEY, par_id int REFERENCES public.par)`)
	f, err := syncconf.Parse([]byte(syncYAML("row", "public.par", "public.kid")))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := admin.Plan(ctxBG(), r.hub.Pool, f)
	if err != nil {
		t.Fatal(err)
	}
	var found *admin.Problem
	for i, p := range plan.Problems {
		if p.Code == "fk_not_deferrable" {
			found = &plan.Problems[i]
		}
	}
	if found == nil {
		t.Fatalf("plan did not flag the non-deferrable FK: %+v", plan.Problems)
	}
	if found.Severity != admin.SeverityError {
		t.Fatalf("fk_not_deferrable severity = %v, want error (spec section 3)", found.Severity)
	}
	obs(t, "plan on a NOT DEFERRABLE FK: %s", found.String())
	if _, err := admin.Apply(ctxBG(), r.hub.Pool, f, admin.ApplyOptions{Confirm: true}); err == nil {
		t.Fatal("apply accepted a config with a NOT DEFERRABLE foreign key between synced tables")
	}
}

// A trigger on the spoke that raises. (1) application writes: the statement
// fails, nothing is captured. (2) apply of a hub-to-spoke batch: poison batch
// blocks the channel after max_attempts; dropping the trigger and
// `admin batch retry` unblocks.
func TestChaosSpokeTriggerRaises(t *testing.T) {
	t.Parallel()
	t.Run("application_write", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, 1)
		r.ddl(`CREATE TABLE public.hv (id int PRIMARY KEY, v int)`)
		r.applySync(syncYAML("row", "public.hv"))
		sp := r.spoke().Pool
		mustExec(t, sp, `CREATE FUNCTION boom() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.v = 13 THEN RAISE EXCEPTION 'unlucky %', NEW.id; END IF; RETURN NEW; END $$`)
		mustExec(t, sp, `CREATE TRIGGER zz_boom BEFORE INSERT ON public.hv FOR EACH ROW EXECUTE FUNCTION boom()`)
		before := queryInt(t, sp, `SELECT count(*) FROM hs_txn`)
		err := inTx(sp, func(tx pgx.Tx) error {
			if err := txExec(tx, `INSERT INTO public.hv VALUES (1, 1), (2, 2)`); err != nil {
				return err
			}
			return txExec(tx, `INSERT INTO public.hv VALUES (3, 13)`)
		})
		if err == nil || !strings.Contains(err.Error(), "unlucky 3") {
			t.Fatalf("expected the user trigger's error, got %v", err)
		}
		if after := queryInt(t, sp, `SELECT count(*) FROM hs_txn`); after != before {
			t.Fatalf("a failed transaction left %d hs_txn rows", after-before)
		}
		if n := queryInt(t, sp, `SELECT count(*) FROM hs_outbox`); n != 0 {
			t.Fatalf("a failed transaction left %d outbox rows", n)
		}
		mustExec(t, sp, `INSERT INTO public.hv VALUES (4, 4)`)
		r.converge(30*time.Second, verifyOpts{})
		r.assertNothingStuck()
	})

	t.Run("apply_of_hub_batch", func(t *testing.T) {
		t.Parallel()
		fake := &clock.Fake{T: time.Now().UTC()}
		r := newRigWith(t, 1, rigOpts{
			hub:   func(o *hub.Options) { o.MaxAttempts = 3 },
			clock: fake, rand: zeroRand{},
		})
		r.ddl(`CREATE TABLE public.cat (id int PRIMARY KEY, v int)`)
		r.applySync(`version: 1
channels:
  catalog:
    priority: 10
tables:
  public.cat:
    channel: catalog
    capture: row
routes:
  - tables: [public.cat]
    flows: [hub->store]
`)
		if err := installHubCapture(r, "public.cat"); err != nil {
			t.Fatal(err)
		}
		sp := r.spoke().Pool
		mustExec(t, sp, `CREATE FUNCTION boom() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.v = 13 THEN RAISE EXCEPTION 'unlucky %', NEW.id; END IF; RETURN NEW; END $$`)
		mustExec(t, sp, `CREATE TRIGGER zz_boom BEFORE INSERT ON public.cat FOR EACH ROW EXECUTE FUNCTION boom()`)
		mustExec(t, r.hub.Pool, `INSERT INTO public.cat VALUES (1, 1), (2, 13), (3, 3)`)
		var batch string
		waitFor(t, 60*time.Second, "hub batch blocked after max_attempts", func() (bool, string) {
			err := r.hub.Pool.QueryRow(ctxBG(), `SELECT batch_id::text FROM hs_batch WHERE peer = 'store1' AND status = 'failed' AND attempts > 3`).Scan(&batch)
			return err == nil, fmt.Sprint(err)
		})
		le := queryStr(t, r.hub.Pool, `SELECT status || '/attempts=' || attempts || '/' || coalesce(last_error,'') FROM hs_batch WHERE batch_id = $1`, batch)
		obs(t, "spoke trigger raising during apply of a hub batch: hub batch state: %s", le)
		if n := queryInt(t, sp, `SELECT count(*) FROM public.cat`); n != 0 {
			t.Fatalf("spoke applied %d rows of a failed batch (must be all or nothing)", n)
		}
		// later changes queue behind it, other channels are not affected
		mustExec(t, r.hub.Pool, `INSERT INTO public.cat VALUES (4, 4)`)
		mustExec(t, sp, `DROP TRIGGER zz_boom ON public.cat`)
		id := uuid.MustParse(batch)
		if err := admin.RetryBatch(ctxBG(), r.hub.Pool, id, "chaos"); err != nil {
			t.Fatalf("admin batch retry: %v", err)
		}
		fake.Advance(5*time.Minute + time.Second)
		r.converge(60*time.Second, verifyOpts{})
		r.assertNothingStuck()
	})
}

// Schema drift: an extra column on the spoke that the hub lacks, and a column
// type change. Both hold or block the channel; fixing the hub converges.
func TestChaosSchemaDrift(t *testing.T) {
	t.Parallel()
	for _, mode := range modes {
		t.Run(mode+"/extra_spoke_column", func(t *testing.T) {
			t.Parallel()
			r := newRig(t, 1)
			r.ddl(`CREATE TABLE public.hv (id int PRIMARY KEY, v int)`)
			r.applySync(syncYAML(mode, "public.hv"))
			sp := r.spoke().Pool
			mustExec(t, sp, `INSERT INTO public.hv VALUES (1, 1)`)
			r.converge(30*time.Second, verifyOpts{})
			mustExec(t, sp, `ALTER TABLE public.hv ADD COLUMN extra text DEFAULT 'x'`)
			mustExec(t, sp, `INSERT INTO public.hv VALUES (2, 2, 'e2')`)
			// the push is held: schema_mismatch, nothing applied, nothing failed
			waitFor(t, 30*time.Second, "schema_mismatch logged", func() (bool, string) {
				return strings.Contains(r.sink.tail(60), "schema_mismatch"), r.sink.tail(3)
			})
			time.Sleep(2 * time.Second)
			if n := queryInt(t, r.hub.Pool, `SELECT count(*) FROM public.hv`); n != 1 {
				t.Fatalf("hub rows = %d while the column is missing, want 1 (batch held)", n)
			}
			st := queryStr(t, sp, `SELECT string_agg(status || '/attempts=' || attempts, ',') FROM hs_batch WHERE status <> 'acked'`)
			obs(t, "spoke has an extra column the hub lacks (%s mode): hub answers schema_mismatch, spoke batch stays %s; log: %s", mode, st, lastLine(grepLines(r.sink.tail(60), "schema_mismatch")))
			if f := queryInt(t, sp, `SELECT count(*) FROM hs_batch WHERE status = 'failed'`); f != 0 {
				t.Fatalf("schema_mismatch must hold, not fail: %d failed batches", f)
			}
			// the hub gets the column (schema migration, hub first in reverse...): converges
			mustExec(t, r.hub.Pool, `ALTER TABLE public.hv ADD COLUMN extra text DEFAULT 'x'`)
			r.converge(90*time.Second, verifyOpts{})
			r.waitStrict(10*time.Second, "public.hv", "id")
			r.assertNothingStuck()
		})

		t.Run(mode+"/column_type_change", func(t *testing.T) {
			t.Parallel()
			fake := &clock.Fake{T: time.Now().UTC()}
			r := newRigWith(t, 1, rigOpts{clock: fake, rand: zeroRand{}})
			r.ddl(`CREATE TABLE public.hv (id int PRIMARY KEY, v int)`)
			r.applySync(syncYAML(mode, "public.hv"))
			sp := r.spoke().Pool
			mustExec(t, sp, `INSERT INTO public.hv VALUES (1, 1)`)
			r.converge(30*time.Second, verifyOpts{})
			// int -> bigint on the spoke only; small values still fit the hub
			mustExec(t, sp, `ALTER TABLE public.hv ALTER COLUMN v TYPE bigint`)
			mustExec(t, sp, `INSERT INTO public.hv VALUES (2, 2)`)
			r.converge(30*time.Second, verifyOpts{})
			// a value that does not fit the hub's int column
			mustExec(t, sp, `INSERT INTO public.hv VALUES (3, 5000000000)`)
			// The agent's max_attempts defaults to 10. Wait for the batch to be
			// definitively blocked (failed past max_attempts) so the test never
			// depends on racing the agent's early retries before the schema fix.
			const agentMaxAttempts = 10
			waitFor(t, 90*time.Second, "spoke batch blocked on the hub", func() (bool, string) {
				var status string
				var attempts int64
				err := sp.QueryRow(ctxBG(), `SELECT status, attempts FROM hs_batch WHERE status <> 'acked' ORDER BY created_at DESC LIMIT 1`).Scan(&status, &attempts)
				if err != nil {
					return false, err.Error()
				}
				return status == "failed" && attempts > agentMaxAttempts, fmt.Sprintf("status %s attempts %d", status, attempts)
			})
			le := queryStr(t, sp, `SELECT status || '/attempts=' || attempts || '/' || coalesce(left(last_error, 300),'') FROM hs_batch WHERE status <> 'acked'`)
			obs(t, "column type changed on the spoke (int->bigint) and a value that does not fit the hub (%s mode): spoke batch %s", mode, le)
			if n := queryInt(t, r.hub.Pool, `SELECT count(*) FROM public.hv WHERE id = 3`); n != 0 {
				t.Fatalf("hub applied part of a failed batch")
			}
			batchID := queryStr(t, sp, `SELECT batch_id::text FROM hs_batch WHERE status <> 'acked' ORDER BY created_at DESC LIMIT 1`)
			// Fix the hub column and explicitly unblock the failed batch (spec
			// section 5: a batch past max_attempts stays failed until operator
			// retry or skip).
			mustExec(t, r.hub.Pool, `ALTER TABLE public.hv ALTER COLUMN v TYPE bigint`)
			if err := admin.RetryBatch(ctxBG(), sp, uuid.MustParse(batchID), "chaos"); err != nil {
				t.Fatalf("admin batch retry: %v", err)
			}
			fake.Advance(5*time.Minute + time.Second)
			r.converge(90*time.Second, verifyOpts{})
			r.waitStrict(10*time.Second, "public.hv", "id")
			r.assertNothingStuck()
		})
	}

	t.Run("extra_hub_column_hub_to_spoke", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, 1)
		r.ddl(`CREATE TABLE public.cat (id int PRIMARY KEY, v int)`)
		r.applySync(`version: 1
channels:
  catalog:
    priority: 10
tables:
  public.cat:
    channel: catalog
    capture: row
routes:
  - tables: [public.cat]
    flows: [hub->store]
`)
		if err := installHubCapture(r, "public.cat"); err != nil {
			t.Fatal(err)
		}
		mustExec(t, r.hub.Pool, `INSERT INTO public.cat VALUES (1, 1)`)
		r.converge(40*time.Second, verifyOpts{})
		mustExec(t, r.hub.Pool, `ALTER TABLE public.cat ADD COLUMN extra text DEFAULT 'x'`)
		if err := installHubCapture(r, "public.cat"); err != nil {
			t.Fatal(err)
		}
		mustExec(t, r.hub.Pool, `INSERT INTO public.cat VALUES (2, 2, 'e2')`)
		time.Sleep(4 * time.Second)
		if n := queryInt(t, r.spoke().Pool, `SELECT count(*) FROM public.cat`); n != 1 {
			t.Fatalf("spoke rows = %d while it lacks the hub's column, want 1 (held)", n)
		}
		obs(t, "hub has an extra column the spoke lacks: hub->spoke batch is held; hub batches: %s; spoke log: %s",
			queryStr(t, r.hub.Pool, `SELECT coalesce(string_agg(status || '/attempts=' || attempts || '/' || coalesce(left(last_error,120),''), ','),'none') FROM hs_batch WHERE status <> 'acked'`),
			lastLine(grepLines(r.sink.tail(60), "mismatch")+"\n"))
		mustExec(t, r.spoke().Pool, `ALTER TABLE public.cat ADD COLUMN extra text DEFAULT 'x'`)
		r.converge(90*time.Second, verifyOpts{})
		r.assertNothingStuck()
	})
}

func grepLines(s, needle string) string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		if strings.Contains(l, needle) {
			out = append(out, l)
		}
	}
	return strings.Join(out, "\n")
}
