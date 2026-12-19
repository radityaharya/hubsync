//go:build integration

package apply_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"hubsync/internal/apply"
)

func TestApply_ReloadsTableMetaOnConfigVersionBump(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			ctx := context.Background()
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.item (
				id text PRIMARY KEY,
				name text NOT NULL,
				updated_at timestamptz NOT NULL,
				updated_by text NOT NULL,
				deleted_at timestamptz
			)`)
			registerTable(t, pool, "app.item", "trading", "id")
			mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
				VALUES ('app.item', 'store', 'hub', false)`)
			mustExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES ('config_version', '1')
				ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)

			a := newApplier(t, pool, func(o *apply.Options) {
				o.ForceSequential = p.force
				o.Relay = true
			})

			// Batch 1: warms Applier.tables with lww=false, Relay=false.
			b1 := encodeBatch(t, header(uuid.New(), 0, 1, 1, 2),
				batchRow{c: 1, seq: 1, origin: "store1", table: "app.item", op: "I", pk: `{"id":"1"}`,
					row: `{"id":"1","name":"v1-keep","updated_at":"2026-01-01T12:00:00Z","updated_by":"store1"}`},
				batchRow{c: 1, seq: 2, origin: "store1", table: "app.item", op: "I", pk: `{"id":"2"}`,
					row: `{"id":"2","name":"v1-replace","updated_at":"2026-01-01T10:00:00Z","updated_by":"store1"}`})
			res, err := applyBatch(t, a, b1)
			if err != nil {
				t.Fatalf("batch 1 apply: %v", err)
			}
			if res != apply.Applied {
				t.Fatalf("batch 1 result = %q, want %q", res, apply.Applied)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_conflict_log`); got != 0 {
				t.Fatalf("batch 1 conflicts = %d, want 0", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != 0 {
				t.Fatalf("batch 1 outbox rows = %d, want 0", got)
			}

			// Simulate admin apply: enable LWW, add store->store relay, bump config_version to 2.
			mustExec(t, pool, `UPDATE hs_route SET lww = true WHERE table_name = 'app.item' AND from_group = 'store' AND to_group = 'hub'`)
			mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
				VALUES ('app.item', 'store', 'store', true)`)
			mustExec(t, pool, `UPDATE hs_meta SET value = '2' WHERE key = 'config_version'`)

			// Batch 2 on the SAME Applier: id=1 is an LWW loser, id=2 is an LWW winner.
			b2 := encodeBatch(t, header(uuid.New(), 1, 2, 1, 2),
				batchRow{c: 2, seq: 1, origin: "store1", table: "app.item", op: "U", pk: `{"id":"1"}`,
					row: `{"id":"1","name":"v2-stale","updated_at":"2026-01-01T08:00:00Z","updated_by":"store1"}`},
				batchRow{c: 2, seq: 2, origin: "store1", table: "app.item", op: "U", pk: `{"id":"2"}`,
					row: `{"id":"2","name":"v2-fresh","updated_at":"2026-01-01T14:00:00Z","updated_by":"store1"}`})
			res, err = applyBatch(t, a, b2)
			if err != nil {
				t.Fatalf("batch 2 apply: %v", err)
			}
			if res != apply.Applied {
				t.Fatalf("batch 2 result = %q, want %q", res, apply.Applied)
			}

			var name1, name2 string
			var ts1, ts2 time.Time
			if err := pool.QueryRow(ctx, `SELECT name, updated_at FROM app.item WHERE id = '1'`).Scan(&name1, &ts1); err != nil {
				t.Fatalf("select id=1: %v", err)
			}
			if err := pool.QueryRow(ctx, `SELECT name, updated_at FROM app.item WHERE id = '2'`).Scan(&name2, &ts2); err != nil {
				t.Fatalf("select id=2: %v", err)
			}
			wantTS1 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
			wantTS2 := time.Date(2026, 1, 1, 14, 0, 0, 0, time.UTC)
			if name1 != "v1-keep" || !ts1.Equal(wantTS1) {
				t.Errorf("id=1 = (%q, %s), want (%q, %s)", name1, ts1, "v1-keep", wantTS1)
			}
			if name2 != "v2-fresh" || !ts2.Equal(wantTS2) {
				t.Errorf("id=2 = (%q, %s), want (%q, %s)", name2, ts2, "v2-fresh", wantTS2)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_conflict_log WHERE table_name = 'app.item' AND decision = 'local_won'`); got != 1 {
				t.Errorf("local_won conflicts = %d, want 1", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_conflict_log WHERE table_name = 'app.item' AND decision = 'incoming_won'`); got != 1 {
				t.Errorf("incoming_won conflicts = %d, want 1", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.item'`); got != 2 {
				t.Errorf("batch 2 outbox rows = %d, want 2", got)
			}

			// Simulate admin apply removing the store->store relay route and bumping config_version to 3.
			mustExec(t, pool, `DELETE FROM hs_route WHERE table_name = 'app.item' AND from_group = 'store' AND to_group = 'store'`)
			mustExec(t, pool, `UPDATE hs_meta SET value = '3' WHERE key = 'config_version'`)

			b3 := encodeBatch(t, header(uuid.New(), 2, 3, 1, 1),
				batchRow{c: 3, seq: 1, origin: "store1", table: "app.item", op: "I", pk: `{"id":"3"}`,
					row: `{"id":"3","name":"v3-no-relay","updated_at":"2026-01-01T15:00:00Z","updated_by":"store1"}`})
			res, err = applyBatch(t, a, b3)
			if err != nil {
				t.Fatalf("batch 3 apply: %v", err)
			}
			if res != apply.Applied {
				t.Fatalf("batch 3 result = %q, want %q", res, apply.Applied)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.item WHERE id = '3'`); got != 1 {
				t.Errorf("id=3 rows = %d, want 1", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.item'`); got != 2 {
				t.Errorf("batch 3 outbox rows = %d, want 2 (no new relay)", got)
			}
		})
	}
}

func TestApply_ConcurrentConfigVersionBump(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.item (
		id text PRIMARY KEY,
		name text NOT NULL,
		updated_at timestamptz NOT NULL,
		updated_by text NOT NULL,
		deleted_at timestamptz
	)`)
	registerTable(t, pool, "app.item", "trading", "id")
	mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
		VALUES ('app.item', 'store', 'hub', false)`)
	mustExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES ('config_version', '1')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)

	a := newApplier(t, pool, func(o *apply.Options) {
		o.Relay = true
	})

	// Warm cache at config_version=1.
	warm := encodeBatch(t, header(uuid.New(), 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, origin: "store1", table: "app.item", op: "I", pk: `{"id":"warm"}`,
			row: `{"id":"warm","name":"w","updated_at":"2026-01-01T10:00:00Z","updated_by":"store1"}`})
	if _, err := applyBatch(t, a, warm); err != nil {
		t.Fatalf("warm apply: %v", err)
	}

	const workers = 8
	const perWorker = 5
	start := make(chan struct{})
	errCh := make(chan error, workers*perWorker+1)
	var wg sync.WaitGroup

	// Concurrent config bump mid-flight.
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		_, err := pool.Exec(context.Background(), `
			WITH r1 AS (
				UPDATE hs_route SET lww = true WHERE table_name = 'app.item' AND from_group = 'store' AND to_group = 'hub'
			), r2 AS (
				INSERT INTO hs_route (table_name, from_group, to_group, lww)
				VALUES ('app.item', 'store', 'store', true)
			)
			UPDATE hs_meta SET value = '2' WHERE key = 'config_version'
		`)
		if err != nil {
			errCh <- fmt.Errorf("config bump: %w", err)
		}
	}()

	for w := range workers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			for i := range perWorker {
				id := fmt.Sprintf("w%d-r%d", w, i)
				c := int64(100 + w*perWorker + i)
				b := encodeBatch(t, header(uuid.New(), c-1, c, 1, 1),
					batchRow{
						c: c, seq: 1, origin: "store1", table: "app.item", op: "I",
						pk:  fmt.Sprintf(`{"id":%q}`, id),
						row: fmt.Sprintf(`{"id":%q,"name":"v","updated_at":"2026-01-01T12:00:00Z","updated_by":"store1"}`, id),
					})
				if _, err := applyBatch(t, a, b); err != nil {
					errCh <- fmt.Errorf("worker %d iter %d: %w", w, i, err)
					return
				}
			}
		}(w)
	}

	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}

	// After the concurrent bump completes, a new batch must observe config_version=2
	// and relay its row into hs_outbox.
	after := encodeBatch(t, header(uuid.New(), 999, 1000, 1, 1),
		batchRow{c: 1000, seq: 1, origin: "store1", table: "app.item", op: "I", pk: `{"id":"after"}`,
			row: `{"id":"after","name":"after","updated_at":"2026-01-01T15:00:00Z","updated_by":"store1"}`})
	if _, err := applyBatch(t, a, after); err != nil {
		t.Fatalf("after apply: %v", err)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.item' AND pk = '{"id":"after"}'::jsonb`); got != 1 {
		t.Errorf("post-bump relayed rows for id=after = %d, want 1", got)
	}
}
