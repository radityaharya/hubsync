//go:build integration

package apply_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
)

func waitForBlockedApply(t *testing.T, pool *pgxpool.Pool, holderPID int32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		var blocked bool
		err := pool.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1
				  FROM pg_stat_activity
				 WHERE datname = current_database()
				   AND pid <> $1
				   AND pid <> pg_backend_pid()
				   AND wait_event_type = 'Lock'
				   AND $1 = ANY(pg_blocking_pids(pid))
			)`, holderPID).Scan(&blocked)
		if err != nil {
			t.Fatalf("poll pg_stat_activity: %v", err)
		}
		if blocked {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for apply backend to block on holder pid %d", holderPID)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

type conflictRowFull struct {
	tableName string
	pk        string
	origin    string
	decision  string
	localRow  map[string]any
	incoming  map[string]any
}

func readConflictRows(t *testing.T, pool *pgxpool.Pool) []conflictRowFull {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT table_name, pk::text, origin, decision, local_row::text, incoming::text
		  FROM hs_conflict_log
		 ORDER BY id`)
	if err != nil {
		t.Fatalf("select hs_conflict_log: %v", err)
	}
	defer rows.Close()
	var out []conflictRowFull
	for rows.Next() {
		var c conflictRowFull
		var localText, incText string
		if err := rows.Scan(&c.tableName, &c.pk, &c.origin, &c.decision, &localText, &incText); err != nil {
			t.Fatalf("scan hs_conflict_log: %v", err)
		}
		if err := json.Unmarshal([]byte(localText), &c.localRow); err != nil {
			t.Fatalf("decode local_row %q: %v", localText, err)
		}
		if err := json.Unmarshal([]byte(incText), &c.incoming); err != nil {
			t.Fatalf("decode incoming %q: %v", incText, err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows hs_conflict_log: %v", err)
	}
	return out
}

func mustParseTS(t *testing.T, v any) time.Time {
	t.Helper()
	s, ok := v.(string)
	if !ok {
		t.Fatalf("timestamp value %#v is not a string", v)
	}
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05.999999Z07:00"} {
		if ts, err := time.Parse(layout, s); err == nil {
			return ts
		}
	}
	t.Fatalf("cannot parse timestamp %q", s)
	return time.Time{}
}

// TestLWW_ConcurrentNewPKInsertLogsConflict deterministically holds Tx A's
// brand-new PK insert open while Tx B applies a conflicting insert for the same
// PK. Tx B waits on Tx A's unique-index lock; once Tx A commits, Tx B must
// record the conflict against Tx A's committed row with the exact decision,
// local_row, and incoming payload on both fast and sequential paths.
func TestLWW_ConcurrentNewPKInsertLogsConflict(t *testing.T) {
	cases := []struct {
		name         string
		txAName      string
		txAAt        string
		txABy        string
		txBName      string
		txBAt        string
		txBBy        string
		wantWinner   string
		wantDecision string
	}{
		{
			name:         "local_won_newer_timestamp",
			txAName:      "from-A",
			txAAt:        "2026-01-01T00:00:02Z",
			txABy:        "storeA",
			txBName:      "from-B",
			txBAt:        "2026-01-01T00:00:01Z",
			txBBy:        "storeB",
			wantWinner:   "from-A",
			wantDecision: "local_won",
		},
		{
			name:         "local_won_tiebreak",
			txAName:      "from-A",
			txAAt:        "2026-01-01T00:00:01Z",
			txABy:        "storeZ",
			txBName:      "from-B",
			txBAt:        "2026-01-01T00:00:01Z",
			txBBy:        "storeA",
			wantWinner:   "from-A",
			wantDecision: "local_won",
		},
		{
			name:         "incoming_won_newer_timestamp",
			txAName:      "from-A",
			txAAt:        "2026-01-01T00:00:01Z",
			txABy:        "storeA",
			txBName:      "from-B",
			txBAt:        "2026-01-01T00:00:02Z",
			txBBy:        "storeB",
			wantWinner:   "from-B",
			wantDecision: "incoming_won",
		},
	}

	for _, p := range advPaths {
		for _, tc := range cases {
			t.Run(p.name+"/"+tc.name, func(t *testing.T) {
				pool := setupLWWDB(t)
				a := advApplier(t, pool, p.force)
				ctx := context.Background()

				connA, err := pool.Acquire(ctx)
				if err != nil {
					t.Fatalf("acquire connA: %v", err)
				}
				defer connA.Release()

				txA, err := connA.Begin(ctx)
				if err != nil {
					t.Fatalf("begin txA: %v", err)
				}
				committed := false
				defer func() {
					if !committed {
						_ = txA.Rollback(ctx)
					}
				}()

				var holderPID int32
				if err := txA.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&holderPID); err != nil {
					t.Fatalf("holder pid: %v", err)
				}
				if _, err := txA.Exec(ctx, `
					INSERT INTO app.customer (customer_id, name, note, updated_at, updated_by)
					VALUES ('c-new', $1, 'n', $2::timestamptz, $3)`,
					tc.txAName, tc.txAAt, tc.txABy); err != nil {
					t.Fatalf("txA insert: %v", err)
				}

				bodyB := encodeBatch(t, header(uuid.Must(uuid.NewV7()), 0, 1, 1, 1),
					batchRow{
						c:      1,
						seq:    1,
						origin: tc.txBBy,
						table:  lwwTable,
						op:     "I",
						pk:     lwwPKJSON("c-new"),
						row:    lwwRowJSON("c-new", tc.txBName, tc.txBAt, tc.txBBy),
					})

				type applyOutcome struct {
					res apply.Result
					err error
				}
				done := make(chan applyOutcome, 1)
				go func() {
					res, err := applyBatch(t, a, bodyB)
					done <- applyOutcome{res: res, err: err}
				}()

				waitForBlockedApply(t, pool, holderPID)

				if err := txA.Commit(ctx); err != nil {
					t.Fatalf("commit txA: %v", err)
				}
				committed = true

				out := <-done
				if out.err != nil || out.res != apply.Applied {
					t.Fatalf("txB apply = (%q, %v), want applied", out.res, out.err)
				}

				row := getLWWRow(t, pool, "c-new")
				if row.name != tc.wantWinner {
					t.Fatalf("final name = %q, want %q", row.name, tc.wantWinner)
				}

				conflicts := readConflictRows(t, pool)
				if len(conflicts) != 1 {
					t.Fatalf("hs_conflict_log rows = %d, want 1: %+v", len(conflicts), conflicts)
				}
				c := conflicts[0]
				if c.tableName != lwwTable {
					t.Fatalf("table_name = %q, want %q", c.tableName, lwwTable)
				}
				if c.origin != tc.txBBy {
					t.Fatalf("origin = %q, want %q", c.origin, tc.txBBy)
				}
				if c.decision != tc.wantDecision {
					t.Fatalf("decision = %q, want %q", c.decision, tc.wantDecision)
				}
				if got := c.localRow["name"]; got != tc.txAName {
					t.Fatalf("local_row.name = %#v, want %q", got, tc.txAName)
				}
				if got := c.localRow["updated_by"]; got != tc.txABy {
					t.Fatalf("local_row.updated_by = %#v, want %q", got, tc.txABy)
				}
				wantLocalAt := mustParseTS(t, tc.txAAt)
				if got := mustParseTS(t, c.localRow["updated_at"]); !got.Equal(wantLocalAt) {
					t.Fatalf("local_row.updated_at = %v, want %v", got, wantLocalAt)
				}
				if got := c.incoming["name"]; got != tc.txBName {
					t.Fatalf("incoming.name = %#v, want %q", got, tc.txBName)
				}
				if got := c.incoming["updated_by"]; got != tc.txBBy {
					t.Fatalf("incoming.updated_by = %#v, want %q", got, tc.txBBy)
				}
				wantIncAt := mustParseTS(t, tc.txBAt)
				if got := mustParseTS(t, c.incoming["updated_at"]); !got.Equal(wantIncAt) {
					t.Fatalf("incoming.updated_at = %v, want %v", got, wantIncAt)
				}
			})
		}
	}
}

// TestLWW_BrandNewInsertWithDefaultsAndGeneratedLogsNoConflict verifies that
// inserting brand-new rows into an LWW table with a DEFAULT column and a
// GENERATED ALWAYS AS (...) STORED column never logs phantom conflicts in
// hs_conflict_log, while a conflicting pre-existing row in the same batch is
// still logged.
func TestLWW_BrandNewInsertWithDefaultsAndGeneratedLogsNoConflict(t *testing.T) {
	const tbl = "app.lww_gen"
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.lww_gen (
				id text PRIMARY KEY,
				name text NOT NULL,
				tag text NOT NULL DEFAULT 'default-tag',
				upper_name text GENERATED ALWAYS AS (upper(name)) STORED,
				updated_at timestamptz NOT NULL,
				updated_by text NOT NULL
			)`)
			registerTable(t, pool, tbl, "trading", "id")
			mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
				VALUES ($1, 'store', 'hub', true)`, tbl)

			a := advApplier(t, pool, p.force)
			rowJSON := func(id, name, at, by string) string {
				return fmt.Sprintf(`{"id":%q,"name":%q,"updated_at":%q,"updated_by":%q}`, id, name, at, by)
			}

			// Pure brand-new inserts: 0 conflicts.
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, origin: "storeA", table: tbl, op: "I", pk: `{"id":"g1"}`, row: rowJSON("g1", "alpha", "2026-01-01T00:00:01Z", "storeA")},
				batchRow{c: 1, seq: 2, origin: "storeA", table: tbl, op: "I", pk: `{"id":"g2"}`, row: rowJSON("g2", "beta", "2026-01-01T00:00:01Z", "storeA")},
			)
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_conflict_log`); got != 0 {
				t.Fatalf("brand-new inserts logged %d phantom conflicts: %+v", got, readConflictRows(t, pool))
			}

			var tag, upper string
			if err := pool.QueryRow(context.Background(), `SELECT tag, upper_name FROM app.lww_gen WHERE id = 'g1'`).Scan(&tag, &upper); err != nil {
				t.Fatalf("select g1: %v", err)
			}
			if tag != "default-tag" || upper != "ALPHA" {
				t.Fatalf("g1 = (tag=%q, upper_name=%q), want (default-tag, ALPHA)", tag, upper)
			}

			// Mixed batch: one brand-new row (g3) and one conflicting update (g1).
			advMustApply(t, a,
				batchRow{c: 2, seq: 1, origin: "storeB", table: tbl, op: "I", pk: `{"id":"g3"}`, row: rowJSON("g3", "gamma", "2026-01-01T00:00:02Z", "storeB")},
				batchRow{c: 2, seq: 2, origin: "storeB", table: tbl, op: "U", pk: `{"id":"g1"}`, row: rowJSON("g1", "alpha-2", "2026-01-01T00:00:02Z", "storeB")},
			)
			conflicts := readConflictRows(t, pool)
			if len(conflicts) != 1 {
				t.Fatalf("mixed batch hs_conflict_log rows = %d, want 1: %+v", len(conflicts), conflicts)
			}
			if conflicts[0].pk != `{"id": "g1"}` || conflicts[0].decision != "incoming_won" || conflicts[0].origin != "storeB" {
				t.Fatalf("unexpected conflict row: %+v", conflicts[0])
			}
		})
	}
}
