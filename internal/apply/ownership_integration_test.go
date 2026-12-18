//go:build integration

package apply_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/wire"
)

func rejectedCount(t *testing.T, reg *prometheus.Registry, reason string) float64 {
	t.Helper()
	return counterValue(t, reg, "hubsync_rows_rejected_total",
		map[string]string{"channel": "trading", "reason": reason})
}

func ownershipSetup(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := setupDB(t)
	mustExec(t, pool, `INSERT INTO hs_node (node_id, node_group, status)
		VALUES ('store1', 'store', 'active'), ('store2', 'store', 'active')`)
	mustExec(t, pool, `CREATE TABLE app.sale (
		store_id text NOT NULL, sale_id bigint NOT NULL, total int NOT NULL,
		PRIMARY KEY (store_id, sale_id))`)
	mustExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols, owner_key)
		VALUES ('app.sale', 'trading', 'row', ARRAY['store_id','sale_id'], 'store_id')`)
	addStoreToHubRoute(t, pool, "app.sale")
	return pool
}

// Forged origin in the hub applier: every row must carry the authenticated
// peer as origin. Nothing in the batch is applied.
func TestOwnership_ForgedOriginRejectsWholeBatch(t *testing.T) {
	pool := ownershipSetup(t)
	reg := prometheus.NewRegistry()
	a := enforcingApplier(t, pool, false, reg)
	body := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
		batchRow{c: 1, seq: 1, origin: "store1", table: "app.sale", op: "I",
			pk: `{"store_id":"store1","sale_id":1}`, row: `{"store_id":"store1","sale_id":1,"total":10}`},
		batchRow{c: 1, seq: 2, origin: "store2", table: "app.sale", op: "I",
			pk: `{"store_id":"store1","sale_id":2}`, row: `{"store_id":"store1","sale_id":2,"total":20}`})
	if res, err := applyBatch(t, a, body); !errors.Is(err, wire.ErrBadBatch) {
		t.Fatalf("apply = (%q, %v), want bad_batch", res, err)
	}
	if n := mustCount(t, pool, `SELECT count(*) FROM app.sale`); n != 0 {
		t.Fatalf("app.sale rows = %d, want 0 (no partial apply)", n)
	}
	if n := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); n != 0 {
		t.Fatalf("hs_applied_batch rows = %d, want 0", n)
	}
	if got := rejectedCount(t, reg, "origin_mismatch"); got != 1 {
		t.Fatalf("rows_rejected{origin_mismatch} = %v, want 1", got)
	}
	if got := rejectedCount(t, reg, "owner_violation"); got != 0 {
		t.Fatalf("rows_rejected{owner_violation} = %v, want 0", got)
	}
}

func TestOwnership_UnknownOriginRejected(t *testing.T) {
	pool := ownershipSetup(t)
	reg := prometheus.NewRegistry()
	a := enforcingApplier(t, pool, false, reg)
	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, origin: "no-such-node", table: "app.sale", op: "I",
			pk: `{"store_id":"store1","sale_id":1}`, row: `{"store_id":"store1","sale_id":1,"total":10}`})
	if res, err := applyBatch(t, a, body); !errors.Is(err, wire.ErrBadBatch) {
		t.Fatalf("apply = (%q, %v), want bad_batch", res, err)
	}
	if n := mustCount(t, pool, `SELECT count(*) FROM app.sale`); n != 0 {
		t.Fatalf("app.sale rows = %d, want 0", n)
	}
	if got := rejectedCount(t, reg, "origin_mismatch"); got != 1 {
		t.Fatalf("rows_rejected{origin_mismatch} = %v, want 1", got)
	}
}

// Cross-store overwrite: store1 cannot push a row whose owner_key is store2,
// even when the primary key exists locally. The whole batch is rejected.
func TestOwnership_CrossStoreOverwriteRejected(t *testing.T) {
	pool := ownershipSetup(t)
	mustExec(t, pool, `INSERT INTO app.sale VALUES ('store2', 1, 100)`)
	reg := prometheus.NewRegistry()
	a := enforcingApplier(t, pool, false, reg)
	body := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
		batchRow{c: 1, seq: 1, origin: "store1", table: "app.sale", op: "I",
			pk: `{"store_id":"store1","sale_id":1}`, row: `{"store_id":"store1","sale_id":1,"total":10}`},
		batchRow{c: 1, seq: 2, origin: "store1", table: "app.sale", op: "U",
			pk: `{"store_id":"store2","sale_id":1}`, row: `{"store_id":"store2","sale_id":1,"total":999}`})
	if res, err := applyBatch(t, a, body); !errors.Is(err, wire.ErrBadBatch) {
		t.Fatalf("apply = (%q, %v), want bad_batch", res, err)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.sale`); got != 1 {
		t.Fatalf("app.sale rows = %d, want 1 (good row of rejected batch rolled back)", got)
	}
	if got := mustCount(t, pool, `SELECT total FROM app.sale WHERE store_id = 'store2' AND sale_id = 1`); got != 100 {
		t.Fatalf("store2 row total = %d, want 100 (not overwritten)", got)
	}
	if got := rejectedCount(t, reg, "owner_violation"); got != 1 {
		t.Fatalf("rows_rejected{owner_violation} = %v, want 1", got)
	}
	if n := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); n != 0 {
		t.Fatalf("hs_applied_batch rows = %d, want 0", n)
	}
}

func TestOwnership_MatchingOwnerAndOwnerIDOverride(t *testing.T) {
	pool := ownershipSetup(t)
	a := enforcingApplier(t, pool, false, prometheus.NewRegistry())
	advMustApply(t, a,
		advI("app.sale", `{"store_id":"store1","sale_id":1}`, `{"store_id":"store1","sale_id":1,"total":10}`))
	if got := mustCount(t, pool, `SELECT total FROM app.sale WHERE store_id = 'store1' AND sale_id = 1`); got != 10 {
		t.Fatalf("store1 row total = %d, want 10", got)
	}

	mustExec(t, pool, `UPDATE hs_node SET owner_id = 'store-A' WHERE node_id = 'store1'`)
	advMustApply(t, a,
		advI("app.sale", `{"store_id":"store-A","sale_id":1}`, `{"store_id":"store-A","sale_id":1,"total":25}`))
	if got := mustCount(t, pool, `SELECT total FROM app.sale WHERE store_id = 'store-A' AND sale_id = 1`); got != 25 {
		t.Fatalf("store-A row total = %d, want 25", got)
	}

	body := encodeBatch(t, header(uuid.New(), 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, origin: "store1", table: "app.sale", op: "I",
			pk: `{"store_id":"store1","sale_id":2}`, row: `{"store_id":"store1","sale_id":2,"total":1}`})
	if _, err := applyBatch(t, a, body); !errors.Is(err, wire.ErrBadBatch) {
		t.Fatalf("node_id owner no longer matches owner_id: err = %v, want bad_batch", err)
	}
}

// Owner key on a delete uses the old row image in row_data.
func TestOwnership_DeleteChecksOwner(t *testing.T) {
	pool := ownershipSetup(t)
	mustExec(t, pool, `INSERT INTO app.sale VALUES ('store2', 1, 100)`)
	reg := prometheus.NewRegistry()
	a := enforcingApplier(t, pool, false, reg)
	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, origin: "store1", table: "app.sale", op: "D",
			pk: `{"store_id":"store2","sale_id":1}`, row: `{"store_id":"store2","sale_id":1,"total":100}`})
	if _, err := applyBatch(t, a, body); !errors.Is(err, wire.ErrBadBatch) {
		t.Fatalf("delete other store error = %v, want bad_batch", err)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.sale`); got != 1 {
		t.Fatalf("app.sale rows = %d, want 1 (delete rejected)", got)
	}
	if got := rejectedCount(t, reg, "owner_violation"); got != 1 {
		t.Fatalf("rows_rejected{owner_violation} = %v, want 1", got)
	}
}

// The pull path (EnforceRoutes false) still applies relayed rows carrying
// another node's origin.
func TestOwnership_PullPathAcceptsOtherOrigins(t *testing.T) {
	pool := ownershipSetup(t)
	a := newApplier(t, pool)
	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, origin: "store2", table: "app.sale", op: "I",
			pk: `{"store_id":"store2","sale_id":1}`, row: `{"store_id":"store2","sale_id":1,"total":10}`})
	if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v), want applied", res, err)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.sale WHERE store_id = 'store2'`); got != 1 {
		t.Fatalf("store2 rows = %d, want 1", got)
	}
}

// Unrouted skipping stays acknowledged, writes a push_error-style hs_meta
// record, and logs an ERROR-level hourly summary in addition to the rate
// limited WARN.
func TestUnrouted_PushSkippedRecordAndHourlyError(t *testing.T) {
	pool := unroutedSetup(t)
	var buf bytes.Buffer
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)}
	a := enforcingApplier(t, pool, false, prometheus.NewRegistry(), func(o *apply.Options) {
		o.Logger = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		o.Clock = clk
	})
	send := func(id string) {
		t.Helper()
		body := encodeBatch(t, header(uuid.New(), 0, 1, 1, 1),
			batchRow{c: 1, seq: 1, table: "app.unrouted", op: "I",
				pk: `{"id":` + id + `}`, row: `{"id":` + id + `,"v":"SECRET-ROW-VALUE"}`})
		if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
			t.Fatalf("apply = (%q, %v), want applied", res, err)
		}
	}
	send("1")
	var raw string
	if err := pool.QueryRow(context.Background(), `SELECT value FROM hs_meta WHERE key = 'push_skipped:store1'`).Scan(&raw); err != nil {
		t.Fatalf("push_skipped:store1 record missing: %v", err)
	}
	if !strings.Contains(raw, `"code"`) || !strings.Contains(raw, `"tables"`) || !strings.Contains(raw, "app.unrouted") {
		t.Fatalf("push_skipped record = %s", raw)
	}
	if strings.Contains(raw, "SECRET-ROW-VALUE") {
		t.Fatalf("row data leaked into push_skipped record: %s", raw)
	}
	if !strings.Contains(buf.String(), "level=ERROR") || !strings.Contains(buf.String(), "summary") {
		t.Fatalf("no ERROR hourly summary logged:\n%s", buf.String())
	}
	errorsBefore := strings.Count(buf.String(), "level=ERROR")
	clk.Advance(30 * time.Minute)
	send("2")
	if got := strings.Count(buf.String(), "level=ERROR"); got != errorsBefore {
		t.Fatalf("ERROR summary logged again inside the hour: %d -> %d\n%s", errorsBefore, got, buf.String())
	}
	clk.Advance(31 * time.Minute)
	send("3")
	if got := strings.Count(buf.String(), "level=ERROR"); got != errorsBefore+1 {
		t.Fatalf("ERROR summary not logged after the hour: %d -> %d\n%s", errorsBefore, got, buf.String())
	}
	if strings.Contains(buf.String(), "SECRET-ROW-VALUE") {
		t.Fatalf("log contains row data:\n%s", buf.String())
	}
}

// A key change that moves a row to another owner arrives as a delete of the
// old key and an insert of the new one (hs_capture_row). Neither direction is
// accepted: store1 cannot hand its row to store2, nor take store2's row.
func TestOwnership_KeyChangeCannotMoveRowToAnotherOwner(t *testing.T) {
	pool := ownershipSetup(t)
	mustExec(t, pool, `INSERT INTO app.sale VALUES ('store1', 1, 10), ('store2', 1, 100)`)
	reg := prometheus.NewRegistry()
	a := enforcingApplier(t, pool, false, reg)
	for _, tc := range []struct {
		name     string
		del, ins batchRow
	}{
		{"give away own row",
			batchRow{c: 1, seq: 1, origin: "store1", table: "app.sale", op: "D",
				pk: `{"store_id":"store1","sale_id":1}`, row: `{"store_id":"store1","sale_id":1,"total":10}`},
			batchRow{c: 1, seq: 2, origin: "store1", table: "app.sale", op: "I",
				pk: `{"store_id":"store2","sale_id":1}`, row: `{"store_id":"store2","sale_id":1,"total":10}`}},
		{"take another owner's row",
			batchRow{c: 1, seq: 1, origin: "store1", table: "app.sale", op: "D",
				pk: `{"store_id":"store2","sale_id":1}`, row: `{"store_id":"store2","sale_id":1,"total":100}`},
			batchRow{c: 1, seq: 2, origin: "store1", table: "app.sale", op: "I",
				pk: `{"store_id":"store1","sale_id":2}`, row: `{"store_id":"store1","sale_id":2,"total":100}`}},
	} {
		body := encodeBatch(t, header(uuid.New(), 0, 1, 1, 2), tc.del, tc.ins)
		if _, err := applyBatch(t, a, body); !errors.Is(err, wire.ErrBadBatch) {
			t.Fatalf("%s: err = %v, want bad_batch", tc.name, err)
		}
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.sale`); got != 2 {
		t.Fatalf("app.sale rows = %d, want 2 (unchanged)", got)
	}
	if got := mustCount(t, pool, `SELECT total FROM app.sale WHERE store_id = 'store2' AND sale_id = 1`); got != 100 {
		t.Fatalf("store2 row total = %d, want 100", got)
	}
	if got := mustCount(t, pool, `SELECT total FROM app.sale WHERE store_id = 'store1' AND sale_id = 1`); got != 10 {
		t.Fatalf("store1 row total = %d, want 10", got)
	}
	if got := rejectedCount(t, reg, "owner_violation"); got != 2 {
		t.Fatalf("rows_rejected{owner_violation} = %v, want 2", got)
	}
}

// A forged delete whose row_data carries the pusher's own owner_key value but
// whose pk names another store's row must be rejected on both fast and
// sequential paths: DELETE targets s.pk, so checking only row_data would let
// store1 delete store2's row (and relay the delete to peers).
func TestOwnership_ForgedDeletePKRejected(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := ownershipSetup(t)
			mustExec(t, pool, `INSERT INTO app.sale VALUES ('store2', 1, 100)`)
			mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('app.sale', 'store', 'store')`)
			reg := prometheus.NewRegistry()
			a := enforcingApplier(t, pool, p.force, reg)
			body := encodeBatch(t, header(uuid.New(), 0, 1, 1, 1),
				batchRow{c: 1, seq: 1, origin: "store1", table: "app.sale", op: "D",
					pk: `{"store_id":"store2","sale_id":1}`, row: `{"store_id":"store1","sale_id":1,"total":100}`})
			if _, err := applyBatch(t, a, body); !errors.Is(err, wire.ErrBadBatch) {
				t.Fatalf("forged delete pk error = %v, want bad_batch", err)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.sale WHERE store_id = 'store2' AND sale_id = 1`); got != 1 {
				t.Fatalf("store2 rows = %d, want 1 (forged delete must not remove another store's row)", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != 0 {
				t.Fatalf("hs_outbox rows = %d, want 0 (forged delete must not relay)", got)
			}
			if got := rejectedCount(t, reg, "owner_violation"); got != 1 {
				t.Fatalf("rows_rejected{owner_violation} = %v, want 1", got)
			}
		})
	}
}

// A forged update or insert whose pk names another owner's row (or omits the
// owner_key) while row_data carries the pusher's own owner value must be
// rejected: relay, conflict logging and fast-path grouping all read s.pk.
func TestOwnership_UpdatePKAndRowOwnerMustAgree(t *testing.T) {
	for _, tc := range []struct {
		name string
		op   string
		pk   string
	}{
		{"update other store pk", "U", `{"store_id":"store2","sale_id":1}`},
		{"insert other store pk", "I", `{"store_id":"store2","sale_id":1}`},
		{"missing owner_key in pk", "U", `{"sale_id":1}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := ownershipSetup(t)
			mustExec(t, pool, `INSERT INTO app.sale VALUES ('store2', 1, 100)`)
			mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('app.sale', 'store', 'store')`)
			reg := prometheus.NewRegistry()
			a := enforcingApplier(t, pool, false, reg)
			body := encodeBatch(t, header(uuid.New(), 0, 1, 1, 1),
				batchRow{c: 1, seq: 1, origin: "store1", table: "app.sale", op: tc.op,
					pk: tc.pk, row: `{"store_id":"store1","sale_id":1,"total":999}`})
			if res, err := applyBatch(t, a, body); !errors.Is(err, wire.ErrBadBatch) {
				t.Fatalf("apply = (%q, %v), want bad_batch", res, err)
			}
			if got := mustCount(t, pool, `SELECT total FROM app.sale WHERE store_id = 'store2' AND sale_id = 1`); got != 100 {
				t.Fatalf("store2 row total = %d, want 100 (not taken over)", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.sale WHERE store_id = 'store1'`); got != 0 {
				t.Fatalf("store1 rows = %d, want 0 (whole batch rejected)", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != 0 {
				t.Fatalf("hs_outbox rows = %d, want 0 (forged pk must not relay)", got)
			}
			if got := rejectedCount(t, reg, "owner_violation"); got != 1 {
				t.Fatalf("rows_rejected{owner_violation} = %v, want 1", got)
			}
		})
	}
}
