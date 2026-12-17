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

// D-037.1: the hub applies a pushed row only when an enabled route sends the
// table from the pushing node's group to hub. Every other row of a registered
// table is skipped: not applied, not relayed, not failed; the batch is acked.

func unroutedSetup(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := setupDB(t)
	mustExec(t, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')`)
	for _, tb := range []string{"routed", "unrouted", "hubowned"} {
		mustExec(t, pool, `CREATE TABLE app.`+tb+` (id int PRIMARY KEY, v text)`)
		registerTable(t, pool, "app."+tb, "trading", "id")
	}
	addStoreToHubRoute(t, pool, "app.routed")
	mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('app.hubowned', 'hub', 'store')`)
	return pool
}

func enforcingApplier(t *testing.T, pool *pgxpool.Pool, force bool, reg *prometheus.Registry, mutate ...func(*apply.Options)) *apply.Applier {
	t.Helper()
	return newApplier(t, pool, func(o *apply.Options) {
		o.EnforceRoutes = true
		o.ForceSequential = force
		o.Registry = reg
		for _, m := range mutate {
			m(o)
		}
	})
}

func skippedCount(t *testing.T, reg *prometheus.Registry, table string) float64 {
	t.Helper()
	return counterValue(t, reg, "hubsync_rows_skipped_total",
		map[string]string{"channel": "trading", "table": table, "reason": "no_route"})
}

// TestUnrouted_SkippedNotAppliedNotFailed: rows of a table without a
// store->hub route are dropped, counted, and the batch is applied (acked).
func TestUnrouted_SkippedNotAppliedNotFailed(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := unroutedSetup(t)
			reg := prometheus.NewRegistry()
			a := enforcingApplier(t, pool, p.force, reg)

			res, err := advApply(t, a,
				advI("app.unrouted", `{"id":1}`, `{"id":1,"v":"a"}`),
				advI("app.unrouted", `{"id":2}`, `{"id":2,"v":"b"}`),
				advI("app.hubowned", `{"id":1}`, `{"id":1,"v":"local write on a spoke"}`))
			if err != nil || res != apply.Applied {
				t.Fatalf("apply = (%q, %v), want applied", res, err)
			}
			for _, tb := range []string{"app.unrouted", "app.hubowned"} {
				if n := mustCount(t, pool, `SELECT count(*) FROM `+tb); n != 0 {
					t.Fatalf("%s rows = %d, want 0 (skipped)", tb, n)
				}
			}
			if n := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch WHERE peer = 'store1'`); n != 1 {
				t.Fatalf("hs_applied_batch rows = %d, want 1 (batch acked)", n)
			}
			if got := skippedCount(t, reg, "app.unrouted"); got != 2 {
				t.Fatalf("rows_skipped_total app.unrouted = %v, want 2", got)
			}
			if got := skippedCount(t, reg, "app.hubowned"); got != 1 {
				t.Fatalf("rows_skipped_total app.hubowned (hub->store only) = %v, want 1", got)
			}
			if got := obsBatches(t, reg, "applied"); got != 1 {
				t.Fatalf("batches_total applied = %v, want 1", got)
			}
			if got := obsBatches(t, reg, "failed"); got != 0 {
				t.Fatalf("batches_total failed = %v, want 0", got)
			}
			for _, tb := range []string{"app.unrouted", "app.hubowned"} {
				if got := obsRows(t, reg, tb, "fast") + obsRows(t, reg, tb, "sequential"); got != 0 {
					t.Fatalf("rows_applied_total %s = %v, want 0 (skipped rows are not applied)", tb, got)
				}
			}
		})
	}
}

// TestUnrouted_MixedBatchKeepsOrderOfRoutedRows: routed rows apply exactly as
// without the check, in (commit_no, seq) order; unrouted rows interleaved
// between them are skipped.
func TestUnrouted_MixedBatchKeepsOrderOfRoutedRows(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := unroutedSetup(t)
			// the unrouted table has a secondary unique constraint, which would
			// force the sequential path for the whole batch if it were staged.
			mustExec(t, pool, `CREATE TABLE app.uniq (id int PRIMARY KEY, code text UNIQUE)`)
			registerTable(t, pool, "app.uniq", "trading", "id")
			reg := prometheus.NewRegistry()
			a := enforcingApplier(t, pool, p.force, reg)

			res, err := advApply(t, a,
				batchRow{c: 1, seq: 1, table: "app.routed", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"first"}`},
				batchRow{c: 1, seq: 2, table: "app.unrouted", op: "I", pk: `{"id":9}`, row: `{"id":9,"v":"x"}`},
				batchRow{c: 2, seq: 1, table: "app.uniq", op: "I", pk: `{"id":1}`, row: `{"id":1,"code":"a"}`},
				batchRow{c: 2, seq: 2, table: "app.routed", op: "U", pk: `{"id":1}`, row: `{"id":1,"v":"second"}`},
				batchRow{c: 3, seq: 1, table: "app.routed", op: "I", pk: `{"id":2}`, row: `{"id":2,"v":"gone"}`},
				batchRow{c: 4, seq: 1, table: "app.routed", op: "D", pk: `{"id":2}`, row: `{}`},
				batchRow{c: 4, seq: 2, table: "app.routed", op: "I", pk: `{"id":3}`, row: `{"id":3,"v":"third"}`})
			if err != nil || res != apply.Applied {
				t.Fatalf("apply = (%q, %v)", res, err)
			}
			if got := advScalar(t, pool, `SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM app.routed`); got != "1:second,3:third" {
				t.Fatalf("app.routed = %q, want 1:second,3:third", got)
			}
			for _, tb := range []string{"app.unrouted", "app.uniq"} {
				if n := mustCount(t, pool, `SELECT count(*) FROM `+tb); n != 0 {
					t.Fatalf("%s rows = %d, want 0", tb, n)
				}
			}
			if got := a.LastPath(); got != p.name {
				t.Fatalf("path = %q, want %q (a skipped secondary-unique table must not force the sequential path)", got, p.name)
			}
			if got := obsRows(t, reg, "app.routed", p.name); got != 5 {
				t.Fatalf("rows_applied_total app.routed = %v, want 5", got)
			}
			if got := skippedCount(t, reg, "app.uniq"); got != 1 {
				t.Fatalf("rows_skipped_total app.uniq = %v, want 1", got)
			}
		})
	}
}

// TestUnrouted_ZeroRoutedRowsBatch: a batch whose rows are all unrouted is
// applied (recorded in hs_applied_batch), a redelivery is a duplicate.
func TestUnrouted_ZeroRoutedRowsBatch(t *testing.T) {
	pool := unroutedSetup(t)
	reg := prometheus.NewRegistry()
	a := enforcingApplier(t, pool, false, reg)
	body := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
		batchRow{c: 1, seq: 1, table: "app.unrouted", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"a"}`},
		batchRow{c: 1, seq: 2, table: "app.unrouted", op: "I", pk: `{"id":2}`, row: `{"id":2,"v":"b"}`})
	if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v), want applied", res, err)
	}
	if n := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); n != 1 {
		t.Fatalf("hs_applied_batch = %d, want 1", n)
	}
	if res, err := applyBatch(t, a, body); err != nil || res != apply.Duplicate {
		t.Fatalf("redelivery = (%q, %v), want duplicate", res, err)
	}
	if got := skippedCount(t, reg, "app.unrouted"); got != 2 {
		t.Fatalf("rows_skipped_total = %v, want 2 (duplicate adds none)", got)
	}
}

// TestUnrouted_RouteDisabledMidStream: the route lookup is not cached across
// batches. A disabled route skips the next batch; rows skipped meanwhile are
// not queued, and re-enabling applies only batches that arrive afterwards.
func TestUnrouted_RouteDisabledMidStream(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := unroutedSetup(t)
			reg := prometheus.NewRegistry()
			a := enforcingApplier(t, pool, p.force, reg)
			ins := func(id string) batchRow {
				return batchRow{table: "app.routed", op: "I", pk: `{"id":` + id + `}`, row: `{"id":` + id + `,"v":"r"}`}
			}
			advMustApply(t, a, ins("1"))
			mustExec(t, pool, `UPDATE hs_route SET enabled = false WHERE table_name = 'app.routed'`)
			advMustApply(t, a, ins("2"))
			mustExec(t, pool, `UPDATE hs_route SET enabled = true WHERE table_name = 'app.routed'`)
			advMustApply(t, a, ins("3"))
			if got := advScalar(t, pool, `SELECT string_agg(id::text, ',' ORDER BY id) FROM app.routed`); got != "1,3" {
				t.Fatalf("app.routed ids = %q, want 1,3 (row 2 arrived while the route was disabled)", got)
			}
			if got := skippedCount(t, reg, "app.routed"); got != 1 {
				t.Fatalf("rows_skipped_total app.routed = %v, want 1", got)
			}
		})
	}
}

// TestUnrouted_RouteAddedLater: rows pushed before the route existed are
// skipped for good; only rows arriving after the route exists are applied
// (spec section 6: a route applies to transactions from then on; backfill
// re-emits older rows).
func TestUnrouted_RouteAddedLater(t *testing.T) {
	pool := unroutedSetup(t)
	reg := prometheus.NewRegistry()
	a := enforcingApplier(t, pool, false, reg)
	advMustApply(t, a, advI("app.unrouted", `{"id":1}`, `{"id":1,"v":"early"}`))
	addStoreToHubRoute(t, pool, "app.unrouted")
	advMustApply(t, a, advI("app.unrouted", `{"id":2}`, `{"id":2,"v":"late"}`))
	if got := advScalar(t, pool, `SELECT string_agg(id::text, ',' ORDER BY id) FROM app.unrouted`); got != "2" {
		t.Fatalf("app.unrouted ids = %q, want only 2", got)
	}
	// a backfill re-emits the early row as an I row; it now applies.
	advMustApply(t, a, advI("app.unrouted", `{"id":1}`, `{"id":1,"v":"early"}`))
	if got := advScalar(t, pool, `SELECT string_agg(id::text, ',' ORDER BY id) FROM app.unrouted`); got != "1,2" {
		t.Fatalf("app.unrouted ids after backfill = %q, want 1,2", got)
	}
}

// TestUnrouted_LWWTable: an LWW table routed hub->store only is hub-owned for
// pushes: its rows are skipped before the LWW logic (no conflict log row). A
// store->hub LWW route still applies with conflict logging.
func TestUnrouted_LWWTable(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupLWWDB(t) // lww route store->hub
			mustExec(t, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'store', 'active')`)
			mustExec(t, pool, `CREATE TABLE app.customer2 (
				customer_id text PRIMARY KEY, name text NOT NULL, note text,
				updated_at timestamptz NOT NULL, updated_by text NOT NULL, deleted_at timestamptz)`)
			registerTable(t, pool, "app.customer2", "trading", "customer_id")
			mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
				VALUES ('app.customer2', 'hub', 'store', true)`)
			seedLWWRow(t, pool, "c1", "local", "2026-01-01T00:00:00Z", "a")
			reg := prometheus.NewRegistry()
			a := enforcingApplier(t, pool, p.force, reg)

			advMustApply(t, a,
				batchRow{table: lwwTable, op: "U", pk: lwwPKJSON("c1"), row: lwwRowJSON("c1", "incoming", "2026-02-01T00:00:00Z", "b")},
				batchRow{table: "app.customer2", op: "I", pk: lwwPKJSON("c2"), row: lwwRowJSON("c2", "x", "2026-02-01T00:00:00Z", "b")})
			if row := getLWWRow(t, pool, "c1"); row.name != "incoming" {
				t.Fatalf("routed LWW row name = %q, want incoming", row.name)
			}
			if n := mustCount(t, pool, `SELECT count(*) FROM app.customer2`); n != 0 {
				t.Fatalf("unrouted LWW table rows = %d, want 0", n)
			}
			if got := len(lwwConflicts(t, pool)); got != 1 {
				t.Fatalf("conflict log rows = %d, want 1 (only the routed table)", got)
			}
			if got := skippedCount(t, reg, "app.customer2"); got != 1 {
				t.Fatalf("rows_skipped_total app.customer2 = %v, want 1", got)
			}
		})
	}
}

// TestUnrouted_RelayRespectsRoute: a relay table (store->store) is relayed
// only while its store->hub route also exists; without it nothing is applied
// and nothing reaches hs_outbox.
func TestUnrouted_RelayRespectsRoute(t *testing.T) {
	pool := unroutedSetup(t)
	mustExec(t, pool, `CREATE TABLE app.relayed (id int PRIMARY KEY, v text)`)
	mustExec(t, pool, `CREATE TABLE app.relay_only (id int PRIMARY KEY, v text)`)
	registerTable(t, pool, "app.relayed", "trading", "id")
	registerTable(t, pool, "app.relay_only", "trading", "id")
	addStoreToHubRoute(t, pool, "app.relayed")
	addRelayRoute(t, pool, "app.relayed")
	addRelayRoute(t, pool, "app.relay_only") // store->store without store->hub
	reg := prometheus.NewRegistry()
	a := enforcingApplier(t, pool, false, reg, func(o *apply.Options) { o.Relay = true })

	advMustApply(t, a,
		advI("app.relayed", `{"id":1}`, `{"id":1,"v":"ok"}`),
		advI("app.relay_only", `{"id":1}`, `{"id":1,"v":"no"}`))
	if n := mustCount(t, pool, `SELECT count(*) FROM app.relayed`); n != 1 {
		t.Fatalf("app.relayed rows = %d, want 1", n)
	}
	if n := mustCount(t, pool, `SELECT count(*) FROM app.relay_only`); n != 0 {
		t.Fatalf("app.relay_only rows = %d, want 0", n)
	}
	if n := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.relayed'`); n != 1 {
		t.Fatalf("relayed outbox rows = %d, want 1", n)
	}
	if n := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.relay_only'`); n != 0 {
		t.Fatalf("outbox rows of the unrouted relay table = %d, want 0", n)
	}
	if got := skippedCount(t, reg, "app.relay_only"); got != 1 {
		t.Fatalf("rows_skipped_total app.relay_only = %v, want 1", got)
	}
}

// TestUnrouted_NotEnforcedByDefault: the spoke applier (pulled hub batches)
// keeps applying everything; only the hub turns the check on.
func TestUnrouted_NotEnforcedByDefault(t *testing.T) {
	pool := unroutedSetup(t)
	a := newApplier(t, pool)
	advMustApply(t, a, advI("app.unrouted", `{"id":1}`, `{"id":1,"v":"a"}`))
	if n := mustCount(t, pool, `SELECT count(*) FROM app.unrouted`); n != 1 {
		t.Fatalf("app.unrouted rows = %d, want 1 without EnforceRoutes", n)
	}
}

// TestUnrouted_UnregisteredTableStillBadBatch: skipping applies to registered
// tables only; an unknown table is still a bad_batch.
func TestUnrouted_UnregisteredTableStillBadBatch(t *testing.T) {
	pool := unroutedSetup(t)
	a := enforcingApplier(t, pool, false, prometheus.NewRegistry())
	_, err := advApply(t, a, advI("app.ghost", `{"id":1}`, `{"id":1}`))
	if !errors.Is(err, wire.ErrBadBatch) {
		t.Fatalf("error = %v, want bad_batch", err)
	}
}

// TestUnrouted_WarnOncePerNodeTablePerWindow: one WARN per (node, table) per 10
// minutes naming node and table, never row data.
func TestUnrouted_WarnOncePerNodeTablePerWindow(t *testing.T) {
	pool := unroutedSetup(t)
	var buf bytes.Buffer
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)}
	a := enforcingApplier(t, pool, false, prometheus.NewRegistry(), func(o *apply.Options) {
		o.Logger = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		o.Clock = clk
	})
	send := func(id string, table string) {
		t.Helper()
		body := encodeBatch(t, header(uuid.New(), 0, 1, 1, 1),
			batchRow{c: 1, seq: 1, table: table, op: "I", pk: `{"id":` + id + `}`, row: `{"id":` + id + `,"v":"SECRET-ROW-VALUE"}`})
		if _, err := a.Apply(context.Background(), "store1", wire.NewDecoder(bytes.NewBuffer(body))); err != nil {
			t.Fatalf("apply: %v", err)
		}
	}
	warns := func(table string) int {
		n := 0
		for _, l := range strings.Split(buf.String(), "\n") {
			if strings.Contains(l, "level=WARN") && strings.Contains(l, "table="+table) {
				n++
			}
		}
		return n
	}
	send("1", "app.unrouted")
	send("2", "app.unrouted")
	send("3", "app.hubowned")
	if warns("app.unrouted") != 1 || warns("app.hubowned") != 1 {
		t.Fatalf("warns unrouted=%d hubowned=%d, want 1 each\n%s", warns("app.unrouted"), warns("app.hubowned"), buf.String())
	}
	clk.Advance(9 * time.Minute)
	send("4", "app.unrouted")
	if warns("app.unrouted") != 1 {
		t.Fatalf("warned again inside the 10 minute window")
	}
	clk.Advance(2 * time.Minute)
	send("5", "app.unrouted")
	if warns("app.unrouted") != 2 {
		t.Fatalf("warns = %d, want 2 after the window", warns("app.unrouted"))
	}
	if !strings.Contains(buf.String(), "peer=store1") {
		t.Fatalf("log does not name the node:\n%s", buf.String())
	}
	if strings.Contains(buf.String(), "SECRET-ROW-VALUE") {
		t.Fatalf("log contains row data:\n%s", buf.String())
	}
}
