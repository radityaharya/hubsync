//go:build integration

package apply_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/apply"
	"hubsync/internal/wire"
)

func addRelayRoute(t *testing.T, pool *pgxpool.Pool, table string) {
	t.Helper()
	mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group)
		VALUES ($1, 'store', 'store')`, table)
}

func addStoreToHubRoute(t *testing.T, pool *pgxpool.Pool, table string) {
	t.Helper()
	mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group)
		VALUES ($1, 'store', 'hub')`, table)
}

func setMaxTxnRows(t *testing.T, pool *pgxpool.Pool, value string) {
	t.Helper()
	var dbName string
	if err := pool.QueryRow(context.Background(), `SELECT current_database()`).Scan(&dbName); err != nil {
		t.Fatalf("current_database: %v", err)
	}
	mustExec(t, pool, "ALTER DATABASE "+pgx.Identifier{dbName}.Sanitize()+" SET hubsync.max_txn_rows = '"+value+"'")
	pool.Reset()
}

func applyBatchAs(t *testing.T, a *apply.Applier, peer string, body []byte) (apply.Result, error) {
	t.Helper()
	return a.Apply(context.Background(), peer, wire.NewDecoder(bytes.NewBuffer(body)))
}

func TestApply_RelayWritesOutboxWithOriginalOrigin(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.notes (id int PRIMARY KEY, body text NOT NULL)`)
	registerTable(t, pool, "app.notes", "trading", "id")
	addRelayRoute(t, pool, "app.notes")
	addStoreToHubRoute(t, pool, "app.notes")

	reg := prometheus.NewRegistry()
	a := newApplier(t, pool, func(o *apply.Options) {
		o.Relay = true
		o.Registry = reg
	})

	// Three staged rows collapse to two: id=1 keeps only the later update.
	body := encodeBatch(t, header(batchID1, 0, 2, 2, 3),
		batchRow{c: 1, seq: 1, origin: "store1", table: "app.notes", op: "I", pk: `{"id":1}`, row: `{"id":1,"body":"a"}`},
		batchRow{c: 1, seq: 2, origin: "store1", table: "app.notes", op: "U", pk: `{"id":1}`, row: `{"id":1,"body":"b"}`},
		batchRow{c: 2, seq: 1, origin: "store1", table: "app.notes", op: "I", pk: `{"id":2}`, row: `{"id":2,"body":"c"}`})
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("result = %q, want %q", res, apply.Applied)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.notes`); got != 2 {
		t.Fatalf("app.notes rows = %d, want 2", got)
	}

	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != 2 {
		t.Fatalf("hs_outbox rows = %d, want 2 (collapsed)", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox
		WHERE origin = 'store1' AND channel = 'trading' AND table_name = 'app.notes'`); got != 2 {
		t.Fatalf("relay rows with origin/channel/table = %d, want 2", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox
		WHERE op = 'U' AND pk = '{"id":1}'::jsonb AND row_data = '{"id":1,"body":"b"}'::jsonb`); got != 1 {
		t.Fatalf("relayed update row count = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox
		WHERE op = 'I' AND pk = '{"id":2}'::jsonb AND row_data = '{"id":2,"body":"c"}'::jsonb`); got != 1 {
		t.Fatalf("relayed insert row count = %d, want 1", got)
	}

	// The hub transaction took the commit ticket: a committed hs_txn row for
	// the channel with row_count = rows relayed, sharing the outbox txid.
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn WHERE channel = 'trading' AND commit_no IS NOT NULL`); got != 1 {
		t.Fatalf("committed hs_txn rows = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn WHERE channel = 'trading' AND row_count = 2`); got != 1 {
		t.Fatalf("hs_txn row_count=2 rows = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn t
		WHERE t.channel = 'trading' AND t.commit_no IS NOT NULL
		  AND t.byte_count > 0
		  AND t.byte_count = (SELECT coalesce(sum(pg_column_size(o.row_data)), 0)
		                        FROM hs_outbox o
		                       WHERE o.day = t.day AND o.txid = t.txid AND o.channel = t.channel)`); got != 1 {
		t.Fatalf("hs_txn byte_count does not match relayed outbox bytes (rows=%d)", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox o
		JOIN hs_txn t ON t.day = o.day AND t.txid = o.txid AND t.channel = o.channel
		WHERE t.channel = 'trading' AND t.commit_no IS NOT NULL`); got != 2 {
		t.Fatalf("outbox rows joined to the committed hs_txn = %d, want 2", got)
	}
	if got := counterValue(t, reg, "hubsync_relay_rows_total",
		map[string]string{"channel": "trading", "table": "app.notes"}); got != 2 {
		t.Fatalf("hubsync_relay_rows_total = %v, want 2", got)
	}

	// A failing relay transaction rolls back everything, including the data
	// steps and any relay rows already inserted. Shrink max_txn_rows to force
	// the failure on a two-row relay batch.
	setMaxTxnRows(t, pool, "1")
	a2 := newApplier(t, pool, func(o *apply.Options) {
		o.Relay = true
		o.Registry = reg
	})
	body2 := encodeBatch(t, header(batchID2, 2, 3, 1, 2),
		batchRow{c: 3, seq: 1, origin: "store1", table: "app.notes", op: "I", pk: `{"id":3}`, row: `{"id":3,"body":"d"}`},
		batchRow{c: 3, seq: 2, origin: "store1", table: "app.notes", op: "I", pk: `{"id":4}`, row: `{"id":4,"body":"e"}`})
	_, err = applyBatch(t, a2, body2)
	if err == nil {
		t.Fatal("apply over max_txn_rows succeeded, want error")
	}
	if !errors.Is(err, wire.ErrApplyFailed) {
		t.Fatalf("error = %v, want apply_failed", err)
	}
	if !bytes.Contains([]byte(err.Error()), []byte("max_txn_rows")) {
		t.Fatalf("error = %q, want a clear max_txn_rows message", err)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != 2 {
		t.Fatalf("hs_outbox rows after failed batch = %d, want 2 (rolled back)", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn`); got != 1 {
		t.Fatalf("hs_txn rows after failed batch = %d, want 1 (rolled back)", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 1 {
		t.Fatalf("hs_applied_batch rows after failed batch = %d, want 1 (rolled back)", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.notes`); got != 2 {
		t.Fatalf("app.notes rows after failed batch = %d, want 2 (rolled back)", got)
	}
	if got := counterValue(t, reg, "hubsync_relay_rows_total",
		map[string]string{"channel": "trading", "table": "app.notes"}); got != 2 {
		t.Fatalf("hubsync_relay_rows_total after rollback = %v, want 2", got)
	}
}

func TestApply_RelayOffOnNonHub(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.notes (id int PRIMARY KEY, body text NOT NULL)`)
	registerTable(t, pool, "app.notes", "trading", "id")
	addRelayRoute(t, pool, "app.notes")
	a := newApplier(t, pool)

	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, origin: "store1", table: "app.notes", op: "I", pk: `{"id":1}`, row: `{"id":1,"body":"a"}`})
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("result = %q, want %q", res, apply.Applied)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.notes`); got != 1 {
		t.Fatalf("app.notes rows = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != 0 {
		t.Fatalf("hs_outbox rows with Relay off = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn`); got != 0 {
		t.Fatalf("hs_txn rows with Relay off = %d, want 0", got)
	}
}

func TestApply_RelayOnlyForRelayTables(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.relayed (id int PRIMARY KEY, body text NOT NULL)`)
	mustExec(t, pool, `CREATE TABLE app.hubonly (id int PRIMARY KEY, body text NOT NULL)`)
	registerTable(t, pool, "app.relayed", "trading", "id")
	registerTable(t, pool, "app.hubonly", "trading", "id")
	addRelayRoute(t, pool, "app.relayed")
	addStoreToHubRoute(t, pool, "app.hubonly")
	a := newApplier(t, pool, func(o *apply.Options) { o.Relay = true })

	body := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
		batchRow{c: 1, seq: 1, origin: "store1", table: "app.relayed", op: "I", pk: `{"id":1}`, row: `{"id":1,"body":"a"}`},
		batchRow{c: 1, seq: 2, origin: "store1", table: "app.hubonly", op: "I", pk: `{"id":1}`, row: `{"id":1,"body":"b"}`})
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("result = %q, want %q", res, apply.Applied)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != 1 {
		t.Fatalf("hs_outbox rows = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.relayed'`); got != 1 {
		t.Fatalf("relayed table outbox rows = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.hubonly'`); got != 0 {
		t.Fatalf("store->hub-only table outbox rows = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn WHERE channel = 'trading' AND commit_no IS NOT NULL AND row_count = 1`); got != 1 {
		t.Fatalf("committed hs_txn row_count=1 rows = %d, want 1", got)
	}
}

func TestApply_RelayLWWLoserSendsHubWinnerToSender(t *testing.T) {
	pool := setupLWWDB(t)
	mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
		VALUES ($1, 'store', 'store', true)`, lwwTable)
	seedLWWRow(t, pool, "c1", "local", "2026-01-02T00:00:00Z", "hub")
	a := newApplier(t, pool, func(o *apply.Options) { o.Relay = true })

	loser := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, origin: "store1", table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
			row: lwwRowJSON("c1", "stale incoming", "2026-01-01T00:00:00Z", "store1")})
	res, err := applyBatch(t, a, loser)
	if err != nil || res != apply.Applied {
		t.Fatalf("apply loser = (%q, %v), want applied", res, err)
	}
	row := getLWWRow(t, pool, "c1")
	if row.name != "local" {
		t.Fatalf("local row changed to %q, want local kept", row.name)
	}
	// The hub's winning row is relayed with origin=hub so the sender gets it
	// back and converges; it is not the losing incoming row.
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != 1 {
		t.Fatalf("hs_outbox rows after losing LWW row = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox
		WHERE origin = 'hub' AND table_name = $1 AND op = 'U'
		  AND row_data->>'name' = 'local' AND row_data->>'updated_by' = 'hub'`, lwwTable); got != 1 {
		t.Fatalf("relayed hub winning row count = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox o
		WHERE o.row_data = (SELECT to_jsonb(t) FROM app.customer t WHERE t.customer_id = 'c1')`); got != 1 {
		t.Fatalf("relayed LWW row_data does not match post-apply local row")
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn WHERE channel = 'trading' AND commit_no IS NOT NULL AND row_count = 1`); got != 1 {
		t.Fatalf("committed hs_txn rows after losing row = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn t
		WHERE t.channel = 'trading' AND t.commit_no IS NOT NULL
		  AND t.byte_count > 0
		  AND t.byte_count = (SELECT coalesce(sum(pg_column_size(o.row_data)), 0)
		                        FROM hs_outbox o
		                       WHERE o.day = t.day AND o.txid = t.txid AND o.channel = t.channel)`); got != 1 {
		t.Fatalf("LWW relay hs_txn byte_count does not match outbox bytes (rows=%d)", got)
	}

	winner := encodeBatch(t, header(batchID2, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, origin: "store1", table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
			row: lwwRowJSON("c1", "fresh incoming", "2026-01-03T00:00:00Z", "store1")})
	res, err = applyBatch(t, a, winner)
	if err != nil || res != apply.Applied {
		t.Fatalf("apply winner = (%q, %v), want applied", res, err)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != 2 {
		t.Fatalf("hs_outbox rows after winning LWW row = %d, want 2", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox
		WHERE origin = 'store1' AND table_name = $1 AND op = 'U'
		  AND row_data->>'name' = 'fresh incoming'
		  AND row_data->>'updated_by' = 'store1'`, lwwTable); got != 1 {
		t.Fatalf("relayed winning LWW row count = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox o
		WHERE o.row_data = (SELECT to_jsonb(t) FROM app.customer t WHERE t.customer_id = 'c1')`); got != 1 {
		t.Fatalf("relayed LWW row_data does not match post-apply local row")
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn WHERE channel = 'trading' AND commit_no IS NOT NULL AND row_count = 1`); got != 2 {
		t.Fatalf("committed hs_txn rows after winner = %d, want 2", got)
	}
}

func TestApply_RelayDeleteIsRelayed(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.notes (id int PRIMARY KEY, body text NOT NULL)`)
	registerTable(t, pool, "app.notes", "trading", "id")
	addRelayRoute(t, pool, "app.notes")
	a := newApplier(t, pool, func(o *apply.Options) { o.Relay = true })

	insert := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, origin: "store1", table: "app.notes", op: "I", pk: `{"id":1}`, row: `{"id":1,"body":"x"}`})
	if res, err := applyBatch(t, a, insert); err != nil || res != apply.Applied {
		t.Fatalf("insert apply = (%q, %v)", res, err)
	}
	del := encodeBatch(t, header(batchID2, 1, 2, 1, 1),
		batchRow{c: 2, seq: 1, origin: "store1", table: "app.notes", op: "D", pk: `{"id":1}`, row: `{"id":1,"body":"x"}`})
	if res, err := applyBatch(t, a, del); err != nil || res != apply.Applied {
		t.Fatalf("delete apply = (%q, %v)", res, err)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.notes`); got != 0 {
		t.Fatalf("app.notes rows = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE op = 'D' AND origin = 'store1'
		AND pk = '{"id":1}'::jsonb AND row_data = '{"id":1,"body":"x"}'::jsonb`); got != 1 {
		t.Fatalf("relayed delete rows = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn WHERE channel = 'trading' AND commit_no IS NOT NULL`); got != 2 {
		t.Fatalf("committed hs_txn rows = %d, want 2", got)
	}
}

func TestApply_RelayCommitOrderMatchesHubOrder(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.notes (id int PRIMARY KEY, body text NOT NULL)`)
	registerTable(t, pool, "app.notes", "trading", "id")
	addRelayRoute(t, pool, "app.notes")
	a := newApplier(t, pool, func(o *apply.Options) { o.Relay = true })

	body1 := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, origin: "store1", table: "app.notes", op: "I", pk: `{"id":1}`, row: `{"id":1,"body":"one"}`})
	if res, err := applyBatchAs(t, a, "store1", body1); err != nil || res != apply.Applied {
		t.Fatalf("store1 apply = (%q, %v)", res, err)
	}
	body2 := encodeBatch(t, header(batchID2, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, origin: "store2", table: "app.notes", op: "I", pk: `{"id":2}`, row: `{"id":2,"body":"two"}`})
	if res, err := applyBatchAs(t, a, "store2", body2); err != nil || res != apply.Applied {
		t.Fatalf("store2 apply = (%q, %v)", res, err)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn WHERE channel = 'trading' AND commit_no IS NOT NULL`); got != 2 {
		t.Fatalf("committed hs_txn rows = %d, want 2", got)
	}
	rows, err := pool.Query(context.Background(), `
		SELECT o.origin, t.commit_no
		  FROM hs_outbox o
		  JOIN hs_txn t ON t.day = o.day AND t.txid = o.txid AND t.channel = o.channel
		 WHERE o.channel = 'trading'
		 ORDER BY o.seq`)
	if err != nil {
		t.Fatalf("query relay order: %v", err)
	}
	defer rows.Close()
	order := map[string]int64{}
	for rows.Next() {
		var origin string
		var commitNo int64
		if err := rows.Scan(&origin, &commitNo); err != nil {
			t.Fatalf("scan relay order: %v", err)
		}
		order[origin] = commitNo
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows relay order: %v", err)
	}
	if len(order) != 2 {
		t.Fatalf("relayed origins = %v, want store1 and store2", order)
	}
	if order["store1"] >= order["store2"] {
		t.Fatalf("hub commit order wrong: store1=%d store2=%d, want store1 < store2",
			order["store1"], order["store2"])
	}
}

func TestApply_RelayDuplicateBatchWritesNothing(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.notes (id int PRIMARY KEY, body text NOT NULL)`)
	registerTable(t, pool, "app.notes", "trading", "id")
	addRelayRoute(t, pool, "app.notes")
	a := newApplier(t, pool, func(o *apply.Options) { o.Relay = true })

	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, origin: "store1", table: "app.notes", op: "I", pk: `{"id":1}`, row: `{"id":1,"body":"x"}`})
	res, err := applyBatch(t, a, body)
	if err != nil || res != apply.Applied {
		t.Fatalf("first apply = (%q, %v), want applied", res, err)
	}
	res, err = applyBatch(t, a, body)
	if err != nil || res != apply.Duplicate {
		t.Fatalf("second apply = (%q, %v), want duplicate", res, err)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != 1 {
		t.Fatalf("hs_outbox rows after duplicate = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn`); got != 1 {
		t.Fatalf("hs_txn rows after duplicate = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.notes`); got != 1 {
		t.Fatalf("app.notes rows after duplicate = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 1 {
		t.Fatalf("hs_applied_batch rows after duplicate = %d, want 1", got)
	}
}

func TestApply_RelayCaptureTriggerDoesNotDuplicate(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.captured (id int PRIMARY KEY, body text NOT NULL)`)
	registerTable(t, pool, "app.captured", "trading", "id")
	addRelayRoute(t, pool, "app.captured")
	mustExec(t, pool, `CREATE TRIGGER hs_cap_captured
		AFTER INSERT OR UPDATE OR DELETE ON app.captured
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading', 'id')`)
	a := newApplier(t, pool, func(o *apply.Options) { o.Relay = true })

	body := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
		batchRow{c: 1, seq: 1, origin: "store1", table: "app.captured", op: "I", pk: `{"id":1}`, row: `{"id":1,"body":"a"}`},
		batchRow{c: 1, seq: 2, origin: "store1", table: "app.captured", op: "I", pk: `{"id":2}`, row: `{"id":2,"body":"b"}`})
	res, err := applyBatch(t, a, body)
	if err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v), want applied", res, err)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != 2 {
		t.Fatalf("hs_outbox rows = %d, want exactly 2 (one per relayed row)", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn WHERE channel = 'trading' AND row_count = 2`); got != 1 {
		t.Fatalf("hs_txn row_count=2 rows = %d, want 1", got)
	}
}

// TestApply_RelayLWWBackwardClockRelaysWinner (D-028.2): when updated_at goes
// backwards inside one batch the greatest version wins locally, and that same
// winning row (with its own origin) is what gets relayed. Picking the last row
// by position relayed nothing, because the last row is not the local winner.
func TestApply_RelayLWWBackwardClockRelaysWinner(t *testing.T) {
	pool := setupLWWDB(t)
	mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
		VALUES ($1, 'store', 'store', true)`, lwwTable)
	seedLWWRow(t, pool, "c1", "local", "2026-01-01T00:00:01Z", "hub")
	a := newApplier(t, pool, func(o *apply.Options) { o.Relay = true })

	body := encodeBatch(t, header(batchID1, 0, 2, 2, 2),
		batchRow{c: 1, seq: 1, origin: "store1", table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
			row: lwwRowJSON("c1", "ten", "2026-01-01T00:00:10Z", "store1")},
		batchRow{c: 2, seq: 1, origin: "store2", table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
			row: lwwRowJSON("c1", "five", "2026-01-01T00:00:05Z", "store2")})
	if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v)", res, err)
	}
	if row := getLWWRow(t, pool, "c1"); row.name != "ten" {
		t.Fatalf("local row = %q, want the greatest version 'ten'", row.name)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox
		WHERE origin = 'store1' AND row_data->>'name' = 'ten'`); got != 1 {
		t.Fatalf("relayed winning rows = %d, want 1 (origin store1, name ten)", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != 1 {
		t.Fatalf("hs_outbox rows = %d, want exactly 1", got)
	}
}
