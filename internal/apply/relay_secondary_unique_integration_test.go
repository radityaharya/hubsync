//go:build integration

package apply_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
)

func setupRelaySwapDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.swap (id int PRIMARY KEY, code text NOT NULL UNIQUE, note text)`)
	registerTable(t, pool, "app.swap", "trading", "id")
	mustExec(t, pool, `INSERT INTO app.swap VALUES (1, 'a', 'n1'), (2, 'b', 'n2')`)
	return pool
}

// TestApply_RelaySecondaryUniquePreservesStream reproduces a relay bug on a
// non-LWW table with a secondary unique constraint: the hub applies the batch
// sequentially and can swap two unique values through an intermediate state,
// but relay collapsed the staged rows to the last change per key. The spoke
// then received only `id=2 code=a` before `id=1 code=b`, hit 23505 on the first
// row, and blocked the channel. Relay must preserve the whole staged stream in
// commit/seq order for tables whose apply needs the sequential path.
func TestApply_RelaySecondaryUniquePreservesStream(t *testing.T) {
	hub := setupRelaySwapDB(t)
	spoke := setupRelaySwapDB(t)
	addStoreToHubRoute(t, hub, "app.swap")
	addRelayRoute(t, hub, "app.swap")
	addStoreToHubRoute(t, spoke, "app.swap")

	a := newApplier(t, hub, func(o *apply.Options) { o.Relay = true })
	body := encodeBatch(t, header(uuid.New(), 0, 1, 1, 3),
		batchRow{c: 1, seq: 1, origin: "store1", table: "app.swap", op: "U", pk: `{"id":1}`, row: `{"id":1,"code":"tmp","note":"h1"}`},
		batchRow{c: 1, seq: 2, origin: "store1", table: "app.swap", op: "U", pk: `{"id":2}`, row: `{"id":2,"code":"a","note":"h2"}`},
		batchRow{c: 1, seq: 3, origin: "store1", table: "app.swap", op: "U", pk: `{"id":1}`, row: `{"id":1,"code":"b","note":"h1"}`})
	if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
		t.Fatalf("hub apply = (%q, %v), want applied", res, err)
	}

	rows, err := hub.Query(context.Background(), `
		SELECT o.origin, o.table_name, o.op::text, o.pk::text, o.row_data::text, t.commit_no, o.seq
		  FROM hs_outbox o
		  JOIN hs_txn t ON t.day = o.day AND t.txid = o.txid AND t.channel = o.channel
		 WHERE o.table_name = 'app.swap'
		 ORDER BY o.seq`)
	if err != nil {
		t.Fatalf("read relayed rows: %v", err)
	}
	defer rows.Close()
	var relayed []batchRow
	var maxC int64
	for rows.Next() {
		var origin, table, op, pk, rowData string
		var c, seq int64
		if err := rows.Scan(&origin, &table, &op, &pk, &rowData, &c, &seq); err != nil {
			t.Fatalf("scan relayed row: %v", err)
		}
		relayed = append(relayed, batchRow{c: c, seq: seq, origin: origin, table: table, op: op, pk: pk, row: rowData})
		if c > maxC {
			maxC = c
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows relayed: %v", err)
	}

	recvBody := encodeBatch(t, header(uuid.New(), 0, maxC, 1, len(relayed)), relayed...)
	ra := newApplier(t, spoke)
	if res, err := applyBatch(t, ra, recvBody); err != nil || res != apply.Applied {
		t.Fatalf("spoke apply relayed batch = (%q, %v), want applied", res, err)
	}
	if got := advScalar(t, spoke, `SELECT string_agg(id||':'||code||':'||note, ',' ORDER BY id) FROM app.swap`); got != "1:b:h1,2:a:h2" {
		t.Fatalf("spoke rows = %s, want 1:b:h1,2:a:h2", got)
	}
	if len(relayed) != 3 {
		t.Fatalf("relayed rows = %d, want 3 (whole sequential stream): %+v", len(relayed), relayed)
	}
}
