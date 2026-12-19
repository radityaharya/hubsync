//go:build integration

package apply_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
	"hubsync/internal/testutil"
)

func setupPeerDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := testutil.NewMigratedDB(t, "store")
	mustExec(t, pool, `CREATE SCHEMA app`)
	mustExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
	return pool
}

func readRelayedRows(t *testing.T, pool *pgxpool.Pool, table string) []batchRow {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT t.commit_no, o.seq, o.origin, o.table_name, o.op, o.pk::text, o.row_data::text
		  FROM hs_txn t
		  JOIN hs_outbox o ON o.day = t.day AND o.txid = t.txid AND o.channel = t.channel
		 WHERE o.table_name = $1
		 ORDER BY t.commit_no, o.seq`, table)
	if err != nil {
		t.Fatalf("query relayed rows: %v", err)
	}
	defer rows.Close()
	var out []batchRow
	for rows.Next() {
		var r batchRow
		if err := rows.Scan(&r.c, &r.seq, &r.origin, &r.table, &r.op, &r.pk, &r.row); err != nil {
			t.Fatalf("scan relayed row: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read relayed rows: %v", err)
	}
	return out
}

func TestApply_RelaySecondaryConstraintPreservesIntermediateRows(t *testing.T) {
	cases := []struct {
		name      string
		ddl       []string
		seed      []string
		swapRows  []batchRow
		wantVals  []string
		checkSQL  string
		wantFinal map[int]string
	}{
		{
			name: "unique_constraint",
			ddl:  []string{`CREATE TABLE app.items (id int PRIMARY KEY, code text NOT NULL UNIQUE)`},
			seed: []string{
				`INSERT INTO app.items (id, code) VALUES (1, 'A'), (2, 'B')`,
			},
			swapRows: []batchRow{
				{c: 1, seq: 1, origin: "store1", table: "app.items", op: "U", pk: `{"id":1}`, row: `{"id":1,"code":"TMP"}`},
				{c: 1, seq: 2, origin: "store1", table: "app.items", op: "U", pk: `{"id":2}`, row: `{"id":2,"code":"A"}`},
				{c: 1, seq: 3, origin: "store1", table: "app.items", op: "U", pk: `{"id":1}`, row: `{"id":1,"code":"B"}`},
			},
			wantVals:  []string{"TMP", "A", "B"},
			checkSQL:  `SELECT id, code FROM app.items ORDER BY id`,
			wantFinal: map[int]string{1: "B", 2: "A"},
		},
		{
			name: "unique_index",
			ddl: []string{
				`CREATE TABLE app.items (id int PRIMARY KEY, code text NOT NULL)`,
				`CREATE UNIQUE INDEX items_code_uidx ON app.items (code)`,
			},
			seed: []string{
				`INSERT INTO app.items (id, code) VALUES (1, 'A'), (2, 'B')`,
			},
			swapRows: []batchRow{
				{c: 1, seq: 1, origin: "store1", table: "app.items", op: "U", pk: `{"id":1}`, row: `{"id":1,"code":"TMP"}`},
				{c: 1, seq: 2, origin: "store1", table: "app.items", op: "U", pk: `{"id":2}`, row: `{"id":2,"code":"A"}`},
				{c: 1, seq: 3, origin: "store1", table: "app.items", op: "U", pk: `{"id":1}`, row: `{"id":1,"code":"B"}`},
			},
			wantVals:  []string{"TMP", "A", "B"},
			checkSQL:  `SELECT id, code FROM app.items ORDER BY id`,
			wantFinal: map[int]string{1: "B", 2: "A"},
		},
		{
			name: "exclude_constraint",
			ddl: []string{
				`CREATE TABLE app.items (id int PRIMARY KEY, code int4range NOT NULL, EXCLUDE USING gist (code WITH &&))`,
			},
			seed: []string{
				`INSERT INTO app.items (id, code) VALUES (1, '[1,5)'), (2, '[10,15)')`,
			},
			swapRows: []batchRow{
				{c: 1, seq: 1, origin: "store1", table: "app.items", op: "U", pk: `{"id":1}`, row: `{"id":1,"code":"[100,105)"}`},
				{c: 1, seq: 2, origin: "store1", table: "app.items", op: "U", pk: `{"id":2}`, row: `{"id":2,"code":"[1,5)"}`},
				{c: 1, seq: 3, origin: "store1", table: "app.items", op: "U", pk: `{"id":1}`, row: `{"id":1,"code":"[10,15)"}`},
			},
			wantVals:  []string{"[100,105)", "[1,5)", "[10,15)"},
			checkSQL:  `SELECT id, code::text FROM app.items ORDER BY id`,
			wantFinal: map[int]string{1: "[10,15)", 2: "[1,5)"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hub := setupDB(t)
			peer := setupPeerDB(t)
			for _, q := range tc.ddl {
				mustExec(t, hub, q)
				mustExec(t, peer, q)
			}
			for _, q := range tc.seed {
				mustExec(t, hub, q)
				mustExec(t, peer, q)
			}
			registerTable(t, hub, "app.items", "trading", "id")
			addRelayRoute(t, hub, "app.items")
			addStoreToHubRoute(t, hub, "app.items")
			registerTable(t, peer, "app.items", "trading", "id")

			hubApplier := newApplier(t, hub, func(o *apply.Options) { o.Relay = true })
			peerApplier := newApplier(t, peer)

			// Apply the swap batch from store1 on the hub.
			inBatch := encodeBatch(t, header(batchID1, 0, 1, 1, len(tc.swapRows)), tc.swapRows...)
			res, err := applyBatchAs(t, hubApplier, "store1", inBatch)
			if err != nil {
				t.Fatalf("hub apply: %v", err)
			}
			if res != apply.Applied {
				t.Fatalf("hub result = %q, want %q", res, apply.Applied)
			}

			// Verify hub outbox kept all 3 rows in (commit_no, seq) order.
			relayed := readRelayedRows(t, hub, "app.items")
			if len(relayed) != len(tc.wantVals) {
				t.Fatalf("relayed row count = %d, want %d: %+v", len(relayed), len(tc.wantVals), relayed)
			}
			var relayedVals []string
			for _, r := range relayed {
				var v string
				if err := hub.QueryRow(context.Background(), `SELECT ($1::jsonb)->>'code'`, r.row).Scan(&v); err != nil {
					t.Fatalf("extract code: %v", err)
				}
				relayedVals = append(relayedVals, v)
			}
			for i, want := range tc.wantVals {
				if relayedVals[i] != want {
					t.Fatalf("relayed[%d].code = %q, want %q (all=%v)", i, relayedVals[i], want, relayedVals)
				}
			}

			// Verify hs_txn row_count matches the number of relayed rows.
			if got := mustCount(t, hub, `SELECT count(*) FROM hs_txn WHERE channel = 'trading' AND commit_no IS NOT NULL AND row_count = $1`, len(tc.wantVals)); got != 1 {
				t.Fatalf("hs_txn with row_count=%d count = %d, want 1", len(tc.wantVals), got)
			}

			// Re-encode the relayed rows and apply them on peer store2.
			h := header(uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e70"), 0, relayed[len(relayed)-1].c, 1, len(relayed))
			h.Node = "hub"
			outBatch := encodeBatch(t, h, relayed...)
			res, err = applyBatchAs(t, peerApplier, "hub", outBatch)
			if err != nil {
				t.Fatalf("peer apply failed: %v", err)
			}
			if res != apply.Applied {
				t.Fatalf("peer result = %q, want %q", res, apply.Applied)
			}

			// Verify both hub and peer converged to the swapped state.
			for label, pool := range map[string]*pgxpool.Pool{"hub": hub, "peer": peer} {
				rows, err := pool.Query(context.Background(), tc.checkSQL)
				if err != nil {
					t.Fatalf("%s query final: %v", label, err)
				}
				got := make(map[int]string)
				for rows.Next() {
					var id int
					var code string
					if err := rows.Scan(&id, &code); err != nil {
						rows.Close()
						t.Fatalf("%s scan final: %v", label, err)
					}
					got[id] = code
				}
				rows.Close()
				if err := rows.Err(); err != nil {
					t.Fatalf("%s final rows: %v", label, err)
				}
				for id, want := range tc.wantFinal {
					if got[id] != want {
						t.Fatalf("%s id=%d code=%q, want %q (all=%v)", label, id, got[id], want, got)
					}
				}
			}
		})
	}
}

func TestApply_RelayOrdinaryTableStillCollapses(t *testing.T) {
	hub := setupDB(t)
	mustExec(t, hub, `CREATE TABLE app.plain (id int PRIMARY KEY, body text NOT NULL)`)
	registerTable(t, hub, "app.plain", "trading", "id")
	addRelayRoute(t, hub, "app.plain")
	addStoreToHubRoute(t, hub, "app.plain")

	hubApplier := newApplier(t, hub, func(o *apply.Options) { o.Relay = true })
	body := encodeBatch(t, header(batchID1, 0, 1, 1, 3),
		batchRow{c: 1, seq: 1, origin: "store1", table: "app.plain", op: "I", pk: `{"id":1}`, row: `{"id":1,"body":"first"}`},
		batchRow{c: 1, seq: 2, origin: "store1", table: "app.plain", op: "U", pk: `{"id":1}`, row: `{"id":1,"body":"second"}`},
		batchRow{c: 1, seq: 3, origin: "store1", table: "app.plain", op: "U", pk: `{"id":1}`, row: `{"id":1,"body":"third"}`})
	res, err := applyBatchAs(t, hubApplier, "store1", body)
	if err != nil {
		t.Fatalf("hub apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("hub result = %q, want %q", res, apply.Applied)
	}

	relayed := readRelayedRows(t, hub, "app.plain")
	if len(relayed) != 1 {
		t.Fatalf("relayed row count = %d, want 1 (collapsed): %+v", len(relayed), relayed)
	}
	if relayed[0].op != "U" || relayed[0].row != `{"id": 1, "body": "third"}` {
		t.Fatalf("relayed row = %+v, want final update to 'third'", relayed[0])
	}
}
