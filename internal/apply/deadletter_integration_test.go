//go:build integration

package apply_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/apply"
	"hubsync/internal/wire"
)

const deadLetterPoisonValue = "poison_secret_value_4821"

var (
	dlBatchID1 = uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e71")
	dlBatchID2 = uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e72")
	dlBatchID3 = uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e73")
	dlBatchID4 = uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e74")
)

func setOnRowErrorMode(t *testing.T, pool *pgxpool.Pool, mode string) {
	t.Helper()
	mustExec(t, pool, `
		INSERT INTO hs_meta (key, value) VALUES ('on_row_error', $1)
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`, mode)
}

func setupDeadLetterCheckDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.dl_parent (
		id int PRIMARY KEY,
		v text NOT NULL
	)`)
	mustExec(t, pool, `CREATE TABLE app.dl_child (
		id int PRIMARY KEY,
		parent_id int NOT NULL REFERENCES app.dl_parent(id) DEFERRABLE INITIALLY IMMEDIATE,
		v text NOT NULL CHECK (v <> '`+deadLetterPoisonValue+`')
	)`)
	registerTable(t, pool, "app.dl_parent", "trading", "id")
	registerTable(t, pool, "app.dl_child", "trading", "id")
	return pool
}

func deadLetterCheckBody(t *testing.T, id uuid.UUID, n int, poison func(c int) bool) []byte {
	t.Helper()
	rows := make([]batchRow, 0, n*2)
	for c := 1; c <= n; c++ {
		rows = append(rows,
			batchRow{
				c: int64(c), seq: 1, table: "app.dl_parent", op: "I",
				pk:  fmt.Sprintf(`{"id":%d}`, c),
				row: fmt.Sprintf(`{"id":%d,"v":"p%d"}`, c, c),
			},
			batchRow{
				c: int64(c), seq: 2, table: "app.dl_child", op: "I",
				pk:  fmt.Sprintf(`{"id":%d}`, c),
				row: fmt.Sprintf(`{"id":%d,"parent_id":%d,"v":%q}`, c, c, poisonValue(c, poison)),
			},
		)
	}
	return encodeBatch(t, header(id, 0, int64(n), n, len(rows)), rows...)
}

func poisonValue(c int, poison func(int) bool) string {
	if poison != nil && poison(c) {
		return deadLetterPoisonValue
	}
	return fmt.Sprintf("ok%d", c)
}

type storedDeadLetter struct {
	BatchID  uuid.UUID
	CommitNo int64
	Error    string
	Rows     []string // JSON objects in wire row shape
	Wire     []storedWireRow
}

type storedWireRow struct {
	C      int64           `json:"c"`
	Seq    int64           `json:"seq"`
	Origin string          `json:"origin"`
	T      string          `json:"t"`
	Op     string          `json:"op"`
	PK     json.RawMessage `json:"pk"`
	Row    json.RawMessage `json:"row"`
}

func readDeadLetters(t *testing.T, pool *pgxpool.Pool) []storedDeadLetter {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		`SELECT batch_id, commit_no, error, rows FROM hs_dead_letter ORDER BY commit_no, id`)
	if err != nil {
		t.Fatalf("select hs_dead_letter: %v", err)
	}
	defer rows.Close()
	var out []storedDeadLetter
	for rows.Next() {
		var d storedDeadLetter
		var raw string
		if err := rows.Scan(&d.BatchID, &d.CommitNo, &d.Error, &raw); err != nil {
			t.Fatalf("scan hs_dead_letter: %v", err)
		}
		var objs []json.RawMessage
		if err := json.Unmarshal([]byte(raw), &objs); err != nil {
			t.Fatalf("decode dead letter rows %q: %v", raw, err)
		}
		d.Rows = make([]string, len(objs))
		for i, o := range objs {
			d.Rows[i] = string(o)
			var wr storedWireRow
			if err := json.Unmarshal(o, &wr); err != nil {
				t.Fatalf("decode dead letter wire row %q: %v", o, err)
			}
			d.Wire = append(d.Wire, wr)
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows hs_dead_letter: %v", err)
	}
	return out
}

func TestTAPPLY5_DeadLetterKeepsPoisonTxnWhole(t *testing.T) {
	pool := setupDeadLetterCheckDB(t)
	setOnRowErrorMode(t, pool, "dead_letter")
	reg := prometheus.NewRegistry()
	a := newApplier(t, pool, func(o *apply.Options) { o.Registry = reg })

	const txns = 10
	body := deadLetterCheckBody(t, dlBatchID1, txns, func(c int) bool { return c == 4 })
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("result = %q, want %q", res, apply.Applied)
	}
	if got := a.LastDeadLettered(); got != 1 {
		t.Fatalf("LastDeadLettered = %d, want 1", got)
	}

	// The other nine transactions are applied; no row of txn 4 is applied.
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_parent`); got != txns-1 {
		t.Fatalf("parent rows = %d, want %d", got, txns-1)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_child`); got != txns-1 {
		t.Fatalf("child rows = %d, want %d", got, txns-1)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_parent WHERE id = 4`); got != 0 {
		t.Fatalf("parent 4 rows = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_child WHERE id = 4`); got != 0 {
		t.Fatalf("child 4 rows = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_parent WHERE id <> 4 AND v = 'p' || id::text`); got != txns-1 {
		t.Fatalf("valid parent rows = %d, want %d", got, txns-1)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 1 {
		t.Fatalf("hs_applied_batch rows = %d, want 1", got)
	}

	dls := readDeadLetters(t, pool)
	if len(dls) != 1 {
		t.Fatalf("hs_dead_letter rows = %d, want 1", len(dls))
	}
	d := dls[0]
	if d.CommitNo != 4 {
		t.Fatalf("dead letter commit_no = %d, want 4", d.CommitNo)
	}
	if d.BatchID != dlBatchID1 {
		t.Fatalf("dead letter batch_id = %s, want %s", d.BatchID, dlBatchID1)
	}
	if len(d.Wire) != 2 {
		t.Fatalf("dead letter rows = %d, want 2 (whole txn)", len(d.Wire))
	}
	wantTables := []string{"app.dl_parent", "app.dl_child"}
	for i, wr := range d.Wire {
		if wr.C != 4 || wr.Seq != int64(i+1) || wr.Origin != testPeer || wr.T != wantTables[i] || wr.Op != "I" {
			t.Fatalf("dead letter wire row %d = %+v, want c=4 seq=%d origin=%s table=%s op=I",
				i, wr, i+1, testPeer, wantTables[i])
		}
		if len(wr.PK) == 0 || len(wr.Row) == 0 {
			t.Fatalf("dead letter wire row %d has empty pk/row", i)
		}
	}
	if !strings.Contains(d.Rows[1], deadLetterPoisonValue) {
		t.Fatalf("dead letter child row %q missing stored row value", d.Rows[1])
	}
	if d.Error == "" {
		t.Fatal("dead letter error is empty")
	}
	if !strings.Contains(d.Error, "23514") {
		t.Fatalf("dead letter error = %q, want check violation code 23514", d.Error)
	}
	if strings.Contains(d.Error, deadLetterPoisonValue) {
		t.Fatalf("dead letter error leaked row contents: %q", d.Error)
	}
	if got := counterValue(t, reg, "hubsync_dead_letter_txns_total",
		map[string]string{"channel": "trading"}); got != 1 {
		t.Fatalf("hubsync_dead_letter_txns_total = %v, want 1", got)
	}
}

func TestTAPPLY5_BlockModeUnchanged(t *testing.T) {
	// Default on_row_error is block; also check the explicit block value.
	for _, setMode := range []string{"", "block"} {
		name := "default"
		if setMode != "" {
			name = "explicit"
		}
		t.Run(name, func(t *testing.T) {
			testPool := setupDeadLetterCheckDB(t)
			if setMode != "" {
				setOnRowErrorMode(t, testPool, setMode)
			}
			a := newApplier(t, testPool)
			body := deadLetterCheckBody(t, dlBatchID2, 10, func(c int) bool { return c == 4 })
			res, err := applyBatch(t, a, body)
			if !errors.Is(err, wire.ErrApplyFailed) {
				t.Fatalf("apply error = %v (result %q), want apply_failed", err, res)
			}
			if res != "" {
				t.Fatalf("result = %q, want empty", res)
			}
			status, code := wire.Status(err)
			if status != 422 || code != "apply_failed" {
				t.Fatalf("wire.Status = (%d, %q), want (422, apply_failed)", status, code)
			}
			if strings.Contains(err.Error(), deadLetterPoisonValue) {
				t.Fatalf("apply error leaked row contents: %q", err)
			}
			if got := mustCount(t, testPool, `SELECT count(*) FROM app.dl_parent`); got != 0 {
				t.Fatalf("parent rows = %d, want 0", got)
			}
			if got := mustCount(t, testPool, `SELECT count(*) FROM app.dl_child`); got != 0 {
				t.Fatalf("child rows = %d, want 0", got)
			}
			if got := mustCount(t, testPool, `SELECT count(*) FROM hs_applied_batch`); got != 0 {
				t.Fatalf("hs_applied_batch rows = %d, want 0", got)
			}
			if got := mustCount(t, testPool, `SELECT count(*) FROM hs_dead_letter`); got != 0 {
				t.Fatalf("hs_dead_letter rows = %d, want 0", got)
			}
		})
	}
}

func TestApply_DeadLetterTwoPoisonTxns(t *testing.T) {
	for _, forceSeq := range []bool{false, true} {
		name := "fast"
		if forceSeq {
			name = "sequential"
		}
		t.Run(name, func(t *testing.T) {
			pool := setupDeadLetterCheckDB(t)
			setOnRowErrorMode(t, pool, "dead_letter")
			a := newApplier(t, pool, func(o *apply.Options) { o.ForceSequential = forceSeq })

			const txns = 6
			body := deadLetterCheckBody(t, dlBatchID3, txns, func(c int) bool { return c == 2 || c == 5 })
			res, err := applyBatch(t, a, body)
			if err != nil {
				t.Fatalf("apply: %v", err)
			}
			if res != apply.Applied {
				t.Fatalf("result = %q, want %q", res, apply.Applied)
			}
			if got := a.LastDeadLettered(); got != 2 {
				t.Fatalf("LastDeadLettered = %d, want 2", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_parent`); got != txns-2 {
				t.Fatalf("parent rows = %d, want %d", got, txns-2)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_child`); got != txns-2 {
				t.Fatalf("child rows = %d, want %d", got, txns-2)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_parent WHERE id IN (2, 5)`); got != 0 {
				t.Fatalf("poison parent rows = %d, want 0", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 1 {
				t.Fatalf("hs_applied_batch rows = %d, want 1", got)
			}
			dls := readDeadLetters(t, pool)
			if len(dls) != 2 {
				t.Fatalf("hs_dead_letter rows = %d, want 2", len(dls))
			}
			if dls[0].CommitNo != 2 || dls[1].CommitNo != 5 {
				t.Fatalf("dead letter commit numbers = [%d %d], want [2 5]", dls[0].CommitNo, dls[1].CommitNo)
			}
			for _, d := range dls {
				if len(d.Wire) != 2 {
					t.Fatalf("dead letter commit %d rows = %d, want 2", d.CommitNo, len(d.Wire))
				}
				for _, wr := range d.Wire {
					if wr.C != d.CommitNo {
						t.Fatalf("dead letter commit %d contains row c=%d", d.CommitNo, wr.C)
					}
				}
			}
		})
	}
}

func TestApply_DeadLetterAllFail(t *testing.T) {
	pool := setupDeadLetterCheckDB(t)
	setOnRowErrorMode(t, pool, "dead_letter")
	a := newApplier(t, pool)

	const txns = 3
	body := deadLetterCheckBody(t, dlBatchID1, txns, func(int) bool { return true })
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("result = %q, want %q", res, apply.Applied)
	}
	if got := a.LastDeadLettered(); got != txns {
		t.Fatalf("LastDeadLettered = %d, want %d", got, txns)
	}
	if a.LastPath() != "dead_letter" {
		t.Fatalf("LastPath = %q, want dead_letter", a.LastPath())
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_parent`); got != 0 {
		t.Fatalf("parent rows = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_child`); got != 0 {
		t.Fatalf("child rows = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 1 {
		t.Fatalf("hs_applied_batch rows = %d, want 1", got)
	}
	dls := readDeadLetters(t, pool)
	if len(dls) != txns {
		t.Fatalf("hs_dead_letter rows = %d, want %d", len(dls), txns)
	}
	for i, d := range dls {
		if d.CommitNo != int64(i+1) {
			t.Fatalf("dead letter %d commit_no = %d, want %d", i, d.CommitNo, i+1)
		}
		if len(d.Wire) != 2 {
			t.Fatalf("dead letter commit %d rows = %d, want 2", d.CommitNo, len(d.Wire))
		}
	}
}

func TestApply_DeadLetterCapExceededBlocks(t *testing.T) {
	pool := setupDeadLetterCheckDB(t)
	setOnRowErrorMode(t, pool, "dead_letter")
	a := newApplier(t, pool, func(o *apply.Options) { o.DeadLetterCap = 2 })

	body := deadLetterCheckBody(t, dlBatchID2, 5, func(int) bool { return true })
	res, err := applyBatch(t, a, body)
	if !errors.Is(err, wire.ErrApplyFailed) {
		t.Fatalf("apply error = %v (result %q), want apply_failed", err, res)
	}
	if res != "" {
		t.Fatalf("result = %q, want empty", res)
	}
	if !strings.Contains(err.Error(), "23514") {
		t.Fatalf("cap error = %q, want original check violation 23514", err)
	}
	if got := a.LastDeadLettered(); got != 0 {
		t.Fatalf("LastDeadLettered = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_parent`); got != 0 {
		t.Fatalf("parent rows = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_child`); got != 0 {
		t.Fatalf("child rows = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 0 {
		t.Fatalf("hs_applied_batch rows = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_dead_letter`); got != 0 {
		t.Fatalf("hs_dead_letter rows = %d, want 0", got)
	}
}

func TestApply_DeadLetterTransientErrorNotDeadLettered(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.dl_transient (id int PRIMARY KEY)`)
	mustExec(t, pool, `CREATE FUNCTION app.dl_raise_serial() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION 'injected serialization failure' USING ERRCODE = '40001';
		END $$`)
	mustExec(t, pool, `CREATE TRIGGER dl_serial BEFORE INSERT ON app.dl_transient
		FOR EACH ROW EXECUTE FUNCTION app.dl_raise_serial()`)
	registerTable(t, pool, "app.dl_transient", "trading", "id")
	setOnRowErrorMode(t, pool, "dead_letter")
	a := newApplier(t, pool)

	body := encodeBatch(t, header(dlBatchID3, 0, 2, 2, 2),
		batchRow{c: 1, seq: 1, table: "app.dl_transient", op: "I", pk: `{"id":1}`, row: `{"id":1}`},
		batchRow{c: 2, seq: 1, table: "app.dl_transient", op: "I", pk: `{"id":2}`, row: `{"id":2}`})
	res, err := applyBatch(t, a, body)
	if !errors.Is(err, wire.ErrUnavailable) {
		t.Fatalf("apply error = %v (result %q), want unavailable", err, res)
	}
	if res != "" {
		t.Fatalf("result = %q, want empty", res)
	}
	if status, code := wire.Status(err); status != 503 || code != "unavailable" {
		t.Fatalf("wire.Status = (%d, %q), want (503, unavailable)", status, code)
	}
	if got := a.LastDeadLettered(); got != 0 {
		t.Fatalf("LastDeadLettered = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_transient`); got != 0 {
		t.Fatalf("transient table rows = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 0 {
		t.Fatalf("hs_applied_batch rows = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_dead_letter`); got != 0 {
		t.Fatalf("hs_dead_letter rows = %d, want 0", got)
	}
}

func TestApply_DeadLetterIdempotentReplay(t *testing.T) {
	pool := setupDeadLetterCheckDB(t)
	setOnRowErrorMode(t, pool, "dead_letter")
	a := newApplier(t, pool)

	body := deadLetterCheckBody(t, dlBatchID4, 3, func(c int) bool { return c == 2 })
	res, err := applyBatch(t, a, body)
	if err != nil || res != apply.Applied {
		t.Fatalf("first apply = (%q, %v), want (%q, nil)", res, err, apply.Applied)
	}
	if got := a.LastDeadLettered(); got != 1 {
		t.Fatalf("first LastDeadLettered = %d, want 1", got)
	}
	res, err = applyBatch(t, a, body)
	if err != nil || res != apply.Duplicate {
		t.Fatalf("second apply = (%q, %v), want (%q, nil)", res, err, apply.Duplicate)
	}
	if got := a.LastDeadLettered(); got != 0 {
		t.Fatalf("second LastDeadLettered = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_parent`); got != 2 {
		t.Fatalf("parent rows = %d, want 2", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_child`); got != 2 {
		t.Fatalf("child rows = %d, want 2", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_dead_letter`); got != 1 {
		t.Fatalf("hs_dead_letter rows = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 1 {
		t.Fatalf("hs_applied_batch rows = %d, want 1", got)
	}
}

func TestApply_DeadLetterWithLWWAndRelay(t *testing.T) {
	pool := setupLWWDB(t)
	seedLWWRow(t, pool, "c1", "local", "2026-01-01T00:00:00Z", "a")
	mustExec(t, pool, `CREATE TABLE app.dl_notes (id int PRIMARY KEY, body text NOT NULL)`)
	registerTable(t, pool, "app.dl_notes", "trading", "id")
	addRelayRoute(t, pool, "app.dl_notes")
	addStoreToHubRoute(t, pool, "app.dl_notes")
	setOnRowErrorMode(t, pool, "dead_letter")

	reg := prometheus.NewRegistry()
	a := newApplier(t, pool, func(o *apply.Options) {
		o.Relay = true
		o.Registry = reg
	})

	const lwwSecret = "secret_lww_delete_value_771"
	body := encodeBatch(t, header(dlBatchID1, 0, 3, 3, 3),
		batchRow{c: 1, seq: 1, origin: "store1", table: "app.dl_notes", op: "I",
			pk: `{"id":1}`, row: `{"id":1,"body":"one"}`},
		batchRow{c: 2, seq: 1, origin: "store1", table: lwwTable, op: "D",
			pk:  lwwPKJSON("c1"),
			row: fmt.Sprintf(`{"customer_id":"c1","name":%q,"note":"n","updated_at":"2026-01-02T00:00:00Z","updated_by":"b","deleted_at":null}`, lwwSecret)},
		batchRow{c: 3, seq: 1, origin: "store1", table: "app.dl_notes", op: "I",
			pk: `{"id":2}`, row: `{"id":2,"body":"two"}`},
	)
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("result = %q, want %q", res, apply.Applied)
	}
	if got := a.LastDeadLettered(); got != 1 {
		t.Fatalf("LastDeadLettered = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.dl_notes`); got != 2 {
		t.Fatalf("notes rows = %d, want 2", got)
	}
	row := getLWWRow(t, pool, "c1")
	if row.name != "local" || row.updatedBy != "a" {
		t.Fatalf("LWW row changed on poison txn: (%q, %q)", row.name, row.updatedBy)
	}

	dls := readDeadLetters(t, pool)
	if len(dls) != 1 {
		t.Fatalf("hs_dead_letter rows = %d, want 1", len(dls))
	}
	d := dls[0]
	if d.CommitNo != 2 || len(d.Wire) != 1 || d.Wire[0].T != lwwTable || d.Wire[0].Op != "D" {
		t.Fatalf("dead letter = commit %d rows %+v, want commit 2 one delete on %s", d.CommitNo, d.Wire, lwwTable)
	}
	if strings.Contains(d.Error, lwwSecret) {
		t.Fatalf("dead letter error leaked row contents: %q", d.Error)
	}

	// Relay rows exist only for the two applied transactions.
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.dl_notes'`); got != 2 {
		t.Fatalf("relayed notes rows = %d, want 2", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = $1`, lwwTable); got != 0 {
		t.Fatalf("relayed LWW rows = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE pk IN ('{"id":1}'::jsonb, '{"id":2}'::jsonb)`); got != 2 {
		t.Fatalf("relayed applied note keys = %d, want 2", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn WHERE channel = 'trading' AND commit_no IS NOT NULL AND row_count = 2`); got != 1 {
		t.Fatalf("hs_txn row_count=2 rows = %d, want 1", got)
	}
	if got := counterValue(t, reg, "hubsync_dead_letter_txns_total",
		map[string]string{"channel": "trading"}); got != 1 {
		t.Fatalf("hubsync_dead_letter_txns_total = %v, want 1", got)
	}
}
