//go:build integration

package apply_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

const testPeer = "store1"

var (
	batchID1 = uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f")
	batchID2 = uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e60")
	batchID3 = uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e61")
)

func setupDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := testutil.NewMigratedDB(t, "hub")
	mustExec(t, pool, `CREATE SCHEMA app`)
	mustExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
	return pool
}

func mustExec(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func mustCount(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

func registerTable(t *testing.T, pool *pgxpool.Pool, name, channel string, pkCols ...string) {
	t.Helper()
	mustExec(t, pool,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES ($1, $2, 'row', $3)`,
		name, channel, pkCols)
}

func newApplier(t *testing.T, pool *pgxpool.Pool, mutate ...func(*apply.Options)) *apply.Applier {
	t.Helper()
	opts := apply.Options{
		Pool:   pool,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:  clock.Real{},
	}
	for _, m := range mutate {
		m(&opts)
	}
	a, err := apply.New(opts)
	if err != nil {
		t.Fatalf("apply.New: %v", err)
	}
	return a
}

type batchRow struct {
	c      int64
	seq    int64
	origin string
	table  string
	op     string
	pk     string
	row    string
}

func header(id uuid.UUID, fromNo, toNo int64, txnCount, rowCount int) wire.Header {
	return wire.Header{
		BatchID:       id,
		Node:          testPeer,
		Channel:       "trading",
		SchemaVersion: 1,
		FromNo:        fromNo,
		ToNo:          toNo,
		TxnCount:      txnCount,
		RowCount:      rowCount,
	}
}

func encodeBatch(t *testing.T, h wire.Header, rows ...batchRow) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	if err := enc.WriteHeader(&h); err != nil {
		t.Fatalf("write header: %v", err)
	}
	for _, r := range rows {
		origin := r.origin
		if origin == "" {
			origin = testPeer
		}
		if err := enc.WriteRow(&wire.Row{
			C:      r.c,
			Seq:    r.seq,
			Origin: origin,
			T:      r.table,
			Op:     r.op,
			PK:     json.RawMessage(r.pk),
			Row:    json.RawMessage(r.row),
		}); err != nil {
			t.Fatalf("write row: %v", err)
		}
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	return buf.Bytes()
}

func applyBatch(t *testing.T, a *apply.Applier, body []byte) (apply.Result, error) {
	t.Helper()
	return a.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewBuffer(body)))
}

func TestApply_DecoderError(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.items (id bigint PRIMARY KEY, name text NOT NULL)`)
	registerTable(t, pool, "app.items", "trading", "id")
	a := newApplier(t, pool)

	// Header claims one row, body has none: the decoder fails during COPY.
	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1))
	res, err := applyBatch(t, a, body)
	if !errors.Is(err, wire.ErrBadBatch) {
		t.Fatalf("apply error = %v (result %q), want bad_batch", err, res)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.items`); got != 0 {
		t.Fatalf("items count = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 0 {
		t.Fatalf("hs_applied_batch rows = %d, want 0", got)
	}
}

func TestApply_UnregisteredTable(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.ghost (id bigint PRIMARY KEY)`)
	a := newApplier(t, pool)

	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: "app.ghost", op: "I", pk: `{"id":1}`, row: `{"id":1}`})
	res, err := applyBatch(t, a, body)
	if !errors.Is(err, wire.ErrBadBatch) {
		t.Fatalf("apply error = %v (result %q), want bad_batch", err, res)
	}
	if !strings.Contains(err.Error(), "unregistered table") {
		t.Fatalf("apply error = %q, want unregistered table", err)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 0 {
		t.Fatalf("hs_applied_batch rows = %d, want 0", got)
	}
}

func TestApply_MetadataErrors(t *testing.T) {
	pool := setupDB(t)
	a := newApplier(t, pool)

	cases := []struct {
		name    string
		setup   func(t *testing.T)
		table   string
		wantErr error
	}{
		{
			name: "missing local table",
			setup: func(t *testing.T) {
				registerTable(t, pool, "app.missing", "trading", "id")
			},
			table:   "app.missing",
			wantErr: wire.ErrApplyFailed,
		},
		{
			name: "local table has no primary key",
			setup: func(t *testing.T) {
				mustExec(t, pool, `CREATE TABLE app.nopk (id int, name text)`)
				registerTable(t, pool, "app.nopk", "trading", "id")
			},
			table:   "app.nopk",
			wantErr: wire.ErrApplyFailed,
		},
		{
			name: "registered table name not schema-qualified",
			setup: func(t *testing.T) {
				registerTable(t, pool, "notqualified", "trading", "id")
			},
			table:   "notqualified",
			wantErr: wire.ErrBadBatch,
		},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.setup(t)
			body := encodeBatch(t, header(uuid.New(), int64(i), int64(i+1), 1, 1),
				batchRow{c: int64(i + 1), seq: 1, table: tc.table, op: "I",
					pk: `{"id":1}`, row: `{"id":1,"name":"x"}`})
			res, err := applyBatch(t, a, body)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("apply error = %v (result %q), want %v", err, res, tc.wantErr)
			}
		})
	}
}

func TestApply_PKOnlyAndEmptyRow(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.onlypk (id int PRIMARY KEY)`)
	registerTable(t, pool, "app.onlypk", "trading", "id")
	mustExec(t, pool, `CREATE TABLE app.emptyrow (id int PRIMARY KEY, name text)`)
	registerTable(t, pool, "app.emptyrow", "trading", "id")
	a := newApplier(t, pool)

	// A table with only a primary key inserts and upserts with DO NOTHING.
	body := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
		batchRow{c: 1, seq: 1, table: "app.onlypk", op: "I", pk: `{"id":1}`, row: `{"id":1}`},
		batchRow{c: 1, seq: 2, table: "app.onlypk", op: "U", pk: `{"id":1}`, row: `{"id":1}`})
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("apply onlypk: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("onlypk result = %q, want %q", res, apply.Applied)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.onlypk`); got != 1 {
		t.Fatalf("onlypk count = %d, want 1", got)
	}

	// A row object with no keys at all fails cleanly as apply_failed.
	empty := encodeBatch(t, header(batchID2, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: "app.emptyrow", op: "I", pk: `{"id":1}`, row: `{}`})
	res, err = applyBatch(t, a, empty)
	if !errors.Is(err, wire.ErrApplyFailed) {
		t.Fatalf("empty row error = %v (result %q), want apply_failed", err, res)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.emptyrow`); got != 0 {
		t.Fatalf("emptyrow count = %d, want 0", got)
	}
}

func TestApply_GeneratedColumnSkipped(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.gen (
		id int PRIMARY KEY,
		a int NOT NULL,
		g int GENERATED ALWAYS AS (a * 2) STORED
	)`)
	registerTable(t, pool, "app.gen", "trading", "id")
	a := newApplier(t, pool)

	// Incoming rows include the generated column value from the origin; the
	// applier ignores it and lets the local generated expression compute it.
	body := encodeBatch(t, header(batchID1, 0, 2, 2, 2),
		batchRow{c: 1, seq: 1, table: "app.gen", op: "I", pk: `{"id":1}`,
			row: `{"id":1,"a":3,"g":999}`},
		batchRow{c: 2, seq: 1, table: "app.gen", op: "U", pk: `{"id":1}`,
			row: `{"id":1,"a":5,"g":999}`})
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("apply generated column table: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("result = %q, want %q", res, apply.Applied)
	}
	var got int
	if err := pool.QueryRow(context.Background(), `SELECT g FROM app.gen WHERE id = 1`).Scan(&got); err != nil {
		t.Fatalf("select g: %v", err)
	}
	if got != 10 {
		t.Fatalf("generated g = %d, want 10", got)
	}
}

func TestTAPPLY1_SameBatchTwice(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.items (id bigint PRIMARY KEY, name text NOT NULL)`)
	registerTable(t, pool, "app.items", "trading", "id")
	a := newApplier(t, pool)

	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: "app.items", op: "I", pk: `{"id":1}`, row: `{"id":1,"name":"first"}`})

	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("first apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("first result = %q, want %q", res, apply.Applied)
	}

	res, err = applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("second apply: %v", err)
	}
	if res != apply.Duplicate {
		t.Fatalf("second result = %q, want %q", res, apply.Duplicate)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.items`); got != 1 {
		t.Fatalf("items count = %d, want 1", got)
	}
	var name string
	if err := pool.QueryRow(context.Background(), `SELECT name FROM app.items WHERE id = 1`).Scan(&name); err != nil {
		t.Fatalf("select name: %v", err)
	}
	if name != "first" {
		t.Fatalf("name = %q, want %q", name, "first")
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch WHERE peer = $1 AND batch_id = $2`, testPeer, batchID1); got != 1 {
		t.Fatalf("hs_applied_batch rows = %d, want 1", got)
	}
}

func TestTAPPLY2_CrashBetweenCommitAndAck(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.items (id bigint PRIMARY KEY, name text NOT NULL)`)
	registerTable(t, pool, "app.items", "trading", "id")

	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: "app.items", op: "I", pk: `{"id":1}`, row: `{"id":1,"name":"first"}`})

	// The first applier commits and is then dropped, simulating a crash
	// between commit and ack.
	crashed := newApplier(t, pool)
	res, err := applyBatch(t, crashed, body)
	if err != nil {
		t.Fatalf("first apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("first result = %q, want %q", res, apply.Applied)
	}
	crashed = nil

	fresh := newApplier(t, pool)
	res, err = applyBatch(t, fresh, body)
	if err != nil {
		t.Fatalf("retry after crash: %v", err)
	}
	if res != apply.Duplicate {
		t.Fatalf("retry result = %q, want %q", res, apply.Duplicate)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.items`); got != 1 {
		t.Fatalf("items count = %d, want 1", got)
	}
	var name string
	if err := pool.QueryRow(context.Background(), `SELECT name FROM app.items WHERE id = 1`).Scan(&name); err != nil {
		t.Fatalf("select name: %v", err)
	}
	if name != "first" {
		t.Fatalf("name = %q, want %q", name, "first")
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 1 {
		t.Fatalf("hs_applied_batch rows = %d, want 1", got)
	}
}

func TestTAPPLY3_UnknownColumn409(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.items (id bigint PRIMARY KEY, name text NOT NULL)`)
	registerTable(t, pool, "app.items", "trading", "id")
	a := newApplier(t, pool)

	body := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
		batchRow{c: 1, seq: 1, table: "app.items", op: "I", pk: `{"id":1}`, row: `{"id":1,"name":"ok"}`},
		batchRow{c: 1, seq: 2, table: "app.items", op: "I", pk: `{"id":2}`, row: `{"id":2,"name":"next","ghost":"x"}`})

	res, err := applyBatch(t, a, body)
	if !errors.Is(err, wire.ErrSchemaMismatch) {
		t.Fatalf("apply error = %v (result %q), want schema_mismatch", err, res)
	}
	status, code := wire.Status(err)
	if status != 409 || code != "schema_mismatch" {
		t.Fatalf("wire.Status = (%d, %q), want (409, schema_mismatch)", status, code)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.items`); got != 0 {
		t.Fatalf("items count after mismatch = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 0 {
		t.Fatalf("hs_applied_batch rows after mismatch = %d, want 0", got)
	}

	// The schema mismatch must invalidate the per-Applier metadata cache: once
	// the local table gains the column, the same batch applies cleanly.
	mustExec(t, pool, `ALTER TABLE app.items ADD COLUMN ghost text`)
	res, err = applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("apply after adding column: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("result after adding column = %q, want %q", res, apply.Applied)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.items`); got != 2 {
		t.Fatalf("items count after retry = %d, want 2", got)
	}
	var ghost *string
	if err := pool.QueryRow(context.Background(), `SELECT ghost FROM app.items WHERE id = 2`).Scan(&ghost); err != nil {
		t.Fatalf("select ghost: %v", err)
	}
	if ghost == nil || *ghost != "x" {
		t.Fatalf("ghost = %v, want %q", ghost, "x")
	}
}

func TestTAPPLY4_OutOfOrderFKAndCascade(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.parent (id int PRIMARY KEY, name text NOT NULL)`)
	mustExec(t, pool, `CREATE TABLE app.child (
		id int PRIMARY KEY,
		parent_id int NOT NULL REFERENCES app.parent(id)
			ON DELETE CASCADE DEFERRABLE INITIALLY IMMEDIATE,
		name text NOT NULL
	)`)
	registerTable(t, pool, "app.parent", "trading", "id")
	registerTable(t, pool, "app.child", "trading", "id")
	a := newApplier(t, pool)

	// Child row precedes its parent row inside one batch.
	insertBody := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
		batchRow{c: 1, seq: 1, table: "app.child", op: "I", pk: `{"id":1}`,
			row: `{"id":1,"parent_id":10,"name":"c1"}`},
		batchRow{c: 1, seq: 2, table: "app.parent", op: "I", pk: `{"id":10}`,
			row: `{"id":10,"name":"p10"}`})
	res, err := applyBatch(t, a, insertBody)
	if err != nil {
		t.Fatalf("apply inserts: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("insert result = %q, want %q", res, apply.Applied)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.parent WHERE id = 10 AND name = 'p10'`); got != 1 {
		t.Fatalf("parent row missing or wrong")
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.child WHERE id = 1 AND parent_id = 10 AND name = 'c1'`); got != 1 {
		t.Fatalf("child row missing or wrong")
	}

	// Delete the parent before the child row in the batch. The parent delete
	// cascades to the child; the following child delete is a harmless no-op.
	deleteBody := encodeBatch(t, header(batchID2, 1, 2, 1, 2),
		batchRow{c: 2, seq: 1, table: "app.parent", op: "D", pk: `{"id":10}`,
			row: `{"id":10,"name":"p10"}`},
		batchRow{c: 2, seq: 2, table: "app.child", op: "D", pk: `{"id":1}`,
			row: `{"id":1,"parent_id":10,"name":"c1"}`})
	res, err = applyBatch(t, a, deleteBody)
	if err != nil {
		t.Fatalf("apply deletes: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("delete result = %q, want %q", res, apply.Applied)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.parent`); got != 0 {
		t.Fatalf("parent count = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.child`); got != 0 {
		t.Fatalf("child count = %d, want 0", got)
	}
}

func TestApply_OrderWithinKey(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.kv (k text PRIMARY KEY, v text NOT NULL)`)
	registerTable(t, pool, "app.kv", "trading", "k")
	a := newApplier(t, pool)

	body := encodeBatch(t, header(batchID1, 0, 4, 4, 5),
		batchRow{c: 1, seq: 1, table: "app.kv", op: "I", pk: `{"k":"a"}`, row: `{"k":"a","v":"1"}`},
		batchRow{c: 2, seq: 1, table: "app.kv", op: "U", pk: `{"k":"a"}`, row: `{"k":"a","v":"2"}`},
		batchRow{c: 2, seq: 2, table: "app.kv", op: "U", pk: `{"k":"a"}`, row: `{"k":"a","v":"3"}`},
		batchRow{c: 3, seq: 1, table: "app.kv", op: "D", pk: `{"k":"a"}`, row: `{"k":"a","v":"3"}`},
		batchRow{c: 4, seq: 1, table: "app.kv", op: "I", pk: `{"k":"a"}`, row: `{"k":"a","v":"4"}`})
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("result = %q, want %q", res, apply.Applied)
	}
	var v string
	if err := pool.QueryRow(context.Background(), `SELECT v FROM app.kv WHERE k = 'a'`).Scan(&v); err != nil {
		t.Fatalf("select v: %v", err)
	}
	if v != "4" {
		t.Fatalf("v = %q, want %q", v, "4")
	}
}

func TestApply_AppliedWriteNotCaptured(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.captured (id bigint PRIMARY KEY, val text NOT NULL)`)
	registerTable(t, pool, "app.captured", "trading", "id")
	mustExec(t, pool, `CREATE TRIGGER hs_cap_captured
		AFTER INSERT OR UPDATE OR DELETE ON app.captured
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading', 'id')`)
	a := newApplier(t, pool)

	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: "app.captured", op: "I", pk: `{"id":1}`, row: `{"id":1,"val":"applied"}`})
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("result = %q, want %q", res, apply.Applied)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.captured`); got != 1 {
		t.Fatalf("captured count = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox`); got != 0 {
		t.Fatalf("hs_outbox rows after apply = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_txn`); got != 0 {
		t.Fatalf("hs_txn rows after apply = %d, want 0", got)
	}

	// Outside the applier the same trigger still captures normally.
	mustExec(t, pool, `INSERT INTO app.captured (id, val) VALUES (2, 'local')`)
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.captured' AND op = 'I'`); got != 1 {
		t.Fatalf("hs_outbox rows after local insert = %d, want 1", got)
	}
}

func TestApply_RollbackOnError(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.uniq (id bigint PRIMARY KEY, code text NOT NULL UNIQUE)`)
	registerTable(t, pool, "app.uniq", "trading", "id")
	a := newApplier(t, pool)

	const secret = "secret_row_value_987"
	body := encodeBatch(t, header(batchID1, 0, 1, 1, 3),
		batchRow{c: 1, seq: 1, table: "app.uniq", op: "I", pk: `{"id":1}`, row: `{"id":1,"code":"ok"}`},
		batchRow{c: 1, seq: 2, table: "app.uniq", op: "I", pk: `{"id":2}`, row: `{"id":2,"code":"` + secret + `"}`},
		batchRow{c: 1, seq: 3, table: "app.uniq", op: "I", pk: `{"id":3}`, row: `{"id":3,"code":"` + secret + `"}`})
	res, err := applyBatch(t, a, body)
	if err == nil {
		t.Fatalf("apply succeeded with duplicate unique values (result %q)", res)
	}
	if !errors.Is(err, wire.ErrApplyFailed) {
		t.Fatalf("apply error = %v, want apply_failed", err)
	}
	if !strings.Contains(err.Error(), "23505") {
		t.Fatalf("apply error = %q, want Postgres code 23505", err)
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("apply error leaked row contents: %q", err)
	}
	status, code := wire.Status(err)
	if status != 422 || code != "apply_failed" {
		t.Fatalf("wire.Status = (%d, %q), want (422, apply_failed)", status, code)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.uniq`); got != 0 {
		t.Fatalf("uniq count after failure = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 0 {
		t.Fatalf("hs_applied_batch rows after failure = %d, want 0", got)
	}
}

func TestApply_NumbersStayText(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.nums (
		id bigint PRIMARY KEY,
		big bigint NOT NULL,
		amount numeric(20,6) NOT NULL
	)`)
	registerTable(t, pool, "app.nums", "trading", "id")
	a := newApplier(t, pool)

	body := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
		batchRow{c: 1, seq: 1, table: "app.nums", op: "I", pk: `{"id":1}`,
			row: `{"id":1,"big":9007199254740993,"amount":12345678901234.123456}`},
		batchRow{c: 1, seq: 2, table: "app.nums", op: "I", pk: `{"id":2}`,
			row: `{"id":2,"big":9223372036854775807,"amount":-0.000001}`})
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("result = %q, want %q", res, apply.Applied)
	}
	cases := []struct {
		id         int
		wantBig    string
		wantAmount string
	}{
		{id: 1, wantBig: "9007199254740993", wantAmount: "12345678901234.123456"},
		{id: 2, wantBig: "9223372036854775807", wantAmount: "-0.000001"},
	}
	for _, tc := range cases {
		var big, amount string
		if err := pool.QueryRow(context.Background(),
			`SELECT big::text, amount::text FROM app.nums WHERE id = $1`, tc.id).Scan(&big, &amount); err != nil {
			t.Fatalf("select id %d: %v", tc.id, err)
		}
		if big != tc.wantBig || amount != tc.wantAmount {
			t.Errorf("id %d: got big=%q amount=%q, want big=%q amount=%q",
				tc.id, big, amount, tc.wantBig, tc.wantAmount)
		}
	}
}

func TestApply_LargeBatchMemory(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.big (id bigint PRIMARY KEY, v text NOT NULL)`)
	registerTable(t, pool, "app.big", "trading", "id")

	const n = 100000
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	if err := enc.WriteHeader(&wire.Header{
		BatchID:       batchID1,
		Node:          testPeer,
		Channel:       "trading",
		SchemaVersion: 1,
		FromNo:        0,
		ToNo:          1,
		TxnCount:      1,
		RowCount:      n,
	}); err != nil {
		t.Fatalf("write header: %v", err)
	}
	var pkBuf, rowBuf []byte
	for i := 1; i <= n; i++ {
		id := strconv.Itoa(i)
		pkBuf = append(pkBuf[:0], `{"id":`...)
		pkBuf = append(pkBuf, id...)
		pkBuf = append(pkBuf, '}')
		rowBuf = append(rowBuf[:0], `{"id":`...)
		rowBuf = append(rowBuf, id...)
		rowBuf = append(rowBuf, `,"v":"x"}`...)
		if err := enc.WriteRow(&wire.Row{
			C:      1,
			Seq:    int64(i),
			Origin: testPeer,
			T:      "app.big",
			Op:     "I",
			PK:     json.RawMessage(pkBuf),
			Row:    json.RawMessage(rowBuf),
		}); err != nil {
			t.Fatalf("write row %d: %v", i, err)
		}
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	a := newApplier(t, pool)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	res, err := a.Apply(context.Background(), testPeer, wire.NewDecoder(&buf))
	if err != nil {
		t.Fatalf("apply large batch: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("result = %q, want %q", res, apply.Applied)
	}

	runtime.GC()
	runtime.ReadMemStats(&after)
	growth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	if growth > 64<<20 {
		t.Fatalf("heap grew by %d bytes (limit %d) applying %d rows", growth, 64<<20, n)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.big`); got != n {
		t.Fatalf("big count = %d, want %d", got, n)
	}
	var v string
	if err := pool.QueryRow(context.Background(), `SELECT v FROM app.big WHERE id = $1`, n).Scan(&v); err != nil {
		t.Fatalf("select last row: %v", err)
	}
	if v != "x" {
		t.Fatalf("last value = %q, want %q", v, "x")
	}
}

func TestApply_DeadlockIsUnavailable(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.items (id bigint PRIMARY KEY, name text NOT NULL)`)
	mustExec(t, pool, `INSERT INTO app.items (id, name) VALUES (1, 'seed1'), (2, 'seed2')`)
	registerTable(t, pool, "app.items", "trading", "id")
	mustExec(t, pool, `CREATE OR REPLACE FUNCTION app.hs_slow_update() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_sleep(1);
			RETURN NEW;
		END $$`)
	mustExec(t, pool, `CREATE TRIGGER hs_slow_update BEFORE UPDATE ON app.items
		FOR EACH ROW EXECUTE FUNCTION app.hs_slow_update()`)

	// The sequential path locks rows in commit order, so the two batches below
	// lock ids 1 and 2 in opposite orders and deadlock every run. The fast
	// path's UPDATE locks in the planner's join order, which is not fixed, so
	// this test pins the sequential path to stay deterministic.
	forceSeq := func(o *apply.Options) { o.ForceSequential = true }
	a1 := newApplier(t, pool, forceSeq)
	a2 := newApplier(t, pool, forceSeq)

	body1 := encodeBatch(t, header(batchID1, 0, 2, 2, 2),
		batchRow{c: 1, seq: 1, table: "app.items", op: "U", pk: `{"id":1}`, row: `{"id":1,"name":"a1"}`},
		batchRow{c: 2, seq: 1, table: "app.items", op: "U", pk: `{"id":2}`, row: `{"id":2,"name":"a2"}`})
	body2 := encodeBatch(t, header(batchID2, 0, 2, 2, 2),
		batchRow{c: 1, seq: 1, table: "app.items", op: "U", pk: `{"id":2}`, row: `{"id":2,"name":"b2"}`},
		batchRow{c: 2, seq: 1, table: "app.items", op: "U", pk: `{"id":1}`, row: `{"id":1,"name":"b1"}`})

	type outcome struct {
		res apply.Result
		err error
	}
	out1 := make(chan outcome, 1)
	out2 := make(chan outcome, 1)
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		res, err := a1.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewBuffer(body1)))
		out1 <- outcome{res: res, err: err}
	}()
	go func() {
		defer wg.Done()
		<-start
		res, err := a2.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewBuffer(body2)))
		out2 <- outcome{res: res, err: err}
	}()
	close(start)
	wg.Wait()
	o1 := <-out1
	o2 := <-out2

	var failedBody []byte
	var failedApplier *apply.Applier
	switch {
	case o1.err != nil && o2.err == nil:
		if !errors.Is(o1.err, wire.ErrUnavailable) {
			t.Fatalf("aborted batch error = %v, want unavailable", o1.err)
		}
		if errors.Is(o1.err, wire.ErrApplyFailed) {
			t.Fatalf("aborted batch error = %v, must not be apply_failed", o1.err)
		}
		if o2.res != apply.Applied {
			t.Fatalf("surviving batch result = %q, want %q", o2.res, apply.Applied)
		}
		failedBody, failedApplier = body1, a1
	case o2.err != nil && o1.err == nil:
		if !errors.Is(o2.err, wire.ErrUnavailable) {
			t.Fatalf("aborted batch error = %v, want unavailable", o2.err)
		}
		if errors.Is(o2.err, wire.ErrApplyFailed) {
			t.Fatalf("aborted batch error = %v, must not be apply_failed", o2.err)
		}
		if o1.res != apply.Applied {
			t.Fatalf("surviving batch result = %q, want %q", o1.res, apply.Applied)
		}
		failedBody, failedApplier = body2, a2
	default:
		t.Fatalf("expected exactly one deadlock: outcome1=%+v outcome2=%+v", o1, o2)
	}

	mustExec(t, pool, `DROP TRIGGER hs_slow_update ON app.items`)
	res, err := failedApplier.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewBuffer(failedBody)))
	if err != nil {
		t.Fatalf("retry aborted batch: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("retry aborted batch result = %q, want %q", res, apply.Applied)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 2 {
		t.Fatalf("hs_applied_batch rows = %d, want 2", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.items`); got != 2 {
		t.Fatalf("items count = %d, want 2", got)
	}
}

func TestApply_ContextCancelIsUnavailable(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.items (id bigint PRIMARY KEY, name text NOT NULL)`)
	registerTable(t, pool, "app.items", "trading", "id")
	mustExec(t, pool, `CREATE OR REPLACE FUNCTION app.hs_slow_insert() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_sleep(5);
			RETURN NEW;
		END $$`)
	mustExec(t, pool, `CREATE TRIGGER hs_slow_insert BEFORE INSERT ON app.items
		FOR EACH ROW EXECUTE FUNCTION app.hs_slow_insert()`)
	a := newApplier(t, pool)

	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: "app.items", op: "I", pk: `{"id":1}`, row: `{"id":1,"name":"x"}`})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := a.Apply(ctx, testPeer, wire.NewDecoder(bytes.NewBuffer(body)))
		done <- err
	}()
	time.Sleep(200 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("apply with canceled context succeeded, want error")
		}
		if !errors.Is(err, wire.ErrUnavailable) {
			t.Fatalf("apply error = %v, want unavailable", err)
		}
		if errors.Is(err, wire.ErrApplyFailed) {
			t.Fatalf("apply error = %v, must not be apply_failed", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("apply did not return after context cancel")
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 0 {
		t.Fatalf("hs_applied_batch rows = %d, want 0", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.items`); got != 0 {
		t.Fatalf("items count = %d, want 0", got)
	}
}

// TestApply_ConcurrentFastPathBatchesOnSharedKeys applies several batches that
// all write the same keys, staged in different orders, at the same time on the
// fast path (UPDATE then INSERT in one statement). In local runs no attempt was
// aborted: the staged rows are collapsed with DISTINCT ON (pk), so every batch
// reaches the UPDATE in key order whatever order it arrived in. The test guards
// that: if a change makes two batches lock in different orders, a deadlock must
// only ever be reported as unavailable, retrying must finish every batch, and no
// row may end up with a value no batch wrote.
func TestApply_ConcurrentFastPathBatchesOnSharedKeys(t *testing.T) {
	const (
		nBatches = 6
		nKeys    = 1500
	)
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.shared (id bigint PRIMARY KEY, name text NOT NULL)`)
	mustExec(t, pool, `INSERT INTO app.shared SELECT g, 'seed' FROM generate_series(1, $1) g`, nKeys)
	registerTable(t, pool, "app.shared", "trading", "id")

	bodies := make([][]byte, nBatches)
	for b := 0; b < nBatches; b++ {
		rows := make([]batchRow, 0, nKeys)
		for i := 0; i < nKeys; i++ {
			// Batch 0 ascending, batch 1 descending, the rest strided.
			var id int
			switch {
			case b == 0:
				id = i + 1
			case b == 1:
				id = nKeys - i
			default:
				id = (i*(2*b+1))%nKeys + 1
			}
			rows = append(rows, batchRow{c: 1, seq: int64(i + 1), table: "app.shared", op: "U",
				pk:  fmt.Sprintf(`{"id":%d}`, id),
				row: fmt.Sprintf(`{"id":%d,"name":"b%d"}`, id, b)})
		}
		bodies[b] = encodeBatch(t, header(uuid.New(), 0, 1, 1, nKeys), rows...)
	}

	var wg sync.WaitGroup
	var fast, retries atomic.Int64
	errs := make(chan error, nBatches)
	start := make(chan struct{})
	for b := 0; b < nBatches; b++ {
		wg.Add(1)
		go func(b int) {
			defer wg.Done()
			ap := newApplier(t, pool)
			<-start
			for attempt := 0; attempt < 20; attempt++ {
				res, err := ap.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewReader(bodies[b])))
				if err == nil {
					if res != apply.Applied {
						errs <- fmt.Errorf("batch %d result %q, want applied", b, res)
					}
					if ap.LastPath() == "fast" {
						fast.Add(1)
					}
					return
				}
				if !errors.Is(err, wire.ErrUnavailable) || errors.Is(err, wire.ErrApplyFailed) {
					errs <- fmt.Errorf("batch %d: %w, want only unavailable (deadlock) errors", b, err)
					return
				}
				retries.Add(1)
			}
			errs <- fmt.Errorf("batch %d still unavailable after 20 attempts", b)
		}(b)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if t.Failed() {
		return
	}
	t.Logf("%d of %d batches took the fast path; %d attempts were aborted as unavailable", fast.Load(), nBatches, retries.Load())
	if fast.Load() == 0 {
		t.Fatal("no batch took the fast path, so this test did not exercise its lock order")
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != nBatches {
		t.Fatalf("hs_applied_batch rows = %d, want %d", got, nBatches)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.shared`); got != nKeys {
		t.Fatalf("rows = %d, want %d", got, nKeys)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.shared WHERE name !~ '^b[0-5]$'`); got != 0 {
		t.Fatalf("%d rows hold a value no batch wrote", got)
	}
}
