//go:build integration

package capture_test

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/capture"
	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

const (
	testNodeID       = "store-017"
	tradingChannel   = "trading"
	stocktakeChannel = "stocktake"
)

type modeSpec struct {
	name string
	mode string
}

var bothModes = []modeSpec{
	{name: "row", mode: "row"},
	{name: "statement", mode: "statement"},
}

const createItemsSQL = `CREATE TABLE public.items (id int PRIMARY KEY, name text NOT NULL, qty int NOT NULL)`

func mustExec(t testing.TB, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func mustExecTx(t testing.TB, tx pgx.Tx, query string, args ...any) {
	t.Helper()
	if _, err := tx.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func queryInt(t testing.TB, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

func queryStrings(t testing.TB, pool *pgxpool.Pool, query string, args ...any) []string {
	t.Helper()
	rows, err := pool.Query(context.Background(), query, args...)
	if err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatalf("scan %q: %v", query, err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows %q: %v", query, err)
	}
	return out
}

func ensureChannel(t testing.TB, pool *pgxpool.Pool, channel string) {
	t.Helper()
	mustExec(t, pool,
		`INSERT INTO hs_channel (channel) VALUES ($1) ON CONFLICT (channel) DO NOTHING`, channel)
}

func registerTable(t testing.TB, pool *pgxpool.Pool, table, channel, mode string, pkCols ...string) {
	t.Helper()
	mustExec(t, pool,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES ($1, $2, $3, $4)`,
		table, channel, mode, pkCols)
}

func createSyncedTable(t testing.TB, pool *pgxpool.Pool, table, channel, mode, createSQL string, pkCols ...string) {
	t.Helper()
	ensureChannel(t, pool, channel)
	mustExec(t, pool, createSQL)
	registerTable(t, pool, table, channel, mode, pkCols...)
	if err := admin.NewCaptureInstaller(pool).Install(context.Background(), table); err != nil {
		t.Fatalf("Install(%s): %v", table, err)
	}
}

func clearCapture(t testing.TB, pool *pgxpool.Pool) {
	t.Helper()
	mustExec(t, pool, `DELETE FROM hs_outbox`)
	mustExec(t, pool, `DELETE FROM hs_txn`)
}

type outboxRow struct {
	Channel   string
	Origin    string
	TableName string
	Op        string
	PK        string
	RowData   string
}

func captureOutboxRows(t testing.TB, pool *pgxpool.Pool, tableName string) []outboxRow {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT channel, origin, table_name, op, pk::text, row_data::text
		  FROM hs_outbox
		 WHERE table_name = $1
		 ORDER BY seq`, tableName)
	if err != nil {
		t.Fatalf("query hs_outbox: %v", err)
	}
	defer rows.Close()
	var out []outboxRow
	for rows.Next() {
		var r outboxRow
		if err := rows.Scan(&r.Channel, &r.Origin, &r.TableName, &r.Op, &r.PK, &r.RowData); err != nil {
			t.Fatalf("scan hs_outbox: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("hs_outbox rows: %v", err)
	}
	return out
}

func canonJSON(t testing.TB, s string) string {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("decode json %q: %v", s, err)
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encode json %q: %v", s, err)
	}
	return string(b)
}

func canonicalOutboxRows(t testing.TB, rows []outboxRow) []outboxRow {
	t.Helper()
	out := make([]outboxRow, len(rows))
	for i, r := range rows {
		r.PK = canonJSON(t, r.PK)
		r.RowData = canonJSON(t, r.RowData)
		out[i] = r
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		switch {
		case a.Channel != b.Channel:
			return a.Channel < b.Channel
		case a.TableName != b.TableName:
			return a.TableName < b.TableName
		case a.Op != b.Op:
			return a.Op < b.Op
		case a.PK != b.PK:
			return a.PK < b.PK
		case a.RowData != b.RowData:
			return a.RowData < b.RowData
		default:
			return a.Origin < b.Origin
		}
	})
	return out
}

func assertOutboxRows(t testing.TB, got, want []outboxRow) {
	t.Helper()
	g := canonicalOutboxRows(t, got)
	w := canonicalOutboxRows(t, want)
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("outbox rows mismatch\n got: %+v\nwant: %+v", g, w)
	}
}

func itemRow(qualified, id, name string, qty int) string {
	return fmt.Sprintf(`INSERT INTO %s (id, name, qty) VALUES (%s, %s, %d)`, qualified, id, pgQuote(name), qty)
}

func pgQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func TestTCAP1_InsertUpdateDeleteCaptured(t *testing.T) {
	for _, mc := range bothModes {
		t.Run(mc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, testNodeID)
			ctx := context.Background()
			createSyncedTable(t, pool, "public.items", tradingChannel, mc.mode, createItemsSQL, "id")

			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			mustExecTx(t, tx, itemRow("public.items", "1", "apple", 5))
			mustExecTx(t, tx, `UPDATE public.items SET name = 'pear', qty = 6 WHERE id = 1`)
			mustExecTx(t, tx, `DELETE FROM public.items WHERE id = 1`)
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("commit: %v", err)
			}

			want := []outboxRow{
				{Channel: tradingChannel, Origin: testNodeID, TableName: "public.items", Op: "I",
					PK: `{"id":1}`, RowData: `{"id":1,"name":"apple","qty":5}`},
				{Channel: tradingChannel, Origin: testNodeID, TableName: "public.items", Op: "U",
					PK: `{"id":1}`, RowData: `{"id":1,"name":"pear","qty":6}`},
				{Channel: tradingChannel, Origin: testNodeID, TableName: "public.items", Op: "D",
					PK: `{"id":1}`, RowData: `{"id":1,"name":"pear","qty":6}`},
			}
			assertOutboxRows(t, captureOutboxRows(t, pool, "public.items"), want)

			var count int
			var commitNo *int64
			var rowCount int64
			if err := pool.QueryRow(ctx, `
				SELECT count(*), min(commit_no), coalesce(sum(row_count), 0)
				  FROM hs_txn WHERE channel = $1`, tradingChannel).
				Scan(&count, &commitNo, &rowCount); err != nil {
				t.Fatalf("read hs_txn: %v", err)
			}
			if count != 1 || commitNo == nil || *commitNo <= 0 || rowCount != 3 {
				t.Fatalf("hs_txn = count %d commit_no %v row_count %d, want one committed txn with 3 rows",
					count, commitNo, rowCount)
			}
		})
	}
}

func TestTCAP2_RollbackLeavesNothing(t *testing.T) {
	for _, mc := range bothModes {
		t.Run(mc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, testNodeID)
			ctx := context.Background()
			createSyncedTable(t, pool, "public.items", tradingChannel, mc.mode, createItemsSQL, "id")

			t.Run("transaction rollback", func(t *testing.T) {
				tx, err := pool.Begin(ctx)
				if err != nil {
					t.Fatalf("begin: %v", err)
				}
				mustExecTx(t, tx, itemRow("public.items", "1", "apple", 5))
				if err := tx.Rollback(ctx); err != nil {
					t.Fatalf("rollback: %v", err)
				}
				if n := queryInt(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
					t.Errorf("hs_outbox rows = %d, want 0", n)
				}
				if n := queryInt(t, pool, `SELECT count(*) FROM hs_txn`); n != 0 {
					t.Errorf("hs_txn rows = %d, want 0", n)
				}
				if n := queryInt(t, pool, `SELECT count(*) FROM public.items`); n != 0 {
					t.Errorf("items rows = %d, want 0", n)
				}
			})

			t.Run("savepoint rollback leaves nothing", func(t *testing.T) {
				clearCapture(t, pool)
				tx, err := pool.Begin(ctx)
				if err != nil {
					t.Fatalf("begin: %v", err)
				}
				mustExecTx(t, tx, `SAVEPOINT sp`)
				mustExecTx(t, tx, itemRow("public.items", "2", "banana", 7))
				mustExecTx(t, tx, `ROLLBACK TO SAVEPOINT sp`)
				if err := tx.Commit(ctx); err != nil {
					t.Fatalf("commit: %v", err)
				}
				if n := queryInt(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
					t.Errorf("hs_outbox rows = %d, want 0", n)
				}
				if n := queryInt(t, pool, `SELECT count(*) FROM hs_txn`); n != 0 {
					t.Errorf("hs_txn rows = %d, want 0", n)
				}
			})

			t.Run("savepoint rollback keeps outer write", func(t *testing.T) {
				clearCapture(t, pool)
				tx, err := pool.Begin(ctx)
				if err != nil {
					t.Fatalf("begin: %v", err)
				}
				mustExecTx(t, tx, itemRow("public.items", "3", "cherry", 8))
				mustExecTx(t, tx, `SAVEPOINT sp`)
				mustExecTx(t, tx, itemRow("public.items", "4", "damson", 9))
				mustExecTx(t, tx, `ROLLBACK TO SAVEPOINT sp`)
				if err := tx.Commit(ctx); err != nil {
					t.Fatalf("commit: %v", err)
				}
				want := []outboxRow{
					{Channel: tradingChannel, Origin: testNodeID, TableName: "public.items", Op: "I",
						PK: `{"id":3}`, RowData: `{"id":3,"name":"cherry","qty":8}`},
				}
				assertOutboxRows(t, captureOutboxRows(t, pool, "public.items"), want)
				if n := queryInt(t, pool, `SELECT row_count FROM hs_txn WHERE channel = $1`, tradingChannel); n != 1 {
					t.Errorf("hs_txn row_count = %d, want 1", n)
				}
			})
		})
	}
}

func TestTORD1_CommitOrderMatchesCommitNo(t *testing.T) {
	for _, mc := range bothModes {
		t.Run(mc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, testNodeID)
			ctx := context.Background()
			createSyncedTable(t, pool, "public.items", tradingChannel, mc.mode, createItemsSQL, "id")

			tx1, err := pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin tx1: %v", err)
			}
			tx2, err := pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin tx2: %v", err)
			}
			mustExecTx(t, tx1, itemRow("public.items", "1", "first", 1))
			mustExecTx(t, tx2, itemRow("public.items", "2", "second", 2))
			// tx2 commits first even though tx1 wrote first.
			if err := tx2.Commit(ctx); err != nil {
				t.Fatalf("commit tx2: %v", err)
			}
			if err := tx1.Commit(ctx); err != nil {
				t.Fatalf("commit tx1: %v", err)
			}

			rows, err := pool.Query(ctx, `
				SELECT (o.row_data->>'id')::int, t.commit_no
				  FROM hs_outbox o
				  JOIN hs_txn t
				    ON t.txid = o.txid AND t.channel = o.channel AND t.day = o.day
				 WHERE o.table_name = 'public.items'
				 ORDER BY t.commit_no`)
			if err != nil {
				t.Fatalf("query commit order: %v", err)
			}
			defer rows.Close()
			var ids []int
			var nos []int64
			for rows.Next() {
				var id int
				var no int64
				if err := rows.Scan(&id, &no); err != nil {
					t.Fatalf("scan commit order: %v", err)
				}
				ids = append(ids, id)
				nos = append(nos, no)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("commit order rows: %v", err)
			}
			if !reflect.DeepEqual(ids, []int{2, 1}) {
				t.Fatalf("commit order ids = %v, want [2 1]", ids)
			}
			if len(nos) != 2 || nos[0] >= nos[1] || nos[0] <= 0 {
				t.Fatalf("commit numbers = %v, want two positive increasing numbers", nos)
			}
		})
	}
}

func TestTCAP3_PrimaryKeyUpdateRowMode(t *testing.T) {
	pool := testutil.NewMigratedDB(t, testNodeID)
	createSyncedTable(t, pool, "public.items", tradingChannel, "row", createItemsSQL, "id")
	mustExec(t, pool, itemRow("public.items", "1", "apple", 5))
	clearCapture(t, pool)

	mustExec(t, pool, `UPDATE public.items SET id = 2, name = 'pear' WHERE id = 1`)

	want := []outboxRow{
		{Channel: tradingChannel, Origin: testNodeID, TableName: "public.items", Op: "D",
			PK: `{"id":1}`, RowData: `{"id":1,"name":"apple","qty":5}`},
		{Channel: tradingChannel, Origin: testNodeID, TableName: "public.items", Op: "I",
			PK: `{"id":2}`, RowData: `{"id":2,"name":"pear","qty":5}`},
	}
	assertOutboxRows(t, captureOutboxRows(t, pool, "public.items"), want)
	if n := queryInt(t, pool, `SELECT row_count FROM hs_txn WHERE channel = $1`, tradingChannel); n != 2 {
		t.Errorf("hs_txn row_count = %d, want 2", n)
	}
}

func TestTCAP4_NoopUpdateNotCaptured(t *testing.T) {
	for _, mc := range bothModes {
		t.Run(mc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, testNodeID)
			createSyncedTable(t, pool, "public.items", tradingChannel, mc.mode, createItemsSQL, "id")
			mustExec(t, pool, itemRow("public.items", "1", "apple", 5))
			clearCapture(t, pool)

			mustExec(t, pool, `UPDATE public.items SET name = 'apple', qty = 5 WHERE id = 1`)

			if rows := captureOutboxRows(t, pool, "public.items"); len(rows) != 0 {
				t.Errorf("hs_outbox rows = %+v, want none", rows)
			}
			if n := queryInt(t, pool, `SELECT count(*) FROM hs_txn`); n != 0 {
				t.Errorf("hs_txn rows = %d, want 0", n)
			}
		})
	}
}

func TestTCAP5_TruncateBlocked(t *testing.T) {
	for _, mc := range bothModes {
		t.Run(mc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, testNodeID)
			ctx := context.Background()
			createSyncedTable(t, pool, "public.items", tradingChannel, mc.mode, createItemsSQL, "id")
			mustExec(t, pool, itemRow("public.items", "1", "apple", 5))
			clearCapture(t, pool)

			_, err := pool.Exec(ctx, `TRUNCATE public.items`)
			if err == nil {
				t.Fatal("TRUNCATE on synced table succeeded, want exception")
			}
			if !strings.Contains(err.Error(), "TRUNCATE is not allowed") {
				t.Errorf("TRUNCATE error = %q, want it to mention TRUNCATE is not allowed", err.Error())
			}
			if n := queryInt(t, pool, `SELECT count(*) FROM public.items`); n != 1 {
				t.Errorf("items rows after blocked truncate = %d, want 1", n)
			}
			if rows := captureOutboxRows(t, pool, "public.items"); len(rows) != 0 {
				t.Errorf("hs_outbox rows = %+v, want none", rows)
			}
			if n := queryInt(t, pool, `SELECT count(*) FROM hs_txn`); n != 0 {
				t.Errorf("hs_txn rows = %d, want 0", n)
			}
		})
	}
}

func TestTCAP6_AppliedWritesNotCaptured(t *testing.T) {
	for _, mc := range bothModes {
		t.Run(mc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, testNodeID)
			ctx := context.Background()
			createSyncedTable(t, pool, "public.items", tradingChannel, mc.mode, createItemsSQL, "id")

			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			mustExecTx(t, tx, `SELECT set_config('hubsync.applying', 'on', true)`)
			mustExecTx(t, tx, itemRow("public.items", "1", "apple", 5))
			mustExecTx(t, tx, `UPDATE public.items SET name = 'pear' WHERE id = 1`)
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("commit: %v", err)
			}

			if n := queryInt(t, pool, `SELECT count(*) FROM public.items`); n != 1 {
				t.Errorf("items rows = %d, want 1", n)
			}
			if rows := captureOutboxRows(t, pool, "public.items"); len(rows) != 0 {
				t.Errorf("hs_outbox rows = %+v, want none", rows)
			}
			if n := queryInt(t, pool, `SELECT count(*) FROM hs_txn`); n != 0 {
				t.Errorf("hs_txn rows = %d, want 0", n)
			}
		})
	}
}

// TestTCAP7 normalisation: the twin tables are public.twin_row and
// public.twin_stmt. Their table_name is mapped to the shared logical name
// public.twin; pk and row_data are compared as canonical JSON; rows are
// compared as a sorted set on (channel, table_name, op, pk, row_data) so seq,
// day/txid and order inside one statement are ignored. The origin node is the
// same for both twins and is also ignored.
func TestTCAP7_BothModesProduceIdenticalOutboxRows(t *testing.T) {
	pool := testutil.NewMigratedDB(t, testNodeID)
	ctx := context.Background()

	ensureChannel(t, pool, tradingChannel)
	mustExec(t, pool, `CREATE TABLE public.twin_row (id int PRIMARY KEY, name text NOT NULL, qty int NOT NULL)`)
	mustExec(t, pool, `CREATE TABLE public.twin_stmt (id int PRIMARY KEY, name text NOT NULL, qty int NOT NULL)`)
	registerTable(t, pool, "public.twin_row", tradingChannel, "row", "id")
	registerTable(t, pool, "public.twin_stmt", tradingChannel, "statement", "id")
	inst := admin.NewCaptureInstaller(pool)
	for _, table := range []string{"public.twin_row", "public.twin_stmt"} {
		if err := inst.Install(ctx, table); err != nil {
			t.Fatalf("Install(%s): %v", table, err)
		}
	}

	statements := func(table string) []string {
		return []string{
			fmt.Sprintf(`INSERT INTO %s (id, name, qty) VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)`, table),
			fmt.Sprintf(`UPDATE %s SET qty = qty + 5 WHERE id IN (1, 2)`, table),
			fmt.Sprintf(`UPDATE %s SET name = 'z' WHERE id = 1`, table),
			fmt.Sprintf(`UPDATE %s SET qty = qty WHERE id = 3`, table),
			fmt.Sprintf(`DELETE FROM %s WHERE id = 3`, table),
		}
	}
	runAll := func(table string) {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin %s: %v", table, err)
		}
		for _, stmt := range statements(table) {
			mustExecTx(t, tx, stmt)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit %s: %v", table, err)
		}
	}
	runAll("public.twin_row")
	runAll("public.twin_stmt")

	normalise := func(rows []outboxRow) []outboxRow {
		out := make([]outboxRow, len(rows))
		for i, r := range rows {
			switch r.TableName {
			case "public.twin_row", "public.twin_stmt":
				r.TableName = "public.twin"
			default:
				t.Fatalf("unexpected table_name %q", r.TableName)
			}
			r.Origin = ""
			out[i] = r
		}
		return canonicalOutboxRows(t, out)
	}

	rowRows := normalise(captureOutboxRows(t, pool, "public.twin_row"))
	stmtRows := normalise(captureOutboxRows(t, pool, "public.twin_stmt"))
	if len(rowRows) == 0 {
		t.Fatal("twin tables captured no outbox rows")
	}
	if !reflect.DeepEqual(rowRows, stmtRows) {
		t.Fatalf("row and statement outbox sets differ\nrow:  %+v\nstmt: %+v", rowRows, stmtRows)
	}
}

func TestTCAP8_StatementModePKChangeRaises(t *testing.T) {
	pool := testutil.NewMigratedDB(t, testNodeID)
	ctx := context.Background()
	createSyncedTable(t, pool, "public.items", tradingChannel, "statement", createItemsSQL, "id")
	mustExec(t, pool, itemRow("public.items", "1", "apple", 5))
	clearCapture(t, pool)

	_, err := pool.Exec(ctx, `UPDATE public.items SET id = 2 WHERE id = 1`)
	if err == nil {
		t.Fatal("primary key update in statement mode succeeded, want exception")
	}
	if !strings.Contains(err.Error(), "primary key") {
		t.Errorf("error = %q, want it to mention primary key", err.Error())
	}
	if n := queryInt(t, pool, `SELECT count(*) FROM public.items WHERE id = 1`); n != 1 {
		t.Errorf("original row count = %d, want 1 (statement rolled back)", n)
	}
	if n := queryInt(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
		t.Errorf("hs_outbox rows = %d, want 0", n)
	}
	if n := queryInt(t, pool, `SELECT count(*) FROM hs_txn`); n != 0 {
		t.Errorf("hs_txn rows = %d, want 0", n)
	}
}

func TestTCAP9_TxnRowLimitExceeded(t *testing.T) {
	for _, mc := range bothModes {
		t.Run(mc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, testNodeID)
			ctx := context.Background()
			if err := admin.Init(ctx, pool, admin.InitOptions{
				NodeID:     testNodeID,
				NodeGroup:  "store",
				MaxTxnRows: 2,
			}); err != nil {
				t.Fatalf("admin.Init max_txn_rows=2: %v", err)
			}
			createSyncedTable(t, pool, "public.items", tradingChannel, mc.mode, createItemsSQL, "id")

			var err error
			if mc.mode == "statement" {
				_, err = pool.Exec(ctx,
					`INSERT INTO public.items (id, name, qty) VALUES (1, 'a', 1), (2, 'b', 2), (3, 'c', 3)`)
			} else {
				tx, beginErr := pool.Begin(ctx)
				if beginErr != nil {
					t.Fatalf("begin: %v", beginErr)
				}
				mustExecTx(t, tx, itemRow("public.items", "1", "a", 1))
				mustExecTx(t, tx, itemRow("public.items", "2", "b", 2))
				_, err = tx.Exec(ctx, itemRow("public.items", "3", "c", 3))
				_ = tx.Rollback(ctx)
			}
			if err == nil {
				t.Fatal("transaction over max_txn_rows succeeded, want exception")
			}
			if !strings.Contains(err.Error(), "captures more than") {
				t.Errorf("error = %q, want it to mention the row limit", err.Error())
			}
			if n := queryInt(t, pool, `SELECT count(*) FROM public.items`); n != 0 {
				t.Errorf("items rows = %d, want 0 (rolled back)", n)
			}
			if n := queryInt(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
				t.Errorf("hs_outbox rows = %d, want 0", n)
			}
			if n := queryInt(t, pool, `SELECT count(*) FROM hs_txn`); n != 0 {
				t.Errorf("hs_txn rows = %d, want 0", n)
			}
		})
	}
}

func TestTCAP10_CrossChannelPolicy(t *testing.T) {
	for _, mc := range bothModes {
		t.Run(mc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, testNodeID)
			ctx := context.Background()
			if err := admin.Init(ctx, pool, admin.InitOptions{
				NodeID:       testNodeID,
				NodeGroup:    "store",
				CrossChannel: "reject",
			}); err != nil {
				t.Fatalf("admin.Init cross_channel=reject: %v", err)
			}
			createSyncedTable(t, pool, "public.trading_items", tradingChannel, mc.mode,
				`CREATE TABLE public.trading_items (id int PRIMARY KEY, name text NOT NULL, qty int NOT NULL)`, "id")
			createSyncedTable(t, pool, "public.stocktake_items", stocktakeChannel, mc.mode,
				`CREATE TABLE public.stocktake_items (id int PRIMARY KEY, name text NOT NULL, qty int NOT NULL)`, "id")

			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			mustExecTx(t, tx, itemRow("public.trading_items", "1", "sale", 1))
			_, err = tx.Exec(ctx, itemRow("public.stocktake_items", "1", "count", 2))
			_ = tx.Rollback(ctx)
			if err == nil {
				t.Fatal("cross-channel transaction with reject succeeded, want exception")
			}
			if !strings.Contains(err.Error(), "may not write channels") {
				t.Errorf("error = %q, want cross-channel rejection", err.Error())
			}
			if n := queryInt(t, pool, `SELECT count(*) FROM public.trading_items`); n != 0 {
				t.Errorf("trading_items rows = %d, want 0", n)
			}
			if n := queryInt(t, pool, `SELECT count(*) FROM public.stocktake_items`); n != 0 {
				t.Errorf("stocktake_items rows = %d, want 0", n)
			}
			if n := queryInt(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
				t.Errorf("hs_outbox rows = %d, want 0", n)
			}
			if n := queryInt(t, pool, `SELECT count(*) FROM hs_txn`); n != 0 {
				t.Errorf("hs_txn rows = %d, want 0", n)
			}
		})
	}
}

func TestTCAPFailClosed(t *testing.T) {
	for _, mc := range bothModes {
		t.Run(mc.name, func(t *testing.T) {
			pool := testutil.NewDB(t)
			ctx := context.Background()
			if err := db.Migrate(ctx, pool, "up"); err != nil {
				t.Fatalf("migrate: %v", err)
			}
			createSyncedTable(t, pool, "public.items", tradingChannel, mc.mode, createItemsSQL, "id")

			_, err := pool.Exec(ctx, itemRow("public.items", "1", "apple", 5))
			if err == nil {
				t.Fatal("write before admin init succeeded, want fail-closed exception")
			}
			if !strings.Contains(err.Error(), "hubsync.node_id") {
				t.Errorf("error = %q, want it to mention hubsync.node_id", err.Error())
			}
			if n := queryInt(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
				t.Errorf("hs_outbox rows = %d, want 0", n)
			}
			if n := queryInt(t, pool, `SELECT count(*) FROM hs_txn`); n != 0 {
				t.Errorf("hs_txn rows = %d, want 0", n)
			}
		})
	}
}

func triggerSnapshot(t testing.TB, pool *pgxpool.Pool, schema, table string) []string {
	t.Helper()
	return queryStrings(t, pool, `
		SELECT t.tgname || '|' || t.tgenabled::text || '|' || pg_get_triggerdef(t.oid)
		  FROM pg_trigger t
		  JOIN pg_class c ON c.oid = t.tgrelid
		  JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = $1 AND c.relname = $2 AND NOT t.tgisinternal
		 ORDER BY t.tgname`, schema, table)
}

func captureTriggerNames(t testing.TB, pool *pgxpool.Pool, schema, table string) []string {
	t.Helper()
	return queryStrings(t, pool, `
		SELECT t.tgname
		  FROM pg_trigger t
		  JOIN pg_class c ON c.oid = t.tgrelid
		  JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = $1 AND c.relname = $2 AND NOT t.tgisinternal
		   AND (t.tgname = 'hs_no_truncate' OR t.tgname LIKE 'hs_cap_%')
		 ORDER BY t.tgname`, schema, table)
}

func generatedFunctionNames(table, mode string) []string {
	if mode != "statement" {
		return nil
	}
	schema, name := "public", table
	if s, n, ok := strings.Cut(table, "."); ok {
		schema, name = s, n
	}
	t := capture.Table{Schema: schema, Name: name, Mode: mode}
	return []string{
		capture.FunctionName(t, "ins"),
		capture.FunctionName(t, "upd"),
		capture.FunctionName(t, "del"),
	}
}

func functionSnapshot(t testing.TB, pool *pgxpool.Pool, names []string) []string {
	t.Helper()
	if len(names) == 0 {
		return nil
	}
	return queryStrings(t, pool, `
		SELECT p.proname || '|' || pg_get_functiondef(p.oid)
		  FROM pg_proc p
		 WHERE p.proname = ANY($1)
		 ORDER BY p.proname, pg_get_functiondef(p.oid)`, names)
}

func TestCaptureInstall_Idempotent(t *testing.T) {
	for _, mc := range bothModes {
		t.Run(mc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, testNodeID)
			ctx := context.Background()
			createSyncedTable(t, pool, "public.items", tradingChannel, mc.mode, createItemsSQL, "id")
			inst := admin.NewCaptureInstaller(pool)

			triggers1 := triggerSnapshot(t, pool, "public", "items")
			funcs1 := functionSnapshot(t, pool, generatedFunctionNames("public.items", mc.mode))
			if err := inst.Install(ctx, "public.items"); err != nil {
				t.Fatalf("second Install: %v", err)
			}
			triggers2 := triggerSnapshot(t, pool, "public", "items")
			funcs2 := functionSnapshot(t, pool, generatedFunctionNames("public.items", mc.mode))

			if !reflect.DeepEqual(triggers1, triggers2) {
				t.Errorf("trigger catalog changed on reinstall\nbefore: %v\n after: %v", triggers1, triggers2)
			}
			if !reflect.DeepEqual(funcs1, funcs2) {
				t.Errorf("function catalog changed on reinstall\nbefore: %v\n after: %v", funcs1, funcs2)
			}
			wantTriggers := capture.ExpectedTriggerNames(capture.Table{
				Schema: "public", Name: "items", Mode: mc.mode,
			})
			if got := captureTriggerNames(t, pool, "public", "items"); !reflect.DeepEqual(got, wantTriggers) {
				t.Errorf("installed triggers = %v, want %v", got, wantTriggers)
			}
			drifts, err := inst.Verify(ctx)
			if err != nil {
				t.Fatalf("Verify: %v", err)
			}
			if len(drifts) != 0 {
				t.Errorf("Verify after install = %+v, want no drift", drifts)
			}
		})
	}
}

func TestCaptureVerify_DriftKinds(t *testing.T) {
	dropNoTruncate := func(t *testing.T, pool *pgxpool.Pool) {
		mustExec(t, pool, `DROP TRIGGER hs_no_truncate ON public.items`)
	}
	disableNoTruncate := func(t *testing.T, pool *pgxpool.Pool) {
		mustExec(t, pool, `ALTER TABLE public.items DISABLE TRIGGER hs_no_truncate`)
	}
	mismatchToStatement := func(t *testing.T, pool *pgxpool.Pool) {
		mustExec(t, pool, `UPDATE hs_table SET capture_mode = 'statement' WHERE table_name = 'public.items'`)
	}
	mismatchToRow := func(t *testing.T, pool *pgxpool.Pool) {
		mustExec(t, pool, `UPDATE hs_table SET capture_mode = 'row' WHERE table_name = 'public.items'`)
	}
	pkMismatch := func(t *testing.T, pool *pgxpool.Pool) {
		mustExec(t, pool, `UPDATE hs_table SET pk_cols = ARRAY['name'] WHERE table_name = 'public.items'`)
	}
	dropTable := func(t *testing.T, pool *pgxpool.Pool) {
		mustExec(t, pool, `DROP TABLE public.items CASCADE`)
	}
	addOrphan := func(t *testing.T, pool *pgxpool.Pool) {
		mustExec(t, pool, `CREATE TABLE public.orphan (id int PRIMARY KEY, name text)`)
		mustExec(t, pool, `CREATE TRIGGER hs_cap_row AFTER INSERT ON public.orphan
			FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading', 'id')`)
	}

	tests := []struct {
		name      string
		mode      string
		mutate    func(*testing.T, *pgxpool.Pool)
		wantTable string
		wantKind  string
	}{
		{name: "missing_trigger row", mode: "row", mutate: dropNoTruncate, wantTable: "public.items", wantKind: "missing_trigger"},
		{name: "missing_trigger statement", mode: "statement", mutate: dropNoTruncate, wantTable: "public.items", wantKind: "missing_trigger"},
		{name: "trigger_disabled row", mode: "row", mutate: disableNoTruncate, wantTable: "public.items", wantKind: "trigger_disabled"},
		{name: "trigger_disabled statement", mode: "statement", mutate: disableNoTruncate, wantTable: "public.items", wantKind: "trigger_disabled"},
		{name: "mode_mismatch row table has statement triggers", mode: "row", mutate: mismatchToStatement, wantTable: "public.items", wantKind: "mode_mismatch"},
		{name: "mode_mismatch statement table has row trigger", mode: "statement", mutate: mismatchToRow, wantTable: "public.items", wantKind: "mode_mismatch"},
		{name: "pk_mismatch row", mode: "row", mutate: pkMismatch, wantTable: "public.items", wantKind: "pk_mismatch"},
		{name: "pk_mismatch statement", mode: "statement", mutate: pkMismatch, wantTable: "public.items", wantKind: "pk_mismatch"},
		{name: "missing_table row", mode: "row", mutate: dropTable, wantTable: "public.items", wantKind: "missing_table"},
		{name: "missing_table statement", mode: "statement", mutate: dropTable, wantTable: "public.items", wantKind: "missing_table"},
		{name: "orphan_trigger row", mode: "row", mutate: addOrphan, wantTable: "public.orphan", wantKind: "orphan_trigger"},
		{name: "orphan_trigger statement", mode: "statement", mutate: addOrphan, wantTable: "public.orphan", wantKind: "orphan_trigger"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, testNodeID)
			ctx := context.Background()
			createSyncedTable(t, pool, "public.items", tradingChannel, tc.mode, createItemsSQL, "id")
			inst := admin.NewCaptureInstaller(pool)

			if drifts, err := inst.Verify(ctx); err != nil || len(drifts) != 0 {
				t.Fatalf("Verify before mutation = %+v, %v; want clean", drifts, err)
			}
			tc.mutate(t, pool)
			drifts, err := inst.Verify(ctx)
			if err != nil {
				t.Fatalf("Verify: %v", err)
			}
			found := false
			for _, d := range drifts {
				if d.Table == tc.wantTable && d.Kind == tc.wantKind {
					found = true
				}
			}
			if !found {
				t.Fatalf("Verify = %+v, want table=%s kind=%s", drifts, tc.wantTable, tc.wantKind)
			}
			if !sort.SliceIsSorted(drifts, func(i, j int) bool {
				return driftLess(drifts[i], drifts[j])
			}) {
				t.Errorf("Verify drifts are not deterministically sorted: %+v", drifts)
			}
		})
	}
}

func driftLess(a, b admin.Drift) bool {
	if a.Table != b.Table {
		return a.Table < b.Table
	}
	if a.Kind != b.Kind {
		return a.Kind < b.Kind
	}
	return a.Detail < b.Detail
}

func TestCaptureRemove_DropsTriggersAndFunctions(t *testing.T) {
	for _, mc := range bothModes {
		t.Run(mc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, testNodeID)
			ctx := context.Background()
			createSyncedTable(t, pool, "public.items", tradingChannel, mc.mode, createItemsSQL, "id")
			inst := admin.NewCaptureInstaller(pool)

			if got := captureTriggerNames(t, pool, "public", "items"); len(got) == 0 {
				t.Fatal("no capture triggers installed before Remove")
			}
			funcNames := generatedFunctionNames("public.items", mc.mode)
			if len(funcNames) > 0 && len(functionSnapshot(t, pool, funcNames)) != len(funcNames) {
				t.Fatalf("installed functions = %v, want %d functions",
					functionSnapshot(t, pool, funcNames), len(funcNames))
			}

			if err := inst.Remove(ctx, "public.items"); err != nil {
				t.Fatalf("Remove: %v", err)
			}
			if got := captureTriggerNames(t, pool, "public", "items"); len(got) != 0 {
				t.Errorf("capture triggers left after Remove: %v", got)
			}
			if got := functionSnapshot(t, pool, funcNames); len(got) != 0 {
				t.Errorf("generated functions left after Remove: %v", got)
			}
			if err := inst.Remove(ctx, "public.items"); err != nil {
				t.Errorf("second Remove: %v", err)
			}
		})
	}
}

func TestCaptureInstall_PartitionedRejected(t *testing.T) {
	pool := testutil.NewMigratedDB(t, testNodeID)
	ctx := context.Background()
	ensureChannel(t, pool, tradingChannel)
	mustExec(t, pool, `CREATE TABLE public.parted (id int PRIMARY KEY, name text NOT NULL) PARTITION BY RANGE (id)`)
	mustExec(t, pool, `CREATE TABLE public.parted_p1 PARTITION OF public.parted FOR VALUES FROM (0) TO (100)`)

	registerTable(t, pool, "public.parted", tradingChannel, "row", "id")
	registerTable(t, pool, "public.parted_p1", tradingChannel, "row", "id")
	inst := admin.NewCaptureInstaller(pool)

	cases := []struct {
		table string
		mode  string
	}{
		{table: "public.parted", mode: "row"},
		{table: "public.parted", mode: "statement"},
		{table: "public.parted_p1", mode: "row"},
		{table: "public.parted_p1", mode: "statement"},
	}
	for _, tc := range cases {
		t.Run(tc.table+"/"+tc.mode, func(t *testing.T) {
			mustExec(t, pool, `UPDATE hs_table SET capture_mode = $1 WHERE table_name = $2`, tc.mode, tc.table)
			err := inst.Install(ctx, tc.table)
			if err == nil {
				t.Fatalf("Install(%s) in %s mode succeeded, want partition rejection", tc.table, tc.mode)
			}
			if !strings.Contains(strings.ToLower(err.Error()), "partition") {
				t.Errorf("Install error = %q, want it to mention partition", err.Error())
			}
			schema, table, _ := strings.Cut(tc.table, ".")
			if got := captureTriggerNames(t, pool, schema, table); len(got) != 0 {
				t.Errorf("triggers created on rejected table: %v", got)
			}
			funcNames := generatedFunctionNames(tc.table, tc.mode)
			if got := functionSnapshot(t, pool, funcNames); len(got) != 0 {
				t.Errorf("functions created on rejected table: %v", got)
			}
		})
	}
}

func TestCaptureInstall_PKMismatchRejected(t *testing.T) {
	pool := testutil.NewMigratedDB(t, testNodeID)
	ctx := context.Background()
	ensureChannel(t, pool, tradingChannel)
	mustExec(t, pool, createItemsSQL)
	registerTable(t, pool, "public.items", tradingChannel, "row", "name")
	inst := admin.NewCaptureInstaller(pool)

	for _, mode := range []string{"row", "statement"} {
		t.Run(mode, func(t *testing.T) {
			mustExec(t, pool, `UPDATE hs_table SET capture_mode = $1, pk_cols = ARRAY['name'] WHERE table_name = 'public.items'`, mode)
			err := inst.Install(ctx, "public.items")
			if err == nil {
				t.Fatal("Install with PK mismatch succeeded, want error")
			}
			if !strings.Contains(err.Error(), "primary key") ||
				!strings.Contains(err.Error(), "[name]") ||
				!strings.Contains(err.Error(), "[id]") {
				t.Errorf("Install PK mismatch error = %q, want it to name both [name] and [id]", err.Error())
			}
			if got := captureTriggerNames(t, pool, "public", "items"); len(got) != 0 {
				t.Errorf("triggers created despite PK mismatch: %v", got)
			}
			if got := functionSnapshot(t, pool, generatedFunctionNames("public.items", mode)); len(got) != 0 {
				t.Errorf("functions created despite PK mismatch: %v", got)
			}
		})
	}
}
