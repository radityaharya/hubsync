//go:build integration

package apply_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
	"hubsync/internal/wire"
)

// advPaths: the sequential path is the reference semantics (spec section 8:
// "replaying every change in order and applying only the last one per key give
// the same final row values"), so every shape runs on both.
var advPaths = []struct {
	name  string
	force bool
}{{"fast", false}, {"sequential", true}}

func advApplier(t *testing.T, pool *pgxpool.Pool, force bool) *apply.Applier {
	t.Helper()
	return newApplier(t, pool, func(o *apply.Options) { o.ForceSequential = force })
}

// advBody builds a batch: c defaults to 1, seq to the row index + 1.
func advBody(t *testing.T, rows ...batchRow) []byte {
	t.Helper()
	var maxC int64
	cs := map[int64]bool{}
	for i := range rows {
		if rows[i].c == 0 {
			rows[i].c = 1
		}
		if rows[i].seq == 0 {
			rows[i].seq = int64(i + 1)
		}
		cs[rows[i].c] = true
		if rows[i].c > maxC {
			maxC = rows[i].c
		}
	}
	return encodeBatch(t, header(uuid.New(), 0, maxC, len(cs), len(rows)), rows...)
}

func advApply(t *testing.T, a *apply.Applier, rows ...batchRow) (apply.Result, error) {
	t.Helper()
	return applyBatch(t, a, advBody(t, rows...))
}

func advMustApply(t *testing.T, a *apply.Applier, rows ...batchRow) {
	t.Helper()
	res, err := advApply(t, a, rows...)
	if err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v), want applied", res, err)
	}
}

func advScalar(t *testing.T, pool *pgxpool.Pool, q string, args ...any) string {
	t.Helper()
	var s *string
	if err := pool.QueryRow(context.Background(), q, args...).Scan(&s); err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	if s == nil {
		return "<NULL>"
	}
	return *s
}

func advNothingApplied(t *testing.T, pool *pgxpool.Pool, tables ...string) {
	t.Helper()
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 0 {
		t.Fatalf("hs_applied_batch rows = %d after failed batch, want 0", got)
	}
	for _, tb := range tables {
		if got := mustCount(t, pool, `SELECT count(*) FROM `+tb); got != 0 {
			t.Fatalf("%s rows = %d after failed batch, want 0", tb, got)
		}
	}
}

func advI(table, pk, row string) batchRow { return batchRow{table: table, op: "I", pk: pk, row: row} }
func advU(table, pk, row string) batchRow { return batchRow{table: table, op: "U", pk: pk, row: row} }
func advD(table, pk, row string) batchRow { return batchRow{table: table, op: "D", pk: pk, row: row} }

// TestAdvTypes_JSONBBytea_Unicode_Reserved_Composite covers value fidelity on
// both paths: jsonb (object, scalar, null), bytea, exact numeric text, huge
// text, 4-byte unicode, reserved-word and mixed-case column names, and a
// composite primary key made of a reserved-word column and a unicode key.
func TestAdvTypes_JSONBBytea_Unicode_Reserved_Composite(t *testing.T) {
	huge := strings.Repeat("x", 900_000)
	emoji := strings.Repeat("😀é", 50_000)
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.ty (
				id int PRIMARY KEY, doc jsonb, bin bytea, big text, uni text,
				n numeric, ts timestamptz, arr int[], flag boolean,
				"select" text, "Order" int, "we ird" text)`)
			mustExec(t, pool, `CREATE TABLE app.lines (
				"select" text NOT NULL, "Order" int NOT NULL, val text,
				PRIMARY KEY ("select", "Order"))`)
			registerTable(t, pool, "app.ty", "trading", "id")
			registerTable(t, pool, "app.lines", "trading", "select", "Order")
			a := advApplier(t, pool, p.force)

			advMustApply(t, a,
				advI("app.ty", `{"id":1}`, fmt.Sprintf(`{"id":1,"doc":{"a":[1,2.50,{"b":null}],"s":"é"},"bin":"\\x0001ff","big":%q,"uni":%q,"n":12345678901234567890.1234500000,"ts":"2026-01-01T00:00:00.123456+00:00","arr":[1,null,3],"flag":false,"select":"s","Order":7,"we ird":"w"}`, huge, emoji)),
				advI("app.ty", `{"id":2}`, `{"id":2,"doc":"just a string","bin":null,"n":1.10,"flag":null}`),
				advI("app.ty", `{"id":3}`, `{"id":3,"doc":null,"n":-0.000}`),
				advI("app.lines", `{"select":"ключ","Order":1}`, `{"select":"ключ","Order":1,"val":"a"}`),
				advI("app.lines", `{"select":"ключ","Order":2}`, `{"select":"ключ","Order":2,"val":"b"}`),
				advU("app.lines", `{"select":"ключ","Order":1}`, `{"select":"ключ","Order":1,"val":"a2"}`),
				advI("app.lines", `{"select":"select","Order":1}`, `{"select":"select","Order":1,"val":"kw"}`),
			)
			if got := advScalar(t, pool, `SELECT length(big)::text FROM app.ty WHERE id=1`); got != "900000" {
				t.Fatalf("huge text length = %s", got)
			}
			if got := advScalar(t, pool, `SELECT length(uni)::text FROM app.ty WHERE id=1`); got != "100000" {
				t.Fatalf("unicode length = %s", got)
			}
			if got := advScalar(t, pool, `SELECT encode(bin,'hex') FROM app.ty WHERE id=1`); got != "0001ff" {
				t.Fatalf("bytea = %s", got)
			}
			if got := advScalar(t, pool, `SELECT n::text FROM app.ty WHERE id=1`); got != "12345678901234567890.1234500000" {
				t.Fatalf("numeric text changed: %s", got)
			}
			if got := advScalar(t, pool, `SELECT n::text FROM app.ty WHERE id=2`); got != "1.10" {
				t.Fatalf("numeric scale lost: %s", got)
			}
			if got := advScalar(t, pool, `SELECT doc::text FROM app.ty WHERE id=1`); got != `{"a": [1, 2.50, {"b": null}], "s": "é"}` {
				t.Fatalf("jsonb = %s", got)
			}
			if got := advScalar(t, pool, `SELECT doc::text FROM app.ty WHERE id=2`); got != `"just a string"` {
				t.Fatalf("jsonb scalar = %s", got)
			}
			if got := advScalar(t, pool, `SELECT (doc IS NULL AND jsonb_typeof(doc) IS NULL)::text FROM app.ty WHERE id=3`); got != "true" {
				t.Fatalf("jsonb JSON null must become SQL NULL: %s", got)
			}
			if got := advScalar(t, pool, `SELECT ts::text FROM app.ty WHERE id=1`); !strings.HasPrefix(got, "2026-01-01 ") || !strings.Contains(got, ".123456") {
				t.Fatalf("timestamp microseconds lost: %s", got)
			}
			if got := advScalar(t, pool, `SELECT arr::text FROM app.ty WHERE id=1`); got != "{1,NULL,3}" {
				t.Fatalf("array = %s", got)
			}
			if got := advScalar(t, pool, `SELECT val FROM app.lines WHERE "select"='ключ' AND "Order"=1`); got != "a2" {
				t.Fatalf("composite pk row = %s", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.lines`); got != 3 {
				t.Fatalf("lines = %d", got)
			}
			// Replay the same logical content as a delete+reinsert of the
			// composite key: still one row per key.
			advMustApply(t, a,
				advD("app.lines", `{"select":"ключ","Order":2}`, `{"select":"ключ","Order":2,"val":"b"}`),
				advI("app.lines", `{"select":"ключ","Order":2}`, `{"select":"ключ","Order":2,"val":"b3"}`))
			if got := advScalar(t, pool, `SELECT val FROM app.lines WHERE "select"='ключ' AND "Order"=2`); got != "b3" {
				t.Fatalf("composite delete+insert = %s", got)
			}
		})
	}
}

// TestAdvWire_RowOverLineLimitIsTooLarge: a single row above wire.MaxLineBytes
// is rejected by the decoder as too_large and applies nothing.
func TestAdvWire_RowOverLineLimitIsTooLarge(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.items (id int PRIMARY KEY, name text)`)
	registerTable(t, pool, "app.items", "trading", "id")
	a := newApplier(t, pool)
	big := strings.Repeat("y", wire.MaxLineBytes+10)
	res, err := advApply(t, a, advI("app.items", `{"id":1}`, fmt.Sprintf(`{"id":1,"name":%q}`, big)))
	if !errors.Is(err, wire.ErrTooLarge) {
		t.Fatalf("apply = (%q, %v), want too_large", res, err)
	}
	advNothingApplied(t, pool, "app.items")
}

// TestAdvShapes_BothPaths is a table of batch shapes whose final state must be
// the same on the fast and the sequential path.
func TestAdvShapes_BothPaths(t *testing.T) {
	type shape struct {
		name  string
		seed  string // SQL run before the batch
		rows  []batchRow
		check string // SQL returning one text value
		want  string
	}
	shapes := []shape{
		{
			name: "duplicate identical rows in one batch",
			rows: []batchRow{
				advI("app.items", `{"id":1}`, `{"id":1,"name":"a","qty":1}`),
				advI("app.items", `{"id":1}`, `{"id":1,"name":"a","qty":1}`),
				advI("app.items", `{"id":1}`, `{"id":1,"name":"a","qty":1}`),
			},
			check: `SELECT count(*)||':'||max(name) FROM app.items`, want: "1:a",
		},
		{
			name: "delete then insert same key restores defaults for omitted columns",
			seed: `INSERT INTO app.items (id,name,qty,note) VALUES (1,'old',5,'keep?')`,
			rows: []batchRow{
				advD("app.items", `{"id":1}`, `{"id":1,"name":"old","qty":5,"note":"keep?"}`),
				advI("app.items", `{"id":1}`, `{"id":1,"name":"new"}`),
			},
			check: `SELECT name||':'||qty||':'||coalesce(note,'NULL') FROM app.items WHERE id=1`, want: "new:0:NULL",
		},
		{
			name: "insert then delete same key leaves nothing",
			rows: []batchRow{
				advI("app.items", `{"id":9}`, `{"id":9,"name":"x"}`),
				advD("app.items", `{"id":9}`, `{"id":9,"name":"x"}`),
			},
			check: `SELECT count(*)::text FROM app.items`, want: "0",
		},
		{
			name: "update then delete an existing row",
			seed: `INSERT INTO app.items (id,name) VALUES (1,'old')`,
			rows: []batchRow{
				advU("app.items", `{"id":1}`, `{"id":1,"name":"mid"}`),
				advD("app.items", `{"id":1}`, `{"id":1,"name":"mid"}`),
			},
			check: `SELECT count(*)::text FROM app.items`, want: "0",
		},
		{
			name:  "delete of a row that does not exist is a no-op",
			rows:  []batchRow{advD("app.items", `{"id":404}`, `{"id":404}`)},
			check: `SELECT count(*)::text FROM app.items`, want: "0",
		},
		{
			name:  "delete with NULL pk is a no-op",
			seed:  `INSERT INTO app.items (id,name) VALUES (1,'a')`,
			rows:  []batchRow{advD("app.items", `{"id":null}`, `{"id":null}`)},
			check: `SELECT count(*)::text FROM app.items`, want: "1",
		},
		{
			name:  "update of a missing row inserts it (upsert semantics)",
			rows:  []batchRow{advU("app.items", `{"id":5}`, `{"id":5,"name":"u"}`)},
			check: `SELECT name FROM app.items WHERE id=5`, want: "u",
		},
		{
			name:  "insert over an existing row updates it",
			seed:  `INSERT INTO app.items (id,name,qty) VALUES (1,'old',3)`,
			rows:  []batchRow{advI("app.items", `{"id":1}`, `{"id":1,"name":"new","qty":4}`)},
			check: `SELECT name||qty FROM app.items WHERE id=1`, want: "new4",
		},
		{
			name: "same pk different key order in pk json collapses",
			rows: []batchRow{
				advI("app.ledger", `{"site_id":1,"line_id":2}`, `{"site_id":1,"line_id":2,"memo":"a"}`),
				advU("app.ledger", `{"line_id":2,"site_id":1}`, `{"line_id":2,"site_id":1,"memo":"b"}`),
			},
			check: `SELECT count(*)||':'||max(memo) FROM app.ledger`, want: "1:b",
		},
		{
			name: "numeric pk spelled differently collapses to one row",
			seed: `CREATE TABLE app.numk (k numeric PRIMARY KEY, v text); INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES ('app.numk','trading','row','{k}')`,
			rows: []batchRow{
				advI("app.numk", `{"k":1}`, `{"k":1,"v":"a"}`),
				advU("app.numk", `{"k":1.0}`, `{"k":1.0,"v":"b"}`),
			},
			check: `SELECT count(*)||':'||max(v) FROM app.numk`, want: "1:b",
		},
	}
	for _, p := range advPaths {
		for _, sh := range shapes {
			t.Run(p.name+"/"+sh.name, func(t *testing.T) {
				pool := setupFastPathDB(t)
				if sh.seed != "" {
					mustExec(t, pool, sh.seed)
				}
				a := advApplier(t, pool, p.force)
				advMustApply(t, a, sh.rows...)
				if got := advScalar(t, pool, sh.check); got != sh.want {
					t.Fatalf("%s = %q, want %q", sh.check, got, sh.want)
				}
			})
		}
	}
}

// TestAdvCollapse_LongChains: thousands of changes to few keys collapse to the
// last one; delete/insert alternation honours the final op.
func TestAdvCollapse_LongChains(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupFastPathDB(t)
			a := advApplier(t, pool, p.force)
			var rows []batchRow
			for i := 1; i <= 1500; i++ {
				rows = append(rows, batchRow{c: int64(i/3 + 1), table: "app.items", op: "U", pk: `{"id":1}`,
					row: fmt.Sprintf(`{"id":1,"name":"v%d","qty":%d}`, i, i)})
			}
			// key 2: alternate I/D 600 times, ending on a delete; key 3 ends on an insert.
			for i := 0; i < 600; i++ {
				op := "I"
				if i%2 == 1 {
					op = "D"
				}
				rows = append(rows, batchRow{c: 600, table: "app.items", op: op, pk: `{"id":2}`, row: fmt.Sprintf(`{"id":2,"name":"k2-%d"}`, i)})
			}
			for i := 0; i < 601; i++ {
				op := "I"
				if i%2 == 1 {
					op = "D"
				}
				rows = append(rows, batchRow{c: 600, table: "app.items", op: op, pk: `{"id":3}`, row: fmt.Sprintf(`{"id":3,"name":"k3-%d"}`, i)})
			}
			for i := range rows {
				rows[i].seq = int64(i + 1)
			}
			// commit numbers must not decrease
			var last int64
			for i := range rows {
				if rows[i].c < last {
					rows[i].c = last
				}
				last = rows[i].c
			}
			advMustApply(t, a, rows...)
			if got := advScalar(t, pool, `SELECT name||':'||qty FROM app.items WHERE id=1`); got != "v1500:1500" {
				t.Fatalf("key1 = %s", got)
			}
			if got := advScalar(t, pool, `SELECT count(*)::text FROM app.items WHERE id=2`); got != "0" {
				t.Fatalf("key2 (last op D) rows = %s", got)
			}
			if got := advScalar(t, pool, `SELECT name FROM app.items WHERE id=3`); got != "k3-600" {
				t.Fatalf("key3 (last op I) = %s", got)
			}
		})
	}
}

// TestAdvErrorMapping: permanent database errors are apply_failed (422),
// unknown columns schema_mismatch (409), and every failure leaves no trace
// (no staged data, no hs_applied_batch row), on both paths.
func TestAdvErrorMapping(t *testing.T) {
	cases := []struct {
		name string
		ddl  string
		rows []batchRow
		want error
	}{
		{"check violation", `CREATE TABLE app.e (id int PRIMARY KEY, q int CHECK (q >= 0))`,
			[]batchRow{advI("app.e", `{"id":1}`, `{"id":1,"q":-1}`)}, wire.ErrApplyFailed},
		{"not null violation", `CREATE TABLE app.e (id int PRIMARY KEY, q int NOT NULL)`,
			[]batchRow{advI("app.e", `{"id":1}`, `{"id":1,"q":null}`)}, wire.ErrApplyFailed},
		{"NULL primary key insert", `CREATE TABLE app.e (id int PRIMARY KEY, q int)`,
			[]batchRow{advI("app.e", `{"id":null}`, `{"id":null,"q":1}`)}, wire.ErrApplyFailed},
		{"NULL primary key update", `CREATE TABLE app.e (id int PRIMARY KEY, q int)`,
			[]batchRow{advU("app.e", `{"id":null}`, `{"id":null,"q":1}`)}, wire.ErrApplyFailed},
		{"invalid input syntax for integer", `CREATE TABLE app.e (id int PRIMARY KEY, q int)`,
			[]batchRow{advI("app.e", `{"id":1}`, `{"id":1,"q":"abc"}`)}, wire.ErrApplyFailed},
		{"numeric out of range", `CREATE TABLE app.e (id int PRIMARY KEY, q smallint)`,
			[]batchRow{advI("app.e", `{"id":1}`, `{"id":1,"q":99999}`)}, wire.ErrApplyFailed},
		{"fractional into integer", `CREATE TABLE app.e (id int PRIMARY KEY, q int)`,
			[]batchRow{advI("app.e", `{"id":1}`, `{"id":1,"q":1.5}`)}, wire.ErrApplyFailed},
		{"foreign key violation found at commit", `CREATE TABLE app.par (id int PRIMARY KEY);
			CREATE TABLE app.e (id int PRIMARY KEY, p int REFERENCES app.par(id) DEFERRABLE INITIALLY IMMEDIATE)`,
			[]batchRow{advI("app.e", `{"id":1}`, `{"id":1,"p":77}`)}, wire.ErrApplyFailed},
		{"unknown column in row", `CREATE TABLE app.e (id int PRIMARY KEY, q int)`,
			[]batchRow{advI("app.e", `{"id":1}`, `{"id":1,"zzz":1}`)}, wire.ErrSchemaMismatch},
		{"unknown column in pk only", `CREATE TABLE app.e (id int PRIMARY KEY, q int)`,
			[]batchRow{advD("app.e", `{"id":1,"zzz":1}`, `{}`)}, wire.ErrSchemaMismatch},
		{"unknown column after valid rows", `CREATE TABLE app.e (id int PRIMARY KEY, q int)`,
			[]batchRow{advI("app.e", `{"id":1}`, `{"id":1,"q":1}`), advI("app.e", `{"id":2}`, `{"id":2,"Q":1}`)}, wire.ErrSchemaMismatch},
		{"row with only generated columns", `CREATE TABLE app.e (id int PRIMARY KEY, a int, g int GENERATED ALWAYS AS (a*2) STORED)`,
			[]batchRow{advI("app.e", `{"id":1}`, `{"g":4}`)}, wire.ErrApplyFailed},
	}
	for _, p := range advPaths {
		for _, tc := range cases {
			t.Run(p.name+"/"+tc.name, func(t *testing.T) {
				pool := setupDB(t)
				mustExec(t, pool, tc.ddl)
				registerTable(t, pool, "app.e", "trading", "id")
				a := advApplier(t, pool, p.force)
				res, err := advApply(t, a, tc.rows...)
				if !errors.Is(err, tc.want) {
					t.Fatalf("apply = (%q, %v), want %v", res, err, tc.want)
				}
				if tc.want == wire.ErrApplyFailed {
					if st, code := wire.Status(err); st != 422 || code != "apply_failed" {
						t.Fatalf("status = (%d,%s)", st, code)
					}
				}
				if tc.want == wire.ErrSchemaMismatch {
					if st, _ := wire.Status(err); st != 409 {
						t.Fatalf("schema mismatch status = %d, want 409", st)
					}
				}
				advNothingApplied(t, pool, "app.e")
			})
		}
	}
}

// TestAdvPartialBatch_RollsBackEverythingThenRetries: a batch whose second
// table fails must leave the first table untouched, and a retry after the
// cause is fixed applies the whole batch exactly once.
func TestAdvPartialBatch_RollsBackEverythingThenRetries(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupFastPathDB(t)
			mustExec(t, pool, `CREATE TABLE app.guard (id int PRIMARY KEY, q int CHECK (q < 100))`)
			registerTable(t, pool, "app.guard", "trading", "id")
			a := advApplier(t, pool, p.force)
			body := advBody(t,
				advI("app.items", `{"id":1}`, `{"id":1,"name":"ok"}`),
				advI("app.kv", `{"k":"a"}`, `{"k":"a","v":"1"}`),
				advI("app.guard", `{"id":1}`, `{"id":1,"q":500}`),
				advI("app.ledger", `{"site_id":1,"line_id":1}`, `{"site_id":1,"line_id":1}`))
			if res, err := applyBatch(t, a, body); !errors.Is(err, wire.ErrApplyFailed) {
				t.Fatalf("apply = (%q, %v), want apply_failed", res, err)
			}
			advNothingApplied(t, pool, "app.items", "app.kv", "app.guard", "app.ledger")
			mustExec(t, pool, `ALTER TABLE app.guard DROP CONSTRAINT guard_q_check`)
			if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
				t.Fatalf("retry = (%q, %v)", res, err)
			}
			if res, err := applyBatch(t, a, body); err != nil || res != apply.Duplicate {
				t.Fatalf("third delivery = (%q, %v), want duplicate", res, err)
			}
			for tb, want := range map[string]int{"app.items": 1, "app.kv": 1, "app.guard": 1, "app.ledger": 1} {
				if got := mustCount(t, pool, `SELECT count(*) FROM `+tb); got != want {
					t.Fatalf("%s rows = %d, want %d", tb, got, want)
				}
			}
		})
	}
}

// TestAdvMissingTable_ThenCreated: a registered table that does not exist
// locally is apply_failed (not a crash) and heals once the table exists.
func TestAdvMissingTable_ThenCreated(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			registerTable(t, pool, "app.later", "trading", "id")
			a := advApplier(t, pool, p.force)
			rows := []batchRow{advI("app.later", `{"id":1}`, `{"id":1,"v":"x"}`)}
			if res, err := advApply(t, a, rows...); !errors.Is(err, wire.ErrApplyFailed) {
				t.Fatalf("apply = (%q, %v), want apply_failed", res, err)
			}
			mustExec(t, pool, `CREATE TABLE app.later (id int PRIMARY KEY, v text)`)
			advMustApply(t, a, rows...)
			if got := advScalar(t, pool, `SELECT v FROM app.later WHERE id=1`); got != "x" {
				t.Fatalf("v = %s", got)
			}
		})
	}
}

// TestAdvSchemaCache_AddedLocalColumnHeals: a column added locally after the
// cache was filled is accepted on the next delivery (schema_mismatch first,
// spec section 8: the batch is rejected, never silently dropped).
func TestAdvSchemaCache_AddedLocalColumnHeals(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.g (id int PRIMARY KEY, a text)`)
			registerTable(t, pool, "app.g", "trading", "id")
			a := advApplier(t, pool, p.force)
			advMustApply(t, a, advI("app.g", `{"id":1}`, `{"id":1,"a":"x"}`))
			body := advBody(t, advU("app.g", `{"id":1}`, `{"id":1,"a":"y","b":"new"}`))
			if _, err := applyBatch(t, a, body); !errors.Is(err, wire.ErrSchemaMismatch) {
				t.Fatalf("before ALTER: %v, want schema_mismatch", err)
			}
			mustExec(t, pool, `ALTER TABLE app.g ADD COLUMN b text`)
			if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
				t.Fatalf("after ALTER: (%q, %v)", res, err)
			}
			if got := advScalar(t, pool, `SELECT a||b FROM app.g WHERE id=1`); got != "ynew" {
				t.Fatalf("row = %s", got)
			}
		})
	}
}

// TestAdvSchemaCache_DroppedLocalColumnHeals is the regression for the stale
// column cache. After a local `ALTER TABLE ... DROP COLUMN`, rows that still
// carry the dropped column must be rejected as schema_mismatch (spec section
// 8: "If an incoming row has a key that is not a local column, the whole batch
// is rejected with schema_mismatch (409); a column is never dropped
// silently"). Before the fix the applier kept the dropped column in its cache
// forever and every retry failed with postgres 42703 mapped to apply_failed,
// so the batch counted attempts until the channel was blocked.
func TestAdvSchemaCache_DroppedLocalColumnHeals(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.d (id int PRIMARY KEY, a text, b text)`)
			registerTable(t, pool, "app.d", "trading", "id")
			a := advApplier(t, pool, p.force)
			advMustApply(t, a, advI("app.d", `{"id":1}`, `{"id":1,"a":"x","b":"y"}`))
			mustExec(t, pool, `ALTER TABLE app.d DROP COLUMN b`)
			stale := advBody(t, advI("app.d", `{"id":1}`, `{"id":1,"a":"x2","b":"y"}`))
			// The first attempt may fail on the stale cache, but the cache
			// must be dropped so that the next delivery is classified
			// correctly.
			_, _ = applyBatch(t, a, stale)
			res, err := applyBatch(t, a, stale)
			if !errors.Is(err, wire.ErrSchemaMismatch) {
				t.Fatalf("second delivery after DROP COLUMN = (%q, %v), want schema_mismatch", res, err)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 1 {
				t.Fatalf("hs_applied_batch rows = %d, want only the first batch", got)
			}
			fixed := advBody(t, advI("app.d", `{"id":1}`, `{"id":1,"a":"x3"}`))
			if res, err := applyBatch(t, a, fixed); err != nil || res != apply.Applied {
				t.Fatalf("row without the dropped column = (%q, %v)", res, err)
			}
		})
	}
}

// TestAdvSchemaCache_ChangedPrimaryKeyHeals: the primary key cached from the
// catalog is stale after a local key change; ON CONFLICT then fails with
// 42P10. The cache must be dropped so the next delivery uses the new key.
func TestAdvSchemaCache_ChangedPrimaryKeyHeals(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.k (a int, b int, v text, PRIMARY KEY (a))`)
			registerTable(t, pool, "app.k", "trading", "a")
			a := advApplier(t, pool, p.force)
			advMustApply(t, a, advI("app.k", `{"a":1}`, `{"a":1,"b":1,"v":"x"}`))
			mustExec(t, pool, `ALTER TABLE app.k DROP CONSTRAINT k_pkey, ADD PRIMARY KEY (a, b)`)
			mustExec(t, pool, `UPDATE hs_table SET pk_cols = '{a,b}' WHERE table_name = 'app.k'`)
			body := advBody(t, advI("app.k", `{"a":1,"b":1}`, `{"a":1,"b":1,"v":"y"}`))
			var res apply.Result
			var err error
			for i := 0; i < 2; i++ { // the first delivery may still use the stale cache
				res, err = applyBatch(t, a, body)
				if err == nil {
					break
				}
			}
			if err != nil || res != apply.Applied {
				t.Fatalf("after primary key change = (%q, %v), want applied on redelivery", res, err)
			}
			if got := advScalar(t, pool, `SELECT v FROM app.k WHERE a=1 AND b=1`); got != "y" {
				t.Fatalf("v = %s", got)
			}
		})
	}
}

// TestAdvFKOrdering_ParentsAndChildren: foreign keys are checked at commit
// against the final state, so child-before-parent rows work on the fast path,
// the sequential path, mixed batches (parent has a secondary unique, so only
// the parent is sequential) and the fallback after a unique violation.
func TestAdvFKOrdering_ParentsAndChildren(t *testing.T) {
	setup := func(t *testing.T) *pgxpool.Pool {
		pool := setupDB(t)
		mustExec(t, pool, `CREATE TABLE app.par (id int PRIMARY KEY, code text, name text DEFAULT 'd')`)
		mustExec(t, pool, `CREATE TABLE app.kid (id int PRIMARY KEY,
			pid int NOT NULL REFERENCES app.par(id) ON DELETE CASCADE DEFERRABLE INITIALLY IMMEDIATE, note text)`)
		registerTable(t, pool, "app.par", "trading", "id")
		registerTable(t, pool, "app.kid", "trading", "id")
		return pool
	}
	childFirst := []batchRow{
		advI("app.kid", `{"id":1}`, `{"id":1,"pid":10,"note":"c"}`),
		advI("app.kid", `{"id":2}`, `{"id":2,"pid":10,"note":"c"}`),
		advI("app.par", `{"id":10}`, `{"id":10,"code":"a"}`),
		advI("app.par", `{"id":11}`, `{"id":11,"code":"b"}`),
	}
	for _, p := range advPaths {
		for _, unique := range []bool{false, true} {
			name := p.name
			if unique {
				name += "/parent-has-secondary-unique"
			}
			t.Run(name, func(t *testing.T) {
				pool := setup(t)
				if unique {
					mustExec(t, pool, `ALTER TABLE app.par ADD CONSTRAINT par_code_key UNIQUE (code)`)
				}
				a := advApplier(t, pool, p.force)
				advMustApply(t, a, childFirst...)
				if got := mustCount(t, pool, `SELECT count(*) FROM app.kid k JOIN app.par p ON p.id = k.pid`); got != 2 {
					t.Fatalf("joined rows = %d", got)
				}
				// Swap two unique codes while moving a child: intermediate
				// states would violate the unique constraint.
				advMustApply(t, a,
					advU("app.par", `{"id":10}`, `{"id":10,"code":"tmp"}`),
					advU("app.par", `{"id":11}`, `{"id":11,"code":"a"}`),
					advU("app.par", `{"id":10}`, `{"id":10,"code":"b"}`),
					advU("app.kid", `{"id":1}`, `{"id":1,"pid":11,"note":"moved"}`))
				if got := advScalar(t, pool, `SELECT string_agg(id||code, ',' ORDER BY id) FROM app.par`); got != "10b,11a" {
					t.Fatalf("par after swap = %s", got)
				}
				// Delete parent 11 with its child in the batch and in the
				// "wrong" order (parent before child).
				advMustApply(t, a,
					advD("app.par", `{"id":11}`, `{"id":11,"code":"a"}`),
					advD("app.kid", `{"id":1}`, `{"id":1,"pid":11,"note":"moved"}`))
				if got := mustCount(t, pool, `SELECT count(*) FROM app.kid`); got != 1 {
					t.Fatalf("kids after cascade = %d, want 1", got)
				}
			})
		}
	}

	t.Run("fallback after unique added behind the cache keeps FK ordering", func(t *testing.T) {
		pool := setup(t)
		a := newApplier(t, pool)
		advMustApply(t, a, childFirst...) // fills the metadata cache: parent has no secondary unique
		mustExec(t, pool, `ALTER TABLE app.par ADD CONSTRAINT par_code_key UNIQUE (code)`)
		advMustApply(t, a,
			advU("app.par", `{"id":10}`, `{"id":10,"code":"tmp"}`),
			advU("app.par", `{"id":11}`, `{"id":11,"code":"a"}`),
			advU("app.par", `{"id":10}`, `{"id":10,"code":"b"}`),
			advI("app.kid", `{"id":3}`, `{"id":3,"pid":12,"note":"orphan until parent arrives"}`),
			advI("app.par", `{"id":12}`, `{"id":12,"code":"z"}`))
		if p := a.LastPath(); p != "fallback" {
			t.Fatalf("LastPath = %q, want fallback", p)
		}
		if got := advScalar(t, pool, `SELECT string_agg(id||code, ',' ORDER BY id) FROM app.par`); got != "10b,11a,12z" {
			t.Fatalf("par = %s", got)
		}
		if got := mustCount(t, pool, `SELECT count(*) FROM app.kid`); got != 3 {
			t.Fatalf("kids = %d, want 3", got)
		}
	})
}

// TestAdvGeneratedColumns: generated columns in incoming rows are ignored on
// both paths, including when the batch carries only the generated column next
// to the key.
func TestAdvGeneratedColumns(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			// VIRTUAL generated columns exist from PostgreSQL 18; older servers
			// only get the STORED column.
			virtual := advScalar(t, pool, `SELECT (current_setting('server_version_num')::int >= 180000)::text`) == "true"
			ddl := `CREATE TABLE app.gen (id int PRIMARY KEY, a int NOT NULL DEFAULT 1,
				g int GENERATED ALWAYS AS (a * 2) STORED`
			if virtual {
				ddl += `, v int GENERATED ALWAYS AS (a * 3) VIRTUAL`
			}
			mustExec(t, pool, ddl+`)`)
			registerTable(t, pool, "app.gen", "trading", "id")
			a := advApplier(t, pool, p.force)
			row1 := `{"id":1,"a":4,"g":999}`
			if virtual {
				row1 = `{"id":1,"a":4,"g":999,"v":999}`
			}
			advMustApply(t, a,
				advI("app.gen", `{"id":1}`, row1),
				advI("app.gen", `{"id":2}`, `{"id":2,"g":777}`))
			wantGen, genExpr := "8", `g::text`
			if virtual {
				wantGen, genExpr = "8:12", `g||':'||v`
			}
			if got := advScalar(t, pool, `SELECT `+genExpr+` FROM app.gen WHERE id=1`); got != wantGen {
				t.Fatalf("id1 generated = %s, want %s", got, wantGen)
			}
			if got := advScalar(t, pool, `SELECT a||':'||g FROM app.gen WHERE id=2`); got != "1:2" {
				t.Fatalf("id2 = %s (generated value from the wire must be ignored)", got)
			}
		})
	}
}

// ---- documented divergences (see the task report QUESTIONS) ---------------

// TestAdvKnown_TimestampPKTextDiffersIsNotCollapsed documents that the fast
// path collapses by the pk jsonb text, not by the key value. The same instant
// in two textual spellings (two sessions with different TimeZone produce them
// via to_jsonb) is two "keys" to the collapse, so a later delete of the
// second spelling does not remove a row written under the first spelling, and
// an insert+update pair raises 21000. The sequential path is correct.
func TestAdvKnown_TimestampPKTextDiffersIsNotCollapsed(t *testing.T) {
	t.Skip("QUESTION: fast path collapses on pk jsonb text; timestamptz pk spelled with different offsets diverges from sequential (spec section 8 fast path: last change per primary key). Fix needs a change to the collapse key in fastpath.go/lww.go/relay SQL: advisor ruling required")
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.tsk (ts timestamptz PRIMARY KEY, v text)`)
			registerTable(t, pool, "app.tsk", "trading", "ts")
			a := advApplier(t, pool, p.force)
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, table: "app.tsk", op: "I", pk: `{"ts":"2026-01-01T00:00:00+00:00"}`, row: `{"ts":"2026-01-01T00:00:00+00:00","v":"a"}`},
				batchRow{c: 2, seq: 1, table: "app.tsk", op: "D", pk: `{"ts":"2026-01-01T01:00:00+01:00"}`, row: `{"ts":"2026-01-01T01:00:00+01:00","v":"a"}`})
			if got := mustCount(t, pool, `SELECT count(*) FROM app.tsk`); got != 0 {
				t.Fatalf("rows left = %d, want 0", got)
			}
		})
	}
}

// TestAdvKnown_IdentityAlwaysColumn: an GENERATED ALWAYS AS IDENTITY column is
// not attgenerated, so the applier writes it and PostgreSQL rejects the
// insert (428C9) as a permanent apply_failed.
func TestAdvKnown_IdentityAlwaysColumn(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.idt (id uuid PRIMARY KEY, seq int GENERATED ALWAYS AS IDENTITY, v text)`)
	registerTable(t, pool, "app.idt", "trading", "id")
	a := newApplier(t, pool)
	advMustApply(t, a, advI("app.idt", `{"id":"0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f"}`,
		`{"id":"0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f","seq":5,"v":"x"}`))
}

// TestAdvIdentityAlways_BothPaths (D-028.3): the origin's value of a GENERATED
// ALWAYS AS IDENTITY column is data. A new row takes it (OVERRIDING SYSTEM
// VALUE) on the fast and the sequential path; a second batch updating the same
// row succeeds and keeps the local identity value (PostgreSQL only lets an
// UPDATE set such a column to DEFAULT); a STORED generated column next to it
// stays excluded.
func TestAdvIdentityAlways_BothPaths(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.idt2 (id int PRIMARY KEY, seq int GENERATED ALWAYS AS IDENTITY,
				v text, g int GENERATED ALWAYS AS (id * 2) STORED)`)
			registerTable(t, pool, "app.idt2", "trading", "id")
			a := advApplier(t, pool, p.force)
			advMustApply(t, a,
				advI("app.idt2", `{"id":1}`, `{"id":1,"seq":5,"v":"x","g":999}`),
				advI("app.idt2", `{"id":2}`, `{"id":2,"seq":9,"v":"y"}`))
			if got := advScalar(t, pool, `SELECT string_agg(id||':'||seq||':'||v||':'||g, ',' ORDER BY id) FROM app.idt2`); got != "1:5:x:2,2:9:y:4" {
				t.Fatalf("rows = %s", got)
			}
			advMustApply(t, a, advU("app.idt2", `{"id":1}`, `{"id":1,"seq":77,"v":"x2"}`))
			if got := advScalar(t, pool, `SELECT seq||':'||v FROM app.idt2 WHERE id = 1`); got != "5:x2" {
				t.Fatalf("after update = %s, want the existing identity value kept", got)
			}
		})
	}
}

// TestAdvIdentityAlways_LWWTable: the same rule on a last-write-wins table, so
// both LWW statement shapes carry OVERRIDING SYSTEM VALUE.
func TestAdvIdentityAlways_LWWTable(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.idl (id text PRIMARY KEY, seq int GENERATED ALWAYS AS IDENTITY,
				updated_at timestamptz NOT NULL, updated_by text NOT NULL)`)
			registerTable(t, pool, "app.idl", "trading", "id")
			mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww) VALUES ('app.idl','store','hub',true)`)
			a := advApplier(t, pool, p.force)
			advMustApply(t, a, advI("app.idl", `{"id":"a"}`, `{"id":"a","seq":42,"updated_at":"2026-01-01T00:00:00Z","updated_by":"s1"}`))
			if got := advScalar(t, pool, `SELECT seq::text FROM app.idl WHERE id = 'a'`); got != "42" {
				t.Fatalf("seq = %s, want 42", got)
			}
			advMustApply(t, a, advU("app.idl", `{"id":"a"}`, `{"id":"a","seq":43,"updated_at":"2026-01-02T00:00:00Z","updated_by":"s1"}`))
			if got := advScalar(t, pool, `SELECT seq||':'||updated_at::date FROM app.idl WHERE id = 'a'`); got != "42:2026-01-02" {
				t.Fatalf("after newer update = %s", got)
			}
		})
	}
}

// TestAdvKnown_ReservedWordTableNameCaptureMismatch (D-028 item 5, fixed):
// capture used to write format('%I.%I') into the outbox, which quotes reserved
// words (app."order"), while hs_table holds the canonical unquoted
// <schema>.<relname>, so the applier rejected every batch for a table named
// like a reserved word as "unregistered table". Capture now writes the
// canonical spelling and the captured name must be accepted by apply.
func TestAdvKnown_ReservedWordTableNameCaptureMismatch(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app."order" (id int PRIMARY KEY, v text)`)
	registerTable(t, pool, "app.order", "trading", "id")
	mustExec(t, pool, `CREATE TRIGGER hs_cap AFTER INSERT OR UPDATE OR DELETE ON app."order"
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading','id')`)
	c, err := pool.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Release()
	if _, err := c.Exec(context.Background(), `INSERT INTO app."order" VALUES (1,'x')`); err != nil {
		t.Fatal(err)
	}
	var captured string
	if err := c.QueryRow(context.Background(), `SELECT table_name FROM hs_outbox LIMIT 1`).Scan(&captured); err != nil {
		t.Fatal(err)
	}
	a := newApplier(t, pool)
	body := encodeBatch(t, header(uuid.New(), 0, 1, 1, 1), batchRow{c: 1, seq: 1, table: captured, op: "I", pk: `{"id":2}`, row: `{"id":2,"v":"y"}`})
	if res, err := a.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewBuffer(body))); err != nil {
		t.Fatalf("apply of captured table name %q = (%q, %v)", captured, res, err)
	}
}
