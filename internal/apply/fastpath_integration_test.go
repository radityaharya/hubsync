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
	"math/rand"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

func registerFastPathTables(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	mustExec(t, pool, `CREATE TABLE app.items (
		id int PRIMARY KEY,
		name text NOT NULL DEFAULT 'dflt',
		qty int NOT NULL DEFAULT 0,
		note text
	)`)
	mustExec(t, pool, `CREATE TABLE app.ledger (
		site_id int NOT NULL,
		line_id bigint NOT NULL,
		amount numeric(20,6) NOT NULL DEFAULT 0,
		memo text,
		PRIMARY KEY (site_id, line_id)
	)`)
	mustExec(t, pool, `CREATE TABLE app.kv (
		k text PRIMARY KEY,
		v text NOT NULL DEFAULT ''
	)`)
	registerTable(t, pool, "app.items", "trading", "id")
	registerTable(t, pool, "app.ledger", "trading", "site_id", "line_id")
	registerTable(t, pool, "app.kv", "trading", "k")
}

func setupFastPathDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := setupDB(t)
	registerFastPathTables(t, pool)
	return pool
}

func tableDigest(t *testing.T, pool *pgxpool.Pool, table string, pkCols ...string) (int, string) {
	t.Helper()
	q := fmt.Sprintf(`SELECT count(*), coalesce(md5(string_agg(to_jsonb(t)::text, '|' ORDER BY %s)), '')
		FROM %s t`, strings.Join(pkCols, ", "), table)
	var n int
	var sum string
	if err := pool.QueryRow(context.Background(), q).Scan(&n, &sum); err != nil {
		t.Fatalf("digest %s: %v", table, err)
	}
	return n, sum
}

func counterValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			match := true
			for k, v := range labels {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == v {
						found = true
						break
					}
				}
				if !found {
					match = false
					break
				}
			}
			if match {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

// propPresent picks which optional columns appear in a row object.
func propPresent(rnd *rand.Rand, optCols []string) map[string]bool {
	out := make(map[string]bool, len(optCols))
	for _, c := range optCols {
		if rnd.Intn(2) == 0 {
			out[c] = true
		}
	}
	return out
}

var propOptionalCols = map[string][]string{
	"app.items":  {"name", "qty", "note"},
	"app.ledger": {"amount", "memo"},
	"app.kv":     {"v"},
}

func propRowJSON(rnd *rand.Rand, table string, present map[string]bool) (string, string) {
	var pkParts, rowParts []string
	addPK := func(k, v string) {
		part := `"` + k + `":` + v
		pkParts = append(pkParts, part)
		rowParts = append(rowParts, part)
	}
	switch table {
	case "app.items":
		id := 1 + rnd.Intn(10)
		addPK("id", strconv.Itoa(id))
		if present["name"] {
			rowParts = append(rowParts, fmt.Sprintf(`"name":"n%d"`, rnd.Intn(1000)))
		}
		if present["qty"] {
			rowParts = append(rowParts, fmt.Sprintf(`"qty":%d`, rnd.Intn(100)))
		}
		if present["note"] {
			rowParts = append(rowParts, fmt.Sprintf(`"note":"t%d"`, rnd.Intn(1000)))
		}
	case "app.ledger":
		site := 1 + rnd.Intn(3)
		line := 1 + rnd.Intn(5)
		addPK("site_id", strconv.Itoa(site))
		addPK("line_id", strconv.Itoa(line))
		if present["amount"] {
			rowParts = append(rowParts, fmt.Sprintf(`"amount":%d.%06d`, rnd.Intn(1000), rnd.Intn(1000000)))
		}
		if present["memo"] {
			rowParts = append(rowParts, fmt.Sprintf(`"memo":"m%d"`, rnd.Intn(1000)))
		}
	case "app.kv":
		k := string(rune('a' + rnd.Intn(8)))
		addPK("k", `"`+k+`"`)
		if present["v"] {
			rowParts = append(rowParts, fmt.Sprintf(`"v":"v%d"`, rnd.Intn(1000)))
		}
	default:
		panic("unknown property table " + table)
	}
	return "{" + strings.Join(pkParts, ",") + "}", "{" + strings.Join(rowParts, ",") + "}"
}

func propBatchID(seed int64, idx int) uuid.UUID {
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("apply-prop:%d:%d", seed, idx)))
}

func buildPropBatch(t *testing.T, rnd *rand.Rand, seed int64, idx int) ([]byte, int64) {
	t.Helper()
	tables := []string{"app.items", "app.ledger", "app.kv"}
	commits := 1 + rnd.Intn(3)
	uniform := make(map[string]bool, len(tables))
	masks := make(map[string]map[string]bool, len(tables))
	for _, tbl := range tables {
		uniform[tbl] = rnd.Intn(10) < 8
		masks[tbl] = propPresent(rnd, propOptionalCols[tbl])
	}

	type step struct {
		c   int64
		seq int64
		row batchRow
	}
	var steps []step
	var seq int64
	for c := 1; c <= commits; c++ {
		n := 1 + rnd.Intn(4)
		for j := 0; j < n; j++ {
			seq++
			tbl := tables[rnd.Intn(len(tables))]
			var present map[string]bool
			if uniform[tbl] {
				present = masks[tbl]
			} else {
				present = propPresent(rnd, propOptionalCols[tbl])
			}
			pk, row := propRowJSON(rnd, tbl, present)
			roll := rnd.Intn(100)
			op := "I"
			if roll >= 40 && roll < 80 {
				op = "U"
			} else if roll >= 80 {
				op = "D"
			}
			steps = append(steps, step{c: int64(c), seq: seq, row: batchRow{
				c: int64(c), seq: seq, table: tbl, op: op, pk: pk, row: row,
			}})
		}
	}
	rows := make([]batchRow, len(steps))
	for i, s := range steps {
		rows[i] = s.row
	}
	body := encodeBatch(t,
		header(propBatchID(seed, idx), 0, int64(commits), commits, len(rows)),
		rows...)
	return body, int64(commits)
}

func runPropertySeed(t *testing.T, seed int64, batches int) {
	t.Helper()
	t.Logf("T-APPLY-6 seed=%d batches=%d", seed, batches)
	seqPool := setupFastPathDB(t)
	fastPool := setupFastPathDB(t)
	aSeq := newApplier(t, seqPool, func(o *apply.Options) { o.ForceSequential = true })
	aFast := newApplier(t, fastPool)

	rnd := rand.New(rand.NewSource(seed))
	for i := 0; i < batches; i++ {
		body, _ := buildPropBatch(t, rnd, seed, i)
		res, err := applyBatch(t, aSeq, body)
		if err != nil {
			t.Fatalf("seed %d batch %d sequential: %v", seed, i, err)
		}
		if res != apply.Applied {
			t.Fatalf("seed %d batch %d sequential result = %q", seed, i, res)
		}
		if p := aSeq.LastPath(); p != "sequential" {
			t.Fatalf("seed %d batch %d ForceSequential LastPath = %q, want sequential", seed, i, p)
		}
		res, err = applyBatch(t, aFast, body)
		if err != nil {
			t.Fatalf("seed %d batch %d fast: %v", seed, i, err)
		}
		if res != apply.Applied {
			t.Fatalf("seed %d batch %d fast result = %q", seed, i, res)
		}
		if p := aFast.LastPath(); p != "fast" && p != "sequential" {
			t.Fatalf("seed %d batch %d fast LastPath = %q, want fast or sequential", seed, i, p)
		}
	}

	tables := []struct {
		name   string
		pkCols []string
	}{
		{"app.items", []string{"id"}},
		{"app.ledger", []string{"site_id", "line_id"}},
		{"app.kv", []string{"k"}},
	}
	for _, tbl := range tables {
		sn, ss := tableDigest(t, seqPool, tbl.name, tbl.pkCols...)
		fn, fs := tableDigest(t, fastPool, tbl.name, tbl.pkCols...)
		if sn != fn || ss != fs {
			t.Fatalf("seed %d table %s: sequential=(%d,%s) fast=(%d,%s)", seed, tbl.name, sn, ss, fn, fs)
		}
	}
}

func TestTAPPLY6_FastPathProperty(t *testing.T) {
	runs := 1
	if v := os.Getenv("HS_APPLY_SEEDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			t.Fatalf("HS_APPLY_SEEDS=%q: need a positive integer", v)
		}
		runs = n
	}
	for i := 0; i < runs; i++ {
		seed := int64(20261216 + i)
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			runPropertySeed(t, seed, 200)
		})
	}
}

func TestTAPPLY7_SecondaryUniqueUsesSequential(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.swap (id int PRIMARY KEY, code text NOT NULL UNIQUE)`)
	registerTable(t, pool, "app.swap", "trading", "id")
	a := newApplier(t, pool)

	seedBody := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
		batchRow{c: 1, seq: 1, table: "app.swap", op: "I", pk: `{"id":1}`, row: `{"id":1,"code":"a"}`},
		batchRow{c: 1, seq: 2, table: "app.swap", op: "I", pk: `{"id":2}`, row: `{"id":2,"code":"b"}`})
	if res, err := applyBatch(t, a, seedBody); err != nil || res != apply.Applied {
		t.Fatalf("seed apply = (%q, %v)", res, err)
	}
	if p := a.LastPath(); p != "sequential" {
		t.Fatalf("seed LastPath = %q, want sequential", p)
	}

	// Two rows swap a value under a secondary unique constraint inside one
	// batch, passing through an intermediate value so the row-by-row path
	// succeeds without a deferrable constraint.
	swapBody := encodeBatch(t, header(batchID2, 0, 2, 2, 3),
		batchRow{c: 1, seq: 1, table: "app.swap", op: "U", pk: `{"id":1}`, row: `{"id":1,"code":"tmp"}`},
		batchRow{c: 1, seq: 2, table: "app.swap", op: "U", pk: `{"id":2}`, row: `{"id":2,"code":"a"}`},
		batchRow{c: 2, seq: 1, table: "app.swap", op: "U", pk: `{"id":1}`, row: `{"id":1,"code":"b"}`})
	res, err := applyBatch(t, a, swapBody)
	if err != nil {
		t.Fatalf("swap apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("swap result = %q, want applied", res)
	}
	if p := a.LastPath(); p != "sequential" {
		t.Fatalf("swap LastPath = %q, want sequential", p)
	}
	got := map[int]string{}
	rows, err := pool.Query(context.Background(), `SELECT id, code FROM app.swap ORDER BY id`)
	if err != nil {
		t.Fatalf("select swap: %v", err)
	}
	for rows.Next() {
		var id int
		var code string
		if err := rows.Scan(&id, &code); err != nil {
			rows.Close()
			t.Fatalf("scan swap: %v", err)
		}
		got[id] = code
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatalf("rows swap: %v", err)
	}
	if got[1] != "b" || got[2] != "a" {
		t.Fatalf("swap rows = %v, want {1:b 2:a}", got)
	}
}

func TestTAPPLY7_FallbackWhenUniqueAddedAfterCache(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.late (id int PRIMARY KEY, code text NOT NULL)`)
	registerTable(t, pool, "app.late", "trading", "id")
	reg := prometheus.NewRegistry()
	a := newApplier(t, pool, func(o *apply.Options) { o.Registry = reg })

	seedBody := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
		batchRow{c: 1, seq: 1, table: "app.late", op: "I", pk: `{"id":1}`, row: `{"id":1,"code":"a"}`},
		batchRow{c: 1, seq: 2, table: "app.late", op: "I", pk: `{"id":2}`, row: `{"id":2,"code":"b"}`})
	if res, err := applyBatch(t, a, seedBody); err != nil || res != apply.Applied {
		t.Fatalf("seed apply = (%q, %v)", res, err)
	}
	if p := a.LastPath(); p != "fast" {
		t.Fatalf("seed LastPath = %q, want fast", p)
	}

	// Add a secondary unique constraint after the metadata cache was filled.
	mustExec(t, pool, `ALTER TABLE app.late ADD CONSTRAINT late_code_key UNIQUE (code)`)

	// The fast path collapses the swap to one set-based statement, which hits
	// 23505; the sequential path replays the intermediate value and succeeds.
	swapBody := encodeBatch(t, header(batchID2, 0, 2, 2, 3),
		batchRow{c: 1, seq: 1, table: "app.late", op: "U", pk: `{"id":1}`, row: `{"id":1,"code":"tmp"}`},
		batchRow{c: 1, seq: 2, table: "app.late", op: "U", pk: `{"id":2}`, row: `{"id":2,"code":"a"}`},
		batchRow{c: 2, seq: 1, table: "app.late", op: "U", pk: `{"id":1}`, row: `{"id":1,"code":"b"}`})
	res, err := applyBatch(t, a, swapBody)
	if err != nil {
		t.Fatalf("fallback apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("fallback result = %q, want applied", res)
	}
	if p := a.LastPath(); p != "fallback" {
		t.Fatalf("fallback LastPath = %q, want fallback", p)
	}
	var c1, c2 string
	if err := pool.QueryRow(context.Background(), `SELECT code FROM app.late WHERE id = 1`).Scan(&c1); err != nil {
		t.Fatalf("select id 1: %v", err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT code FROM app.late WHERE id = 2`).Scan(&c2); err != nil {
		t.Fatalf("select id 2: %v", err)
	}
	if c1 != "b" || c2 != "a" {
		t.Fatalf("rows after fallback = (1:%q 2:%q), want (b, a)", c1, c2)
	}
	if got := counterValue(t, reg, "hubsync_apply_path_total", map[string]string{"path": "fallback"}); got != 1 {
		t.Fatalf("hubsync_apply_path_total{path=fallback} = %v, want 1", got)
	}

	// The cache was invalidated, so the next batch is detected as sequential.
	nextBody := encodeBatch(t, header(batchID3, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: "app.late", op: "U", pk: `{"id":1}`, row: `{"id":1,"code":"z"}`})
	if res, err := applyBatch(t, a, nextBody); err != nil || res != apply.Applied {
		t.Fatalf("next apply = (%q, %v)", res, err)
	}
	if p := a.LastPath(); p != "sequential" {
		t.Fatalf("next LastPath = %q, want sequential", p)
	}
	if got := counterValue(t, reg, "hubsync_apply_path_total", map[string]string{"path": "sequential"}); got != 1 {
		t.Fatalf("hubsync_apply_path_total{path=sequential} = %v, want 1", got)
	}
}

func TestApply_FastPathKeyReuse(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.reuse (id int PRIMARY KEY, v text NOT NULL DEFAULT 'd')`)
	registerTable(t, pool, "app.reuse", "trading", "id")
	a := newApplier(t, pool)

	seedBody := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
		batchRow{c: 1, seq: 1, table: "app.reuse", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"old1"}`},
		batchRow{c: 1, seq: 2, table: "app.reuse", op: "I", pk: `{"id":2}`, row: `{"id":2,"v":"old2"}`})
	if res, err := applyBatch(t, a, seedBody); err != nil || res != apply.Applied {
		t.Fatalf("seed apply = (%q, %v)", res, err)
	}
	// id 1: delete then re-insert in the same batch; id 2: update then delete.
	body := encodeBatch(t, header(batchID2, 0, 2, 2, 4),
		batchRow{c: 1, seq: 1, table: "app.reuse", op: "D", pk: `{"id":1}`, row: `{"id":1,"v":"old1"}`},
		batchRow{c: 1, seq: 2, table: "app.reuse", op: "U", pk: `{"id":2}`, row: `{"id":2,"v":"new2"}`},
		batchRow{c: 2, seq: 1, table: "app.reuse", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"new1"}`},
		batchRow{c: 2, seq: 2, table: "app.reuse", op: "D", pk: `{"id":2}`, row: `{"id":2,"v":"new2"}`})
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("reuse apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("reuse result = %q", res)
	}
	if p := a.LastPath(); p != "fast" {
		t.Fatalf("reuse LastPath = %q, want fast", p)
	}
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM app.reuse`).Scan(&n); err != nil {
		t.Fatalf("count reuse: %v", err)
	}
	if n != 1 {
		t.Fatalf("reuse count = %d, want 1", n)
	}
	var v string
	if err := pool.QueryRow(context.Background(), `SELECT v FROM app.reuse WHERE id = 1`).Scan(&v); err != nil {
		t.Fatalf("select reuse: %v", err)
	}
	if v != "new1" {
		t.Fatalf("reuse v = %q, want new1", v)
	}
}

func TestApply_FastPathOmittedColumns(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.omit (
		id int PRIMARY KEY,
		a text NOT NULL DEFAULT 'da',
		b int NOT NULL DEFAULT 7
	)`)
	registerTable(t, pool, "app.omit", "trading", "id")
	a := newApplier(t, pool)

	seedBody := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: "app.omit", op: "I", pk: `{"id":1}`, row: `{"id":1,"a":"x","b":5}`})
	if res, err := applyBatch(t, a, seedBody); err != nil || res != apply.Applied {
		t.Fatalf("seed apply = (%q, %v)", res, err)
	}
	// Same keyset ({id,a}) on every row of the batch: b is omitted from the
	// INSERT and SET lists, so an insert takes the default and an update keeps
	// the existing value.
	body := encodeBatch(t, header(batchID2, 0, 1, 1, 2),
		batchRow{c: 1, seq: 1, table: "app.omit", op: "U", pk: `{"id":1}`, row: `{"id":1,"a":"y"}`},
		batchRow{c: 1, seq: 2, table: "app.omit", op: "I", pk: `{"id":2}`, row: `{"id":2,"a":"z"}`})
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("omit apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("omit result = %q", res)
	}
	if p := a.LastPath(); p != "fast" {
		t.Fatalf("omit LastPath = %q, want fast", p)
	}
	var b1, b2 int
	var a1, a2 string
	if err := pool.QueryRow(context.Background(), `SELECT a, b FROM app.omit WHERE id = 1`).Scan(&a1, &b1); err != nil {
		t.Fatalf("select id 1: %v", err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT a, b FROM app.omit WHERE id = 2`).Scan(&a2, &b2); err != nil {
		t.Fatalf("select id 2: %v", err)
	}
	if a1 != "y" || b1 != 5 {
		t.Fatalf("id 1 = (%q,%d), want (y,5)", a1, b1)
	}
	if a2 != "z" || b2 != 7 {
		t.Fatalf("id 2 = (%q,%d), want (z,7)", a2, b2)
	}
}

func TestApply_KeySetDiffersUsesSequential(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.var (
		id int PRIMARY KEY,
		a text NOT NULL DEFAULT 'da',
		b int NOT NULL DEFAULT 7
	)`)
	registerTable(t, pool, "app.var", "trading", "id")
	a := newApplier(t, pool)

	body := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
		batchRow{c: 1, seq: 1, table: "app.var", op: "I", pk: `{"id":1}`, row: `{"id":1,"a":"x"}`},
		batchRow{c: 1, seq: 2, table: "app.var", op: "I", pk: `{"id":2}`, row: `{"id":2,"a":"y","b":9}`})
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("var apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("var result = %q", res)
	}
	if p := a.LastPath(); p != "sequential" {
		t.Fatalf("var LastPath = %q, want sequential", p)
	}
	var n1, n2 int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM app.var WHERE id = 1 AND a = 'x' AND b = 7`).Scan(&n1); err != nil {
		t.Fatalf("check id 1: %v", err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM app.var WHERE id = 2 AND a = 'y' AND b = 9`).Scan(&n2); err != nil {
		t.Fatalf("check id 2: %v", err)
	}
	if n1 != 1 || n2 != 1 {
		t.Fatalf("rows match = (%d,%d), want (1,1)", n1, n2)
	}
}

func TestApply_MixedBatchFastAndSequentialTables(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.fast (id int PRIMARY KEY, v text NOT NULL DEFAULT '')`)
	mustExec(t, pool, `CREATE TABLE app.slow (id int PRIMARY KEY, code text NOT NULL UNIQUE)`)
	registerTable(t, pool, "app.fast", "trading", "id")
	registerTable(t, pool, "app.slow", "trading", "id")
	a := newApplier(t, pool)

	body := encodeBatch(t, header(batchID1, 0, 1, 1, 3),
		batchRow{c: 1, seq: 1, table: "app.slow", op: "I", pk: `{"id":1}`, row: `{"id":1,"code":"a"}`},
		batchRow{c: 1, seq: 2, table: "app.fast", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"f1"}`},
		batchRow{c: 1, seq: 3, table: "app.fast", op: "U", pk: `{"id":1}`, row: `{"id":1,"v":"f2"}`})
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("mixed apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("mixed result = %q", res)
	}
	// D-028.1: one table needs the sequential path, so the whole batch does.
	if p := a.LastPath(); p != "sequential" {
		t.Fatalf("mixed LastPath = %q, want sequential", p)
	}
	var fv, sc string
	if err := pool.QueryRow(context.Background(), `SELECT v FROM app.fast WHERE id = 1`).Scan(&fv); err != nil {
		t.Fatalf("select fast: %v", err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT code FROM app.slow WHERE id = 1`).Scan(&sc); err != nil {
		t.Fatalf("select slow: %v", err)
	}
	if fv != "f2" || sc != "a" {
		t.Fatalf("mixed rows = (fast:%q slow:%q), want (f2,a)", fv, sc)
	}
}

func setupPerfDB(tb testing.TB) *pgxpool.Pool {
	tb.Helper()
	pool := testutil.NewMigratedDB(tb, "hub")
	if _, err := pool.Exec(context.Background(), `CREATE SCHEMA app`); err != nil {
		tb.Fatalf("create schema: %v", err)
	}
	if _, err := pool.Exec(context.Background(), `INSERT INTO hs_channel (channel) VALUES ('trading')`); err != nil {
		tb.Fatalf("insert channel: %v", err)
	}
	if _, err := pool.Exec(context.Background(), `CREATE TABLE app.perf (id bigint PRIMARY KEY, v text NOT NULL)`); err != nil {
		tb.Fatalf("create perf table: %v", err)
	}
	if _, err := pool.Exec(context.Background(), `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('app.perf', 'trading', 'row', ARRAY['id'])`); err != nil {
		tb.Fatalf("register perf table: %v", err)
	}
	return pool
}

func newPerfApplier(tb testing.TB, pool *pgxpool.Pool, forceSequential bool) *apply.Applier {
	tb.Helper()
	a, err := apply.New(apply.Options{
		Pool:            pool,
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:           clock.Real{},
		ForceSequential: forceSequential,
		Registry:        prometheus.NewRegistry(),
	})
	if err != nil {
		tb.Fatalf("apply.New: %v", err)
	}
	return a
}

func buildPerfBatch(tb testing.TB, id uuid.UUID, n int) []byte {
	tb.Helper()
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	h := header(id, 0, 1, 1, n)
	if err := enc.WriteHeader(&h); err != nil {
		tb.Fatalf("write header: %v", err)
	}
	var pkBuf, rowBuf []byte
	for i := 1; i <= n; i++ {
		idStr := strconv.Itoa(i)
		pkBuf = append(pkBuf[:0], `{"id":`...)
		pkBuf = append(pkBuf, idStr...)
		pkBuf = append(pkBuf, '}')
		rowBuf = append(rowBuf[:0], `{"id":`...)
		rowBuf = append(rowBuf, idStr...)
		rowBuf = append(rowBuf, `,"v":"x"}`...)
		if err := enc.WriteRow(&wire.Row{
			C:      1,
			Seq:    int64(i),
			Origin: testPeer,
			T:      "app.perf",
			Op:     "I",
			PK:     json.RawMessage(pkBuf),
			Row:    json.RawMessage(rowBuf),
		}); err != nil {
			tb.Fatalf("write row %d: %v", i, err)
		}
	}
	if err := enc.Flush(); err != nil {
		tb.Fatalf("flush: %v", err)
	}
	return buf.Bytes()
}

func TestApply_FastPathThroughput(t *testing.T) {
	if testing.Short() {
		t.Skip("throughput test applies 100,000 rows twice")
	}
	const n = 100000
	pool := setupPerfDB(t)
	body := buildPerfBatch(t, batchID1, n)

	aSeq := newPerfApplier(t, pool, true)
	start := time.Now()
	res, err := aSeq.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewReader(body)))
	seqDur := time.Since(start)
	if err != nil {
		t.Fatalf("sequential apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("sequential result = %q", res)
	}
	if p := aSeq.LastPath(); p != "sequential" {
		t.Fatalf("sequential LastPath = %q", p)
	}

	mustExec(t, pool, `TRUNCATE app.perf`)
	mustExec(t, pool, `TRUNCATE hs_applied_batch`)

	aFast := newPerfApplier(t, pool, false)
	start = time.Now()
	res, err = aFast.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewReader(body)))
	fastDur := time.Since(start)
	if err != nil {
		t.Fatalf("fast apply: %v", err)
	}
	if res != apply.Applied {
		t.Fatalf("fast result = %q", res)
	}
	if p := aFast.LastPath(); p != "fast" {
		t.Fatalf("fast LastPath = %q, want fast", p)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.perf`); got != n {
		t.Fatalf("perf count = %d, want %d", got, n)
	}

	seqRate := float64(n) / seqDur.Seconds()
	fastRate := float64(n) / fastDur.Seconds()
	t.Logf("100k rows: sequential %.0f rows/s (%s), fast %.0f rows/s (%s), speedup %.1fx",
		seqRate, seqDur, fastRate, fastDur, fastRate/seqRate)
	if fastRate < 2*seqRate {
		t.Fatalf("fast path %.0f rows/s < 2x sequential %.0f rows/s", fastRate, seqRate)
	}
}

func BenchmarkApply_100kRows(b *testing.B) {
	const n = 100000
	for _, mode := range []struct {
		name  string
		force bool
	}{
		{name: "sequential", force: true},
		{name: "fast", force: false},
	} {
		b.Run(mode.name, func(b *testing.B) {
			pool := setupPerfDB(b)
			body := buildPerfBatch(b, batchID1, n)
			a := newPerfApplier(b, pool, mode.force)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if i > 0 {
					b.StopTimer()
					if _, err := pool.Exec(context.Background(), `TRUNCATE app.perf`); err != nil {
						b.Fatalf("truncate perf: %v", err)
					}
					if _, err := pool.Exec(context.Background(), `TRUNCATE hs_applied_batch`); err != nil {
						b.Fatalf("truncate applied: %v", err)
					}
					b.StartTimer()
				}
				res, err := a.Apply(context.Background(), testPeer, wire.NewDecoder(bytes.NewReader(body)))
				if err != nil {
					b.Fatalf("apply: %v", err)
				}
				if res != apply.Applied {
					b.Fatalf("result = %q", res)
				}
				if mode.force && a.LastPath() != "sequential" {
					b.Fatalf("sequential LastPath = %q", a.LastPath())
				}
				if !mode.force && a.LastPath() != "fast" {
					b.Fatalf("fast LastPath = %q", a.LastPath())
				}
			}
		})
	}
}

func TestApply_EmptyBatchPath(t *testing.T) {
	pool := setupDB(t)
	a := newApplier(t, pool)
	body := encodeBatch(t, header(batchID1, 0, 1, 1, 0))
	res, err := applyBatch(t, a, body)
	if err != nil || res != apply.Applied {
		t.Fatalf("fast empty apply = (%q, %v)", res, err)
	}
	if p := a.LastPath(); p != "fast" {
		t.Fatalf("empty fast LastPath = %q, want fast", p)
	}
	aSeq := newApplier(t, pool, func(o *apply.Options) { o.ForceSequential = true })
	body2 := encodeBatch(t, header(batchID2, 0, 1, 1, 0))
	res, err = applyBatch(t, aSeq, body2)
	if err != nil || res != apply.Applied {
		t.Fatalf("sequential empty apply = (%q, %v)", res, err)
	}
	if p := aSeq.LastPath(); p != "sequential" {
		t.Fatalf("empty sequential LastPath = %q, want sequential", p)
	}
}

func TestApply_SequentialPathValidation(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.seqv (id int PRIMARY KEY, name text)`)
	registerTable(t, pool, "app.seqv", "trading", "id")
	a := newApplier(t, pool, func(o *apply.Options) { o.ForceSequential = true })

	unknownRow := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: "app.seqv", op: "I", pk: `{"id":1}`, row: `{"id":1,"ghost":1}`})
	if _, err := applyBatch(t, a, unknownRow); !errors.Is(err, wire.ErrSchemaMismatch) {
		t.Fatalf("sequential unknown row column error = %v, want schema_mismatch", err)
	}
	unknownPK := encodeBatch(t, header(batchID2, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: "app.seqv", op: "I", pk: `{"ghost":1}`, row: `{"id":1}`})
	if _, err := applyBatch(t, a, unknownPK); !errors.Is(err, wire.ErrSchemaMismatch) {
		t.Fatalf("sequential unknown pk column error = %v, want schema_mismatch", err)
	}
	emptyRow := encodeBatch(t, header(batchID3, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: "app.seqv", op: "I", pk: `{"id":1}`, row: `{}`})
	if _, err := applyBatch(t, a, emptyRow); !errors.Is(err, wire.ErrApplyFailed) {
		t.Fatalf("sequential empty row error = %v, want apply_failed", err)
	}
	unregistered := encodeBatch(t, header(uuid.New(), 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: "app.nope", op: "I", pk: `{"id":1}`, row: `{"id":1}`})
	if _, err := applyBatch(t, a, unregistered); !errors.Is(err, wire.ErrBadBatch) {
		t.Fatalf("sequential unregistered table error = %v, want bad_batch", err)
	}
}
