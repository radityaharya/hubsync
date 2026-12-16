//go:build integration

package apply_test

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
)

// Property (spec section 8, T-APPLY-6): for a change stream that an origin
// database could really have captured, the collapse (set-based) path and the
// sequential path leave two identical databases in the identical final state,
// batch after batch, including batches redelivered after they committed.
//
// The generator runs a small model of the origin database (parents, children
// with ON DELETE CASCADE, a text-keyed table) and emits the rows its capture
// triggers would have written: a parent delete is followed or preceded by the
// cascaded child deletes, a key change is a D plus an I, rows carry the whole
// row (sometimes with a nullable column omitted, as after a column was added
// on one side). A pure random stream would produce sequences no origin could
// have captured (child insert, then parent delete without the cascade row),
// which legitimately differ between the paths.
//
// Seeds: HS_APPLY_PROP_SEED=<n> replays one seed; HS_APPLY_PROP_SEEDS=<k> runs
// k seeds starting at 1 (default 4). The seed is in every failure message.

type propModel struct {
	rnd      *rand.Rand
	parents  map[int]bool
	children map[[2]int]bool
	kv       map[string]bool
	cust     map[string]bool
	// omitCols is drawn once per batch. When set, each parent row of the batch
	// omits its nullable columns with probability 1/2, so the batch often has
	// two key sets for app.par: that table goes sequential while app.kid, app.kv
	// and app.cust would stay fast. Spec D-028.1: such a batch is applied
	// sequentially as a whole (mixed-path batches).
	omitCols bool
}

func newPropModel(seed int64) *propModel {
	return &propModel{
		rnd:      rand.New(rand.NewSource(seed)),
		parents:  map[int]bool{},
		children: map[[2]int]bool{},
		kv:       map[string]bool{},
		cust:     map[string]bool{},
	}
}

func (m *propModel) docJSON() string {
	switch m.rnd.Intn(6) {
	case 0:
		return `null`
	case 1:
		return `"s` + strconv.Itoa(m.rnd.Intn(5)) + `"`
	case 2:
		return `[1,2.50,"é"]`
	case 3:
		return fmt.Sprintf(`{"a":%d,"b":{"c":[true,null]}}`, m.rnd.Intn(100))
	case 4:
		return `{}`
	default:
		return `12345678901234567890.5`
	}
}

func (m *propModel) binJSON() string {
	if m.rnd.Intn(5) == 0 {
		return `null`
	}
	n := m.rnd.Intn(4)
	s := `\\x`
	for i := 0; i < n; i++ {
		s += fmt.Sprintf("%02x", m.rnd.Intn(256))
	}
	return `"` + s + `"`
}

func (m *propModel) parentRow(id int) (pk, row string) {
	pk = fmt.Sprintf(`{"id":%d}`, id)
	row = fmt.Sprintf(`{"id":%d,"name":"p%d","doc":%s,"bin":%s,"amt":%d.%02d}`,
		id, m.rnd.Intn(50), m.docJSON(), m.binJSON(), m.rnd.Intn(1000), m.rnd.Intn(100))
	if m.omitCols && m.rnd.Intn(2) == 0 { // omit nullable columns
		row = fmt.Sprintf(`{"id":%d,"name":"p%d"}`, id, m.rnd.Intn(50))
	}
	return
}

func (m *propModel) childRow(pid, n int) (pk, row string) {
	pk = fmt.Sprintf(`{"pid":%d,"n":%d}`, pid, n)
	row = fmt.Sprintf(`{"pid":%d,"n":%d,"val":"c%d"}`, pid, n, m.rnd.Intn(50))
	return
}

func (m *propModel) kvRow(k string) (pk, row string) {
	pk = fmt.Sprintf(`{"k":%q}`, k)
	row = fmt.Sprintf(`{"k":%q,"v":"v%d"}`, k, m.rnd.Intn(50))
	return
}

// custRow is a last-write-wins row. updated_at is drawn from a small window
// with no ordering, so within one batch the clock regularly steps backwards
// and exact ties on updated_at (decided by updated_by) occur.
func (m *propModel) custRow(id string) (pk, row string) {
	pk = fmt.Sprintf(`{"id":%q}`, id)
	at := time.Date(2026, 1, 1, 0, 0, m.rnd.Intn(12), 0, time.UTC).Format(time.RFC3339)
	by := []string{"a", "b", "B"}[m.rnd.Intn(3)]
	row = fmt.Sprintf(`{"id":%q,"name":"n%d","updated_at":%q,"updated_by":%q}`, id, m.rnd.Intn(50), at, by)
	return
}

func (m *propModel) existingParents() []int {
	var ids []int
	for id := range m.parents {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	return ids
}

func (m *propModel) existingChildren() [][2]int {
	var ks [][2]int
	for k := range m.children {
		ks = append(ks, k)
	}
	sort.Slice(ks, func(i, j int) bool {
		if ks[i][0] != ks[j][0] {
			return ks[i][0] < ks[j][0]
		}
		return ks[i][1] < ks[j][1]
	})
	return ks
}

// txn returns the captured rows of one origin transaction (without c/seq).
func (m *propModel) txn() []batchRow {
	var out []batchRow
	for ops := 1 + m.rnd.Intn(5); ops > 0; ops-- {
		switch m.rnd.Intn(10) {
		case 0, 1: // parent insert (new or resurrected id)
			id := 1 + m.rnd.Intn(6)
			if m.parents[id] {
				continue
			}
			pk, row := m.parentRow(id)
			m.parents[id] = true
			out = append(out, batchRow{table: "app.par", op: "I", pk: pk, row: row})
		case 2: // parent update
			ids := m.existingParents()
			if len(ids) == 0 {
				continue
			}
			pk, row := m.parentRow(ids[m.rnd.Intn(len(ids))])
			out = append(out, batchRow{table: "app.par", op: "U", pk: pk, row: row})
		case 3: // parent delete with cascade rows, either order
			ids := m.existingParents()
			if len(ids) == 0 {
				continue
			}
			id := ids[m.rnd.Intn(len(ids))]
			var kids []batchRow
			for _, k := range m.existingChildren() {
				if k[0] == id {
					pk, row := m.childRow(k[0], k[1])
					kids = append(kids, batchRow{table: "app.kid", op: "D", pk: pk, row: row})
					delete(m.children, k)
				}
			}
			delete(m.parents, id)
			pk, row := m.parentRow(id)
			del := batchRow{table: "app.par", op: "D", pk: pk, row: row}
			if m.rnd.Intn(2) == 0 {
				out = append(append(out, del), kids...)
			} else {
				out = append(append(out, kids...), del)
			}
		case 4, 5: // child insert / update
			ids := m.existingParents()
			if len(ids) == 0 {
				continue
			}
			pid, n := ids[m.rnd.Intn(len(ids))], 1+m.rnd.Intn(4)
			op := "I"
			if m.children[[2]int{pid, n}] {
				op = "U"
			}
			m.children[[2]int{pid, n}] = true
			pk, row := m.childRow(pid, n)
			out = append(out, batchRow{table: "app.kid", op: op, pk: pk, row: row})
		case 6: // child delete
			ks := m.existingChildren()
			if len(ks) == 0 {
				continue
			}
			k := ks[m.rnd.Intn(len(ks))]
			delete(m.children, k)
			pk, row := m.childRow(k[0], k[1])
			out = append(out, batchRow{table: "app.kid", op: "D", pk: pk, row: row})
		case 7: // move a child to another parent: key change is D + I
			ks := m.existingChildren()
			ids := m.existingParents()
			if len(ks) == 0 || len(ids) == 0 {
				continue
			}
			k := ks[m.rnd.Intn(len(ks))]
			npid := ids[m.rnd.Intn(len(ids))]
			nk := [2]int{npid, 1 + m.rnd.Intn(4)}
			if nk == k || m.children[nk] {
				continue
			}
			opk, orow := m.childRow(k[0], k[1])
			delete(m.children, k)
			m.children[nk] = true
			npk, nrow := m.childRow(nk[0], nk[1])
			out = append(out,
				batchRow{table: "app.kid", op: "D", pk: opk, row: orow},
				batchRow{table: "app.kid", op: "I", pk: npk, row: nrow})
		case 8: // last-write-wins upsert (never deleted: LWW tables reject deletes)
			id := string(rune('p' + m.rnd.Intn(4)))
			op := "I"
			if m.cust[id] {
				op = "U"
			}
			m.cust[id] = true
			pk, row := m.custRow(id)
			out = append(out, batchRow{table: "app.cust", op: op, pk: pk, row: row})
		default: // kv insert / update / delete
			k := string(rune('a' + m.rnd.Intn(5)))
			pk, row := m.kvRow(k)
			switch {
			case m.kv[k] && m.rnd.Intn(3) == 0:
				delete(m.kv, k)
				out = append(out, batchRow{table: "app.kv", op: "D", pk: pk, row: row})
			case m.kv[k]:
				out = append(out, batchRow{table: "app.kv", op: "U", pk: pk, row: row})
			default:
				m.kv[k] = true
				out = append(out, batchRow{table: "app.kv", op: "I", pk: pk, row: row})
			}
		}
	}
	return out
}

func setupPropModelDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.par (id int PRIMARY KEY, name text NOT NULL DEFAULT 'dflt',
		doc jsonb, bin bytea, amt numeric(12,2))`)
	mustExec(t, pool, `CREATE TABLE app.kid (pid int NOT NULL
		REFERENCES app.par(id) ON DELETE CASCADE DEFERRABLE INITIALLY IMMEDIATE,
		n int NOT NULL, val text, PRIMARY KEY (pid, n))`)
	mustExec(t, pool, `CREATE TABLE app.kv (k text PRIMARY KEY, v text NOT NULL DEFAULT '')`)
	registerTable(t, pool, "app.par", "trading", "id")
	registerTable(t, pool, "app.kid", "trading", "pid", "n")
	registerTable(t, pool, "app.kv", "trading", "k")
	mustExec(t, pool, `CREATE TABLE app.cust (id text PRIMARY KEY, name text NOT NULL,
		updated_at timestamptz NOT NULL, updated_by text NOT NULL)`)
	registerTable(t, pool, "app.cust", "trading", "id")
	mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
		VALUES ('app.cust', 'store', 'hub', true)`)
	return pool
}

func propSeeds(t *testing.T) []int64 {
	t.Helper()
	if v := os.Getenv("HS_APPLY_PROP_SEED"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			t.Fatalf("HS_APPLY_PROP_SEED=%q: %v", v, err)
		}
		return []int64{n}
	}
	k := 4
	if v := os.Getenv("HS_APPLY_PROP_SEEDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			t.Fatalf("HS_APPLY_PROP_SEEDS=%q: need a positive integer", v)
		}
		k = n
	}
	seeds := make([]int64, k)
	for i := range seeds {
		seeds[i] = int64(i + 1)
	}
	return seeds
}

// propCoverage counts the batches that exercise the D-028 cases, so the
// property cannot pass vacuously.
type propCoverage struct {
	mixed    int // a table has two key sets (sequential) next to tables that would stay fast
	backward int // an LWW key's updated_at goes backwards inside the batch
}

// isMixedPathBatch reports whether app.par has two key sets in the batch
// (rows with and without the nullable "doc" column) and another table is
// staged too: the shape that used to lose rows (D-028.1).
func isMixedPathBatch(rows []batchRow) bool {
	withDoc, withoutDoc, other := false, false, false
	for _, r := range rows {
		switch {
		case r.table == "app.par" && r.op != "D":
			if strings.Contains(r.row, `"doc"`) {
				withDoc = true
			} else {
				withoutDoc = true
			}
		case r.table != "app.par":
			other = true
		}
	}
	return withDoc && withoutDoc && other
}

// hasBackwardClock reports whether some app.cust key has a later (commit, seq)
// row with a smaller updated_at than an earlier one (D-028.2).
func hasBackwardClock(rows []batchRow) bool {
	maxAt := map[string]string{}
	for _, r := range rows {
		if r.table != "app.cust" {
			continue
		}
		var o struct {
			At string `json:"updated_at"`
		}
		if err := json.Unmarshal([]byte(r.row), &o); err != nil {
			continue
		}
		if prev, ok := maxAt[r.pk]; ok && o.At < prev { // RFC3339 UTC strings of equal width sort as times
			return true
		} else if !ok || o.At > prev {
			maxAt[r.pk] = o.At
		}
	}
	return false
}

func TestAdvProp_CollapseEqualsSequentialOnModelStreams(t *testing.T) {
	var cov propCoverage
	seeds := propSeeds(t)
	for _, seed := range seeds {
		t.Run("seed_"+strconv.FormatInt(seed, 10), func(t *testing.T) {
			runModelSeed(t, seed, 60, &cov)
		})
	}
	t.Logf("coverage over %d seeds: mixed-path batches=%d, backward-clock batches=%d", len(seeds), cov.mixed, cov.backward)
	if len(seeds) >= 8 && (cov.mixed == 0 || cov.backward == 0) {
		t.Fatalf("generator never produced a mixed-path batch (%d) or a backward clock (%d): the property is vacuous for D-028", cov.mixed, cov.backward)
	}
}

func runModelSeed(t *testing.T, seed int64, batches int, cov *propCoverage) {
	t.Helper()
	failf := func(format string, args ...any) {
		t.Helper()
		t.Fatalf("seed=%d (replay: HS_APPLY_PROP_SEED=%d): %s", seed, seed, fmt.Sprintf(format, args...))
	}
	t.Logf("model property seed=%d batches=%d", seed, batches)
	fastPool, seqPool := setupPropModelDB(t), setupPropModelDB(t)
	aFast := newApplier(t, fastPool)
	aSeq := newApplier(t, seqPool, func(o *apply.Options) { o.ForceSequential = true })

	m := newPropModel(seed)
	var commit int64
	var sent [][]byte
	paths := map[string]int{}
	for b := 0; b < batches; b++ {
		var rows []batchRow
		m.omitCols = m.rnd.Intn(8) == 0
		from := commit
		for txns := 1 + m.rnd.Intn(6); txns > 0; txns-- {
			commit++
			for i, r := range m.txn() {
				r.c, r.seq = commit, int64(i+1)
				rows = append(rows, r)
			}
		}
		if len(rows) == 0 {
			b-- // the wire format requires txn_count >= 1: draw again
			continue
		}
		to := commit
		txnCount := 0
		seen := map[int64]bool{}
		for _, r := range rows {
			if !seen[r.c] {
				seen[r.c] = true
				txnCount++
			}
		}
		body := encodeBatch(t, header(uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("prop:%d:%d", seed, b))), from, to, txnCount, len(rows)), rows...)
		sent = append(sent, body)
		var pre string
		if os.Getenv("HS_APPLY_PROP_EVERY") != "" {
			for _, tb := range []string{"app.par", "app.kid"} {
				pre += tb + ": " + advScalar(t, fastPool, `SELECT coalesce(string_agg(to_jsonb(t)::text, ' | '), '') FROM `+tb+` t`) + "\n"
			}
		}

		for _, tc := range []struct {
			name string
			a    *apply.Applier
		}{{"fast", aFast}, {"sequential", aSeq}} {
			res, err := applyBatch(t, tc.a, body)
			if err != nil || res != apply.Applied {
				failf("batch %d on %s path = (%q, %v)", b, tc.name, res, err)
			}
		}
		paths[aFast.LastPath()]++
		if isMixedPathBatch(rows) {
			cov.mixed++
		}
		if hasBackwardClock(rows) {
			cov.backward++
		}

		// Redeliver an old batch to both: both must answer duplicate and
		// change nothing.
		if m.rnd.Intn(4) == 0 {
			old := sent[m.rnd.Intn(len(sent))]
			for _, a := range []*apply.Applier{aFast, aSeq} {
				if res, err := applyBatch(t, a, old); err != nil || res != apply.Duplicate {
					failf("redelivery after batch %d = (%q, %v), want duplicate", b, res, err)
				}
			}
		}

		if b%10 == 9 || b == batches-1 || os.Getenv("HS_APPLY_PROP_EVERY") != "" {
			for _, tb := range []struct {
				name string
				pk   []string
			}{{"app.par", []string{"id"}}, {"app.kid", []string{"pid", "n"}}, {"app.kv", []string{"k"}}, {"app.cust", []string{"id"}}} {
				fn, fd := tableDigest(t, fastPool, tb.name, tb.pk...)
				sn, sd := tableDigest(t, seqPool, tb.name, tb.pk...)
				if fn != sn || fd != sd {
					t.Logf("pre-state of batch %d:\n%s", b, pre)
					for _, r := range rows {
						t.Logf("batch %d row: c=%d seq=%d %s %s pk=%s row=%s", b, r.c, r.seq, r.table, r.op, r.pk, r.row)
					}
					for name, pl := range map[string]*pgxpool.Pool{"fast": fastPool, "seq": seqPool} {
						t.Logf("%s %s: %s", name, tb.name, advScalar(t, pl, `SELECT coalesce(string_agg(to_jsonb(t)::text, ' | '), '') FROM `+tb.name+` t`))
					}
					failf("after batch %d table %s: fast=(%d,%s) sequential=(%d,%s)", b, tb.name, fn, fd, sn, sd)
				}
			}
			if fa, sa := mustCount(t, fastPool, `SELECT count(*) FROM hs_applied_batch`), mustCount(t, seqPool, `SELECT count(*) FROM hs_applied_batch`); fa != sa {
				failf("hs_applied_batch fast=%d sequential=%d", fa, sa)
			}
		}
	}
	t.Logf("seed=%d fast-path LastPath histogram: %v", seed, paths)
	if paths["fast"] == 0 {
		failf("the collapse path was never taken (paths %v): the property would be vacuous", paths)
	}
}
