//go:build integration

package apply_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/apply"
	"hubsync/internal/wire"
)

const lwwTable = "app.customer"

func setupLWWDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.customer (
		customer_id text PRIMARY KEY,
		name text NOT NULL,
		note text,
		updated_at timestamptz NOT NULL,
		updated_by text NOT NULL,
		deleted_at timestamptz
	)`)
	registerTable(t, pool, lwwTable, "trading", "customer_id")
	mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
		VALUES ($1, 'store', 'hub', true)`, lwwTable)
	return pool
}

func seedLWWRow(t *testing.T, pool *pgxpool.Pool, id, name, updatedAt, updatedBy string) {
	t.Helper()
	mustExec(t, pool, `INSERT INTO app.customer (customer_id, name, note, updated_at, updated_by)
		VALUES ($1, $2, 'seed note', $3::timestamptz, $4)`, id, name, updatedAt, updatedBy)
}

type lwwRowState struct {
	name      string
	note      *string
	updatedAt time.Time
	updatedBy string
	deletedAt *time.Time
}

func getLWWRow(t *testing.T, pool *pgxpool.Pool, id string) lwwRowState {
	t.Helper()
	var s lwwRowState
	if err := pool.QueryRow(context.Background(), `SELECT name, note, updated_at, updated_by, deleted_at
		FROM app.customer WHERE customer_id = $1`, id).Scan(&s.name, &s.note, &s.updatedAt, &s.updatedBy, &s.deletedAt); err != nil {
		t.Fatalf("select lww row %s: %v", id, err)
	}
	return s
}

type lwwConflict struct {
	tableName  string
	pk         string
	origin     string
	decision   string
	incomingAt time.Time
	incomingBy string
	localAt    time.Time
	localBy    string
}

func lwwConflicts(t *testing.T, pool *pgxpool.Pool) []lwwConflict {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT table_name, pk::text, origin, decision,
		       (incoming->>'updated_at')::timestamptz, incoming->>'updated_by',
		       (local_row->>'updated_at')::timestamptz, local_row->>'updated_by'
		  FROM hs_conflict_log
		 ORDER BY id`)
	if err != nil {
		t.Fatalf("select hs_conflict_log: %v", err)
	}
	defer rows.Close()
	var out []lwwConflict
	for rows.Next() {
		var c lwwConflict
		if err := rows.Scan(&c.tableName, &c.pk, &c.origin, &c.decision,
			&c.incomingAt, &c.incomingBy, &c.localAt, &c.localBy); err != nil {
			t.Fatalf("scan hs_conflict_log: %v", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows hs_conflict_log: %v", err)
	}
	return out
}

func ruleDecision(incomingAt time.Time, incomingBy string, localAt time.Time, localBy string) string {
	if incomingAt.After(localAt) {
		return "incoming_won"
	}
	if incomingAt.Before(localAt) {
		return "local_won"
	}
	if incomingBy > localBy {
		return "incoming_won"
	}
	return "local_won"
}

func lwwRowJSON(id, name, updatedAt, updatedBy string) string {
	return fmt.Sprintf(`{"customer_id":%q,"name":%q,"note":"n","updated_at":%q,"updated_by":%q,"deleted_at":null}`,
		id, name, updatedAt, updatedBy)
}

func lwwPKJSON(id string) string {
	return fmt.Sprintf(`{"customer_id":%q}`, id)
}

func TestTLWW1_ConvergesAcrossOrders(t *testing.T) {
	pool1 := setupLWWDB(t)
	pool2 := setupLWWDB(t)

	bodyA := encodeBatch(t, header(uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4f01"), 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, origin: "storeA", table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
			row: lwwRowJSON("c1", "from A", "2026-01-01T00:00:01Z", "a")})
	bodyB := encodeBatch(t, header(uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4f02"), 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, origin: "storeB", table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
			row: lwwRowJSON("c1", "from B", "2026-01-01T00:00:02Z", "b")})

	a1 := newApplier(t, pool1)
	a2 := newApplier(t, pool2)
	for _, body := range [][]byte{bodyA, bodyB} {
		if res, err := applyBatch(t, a1, body); err != nil || res != apply.Applied {
			t.Fatalf("pool1 apply = (%q, %v)", res, err)
		}
	}
	for _, body := range [][]byte{bodyB, bodyA} {
		if res, err := applyBatch(t, a2, body); err != nil || res != apply.Applied {
			t.Fatalf("pool2 apply = (%q, %v)", res, err)
		}
	}

	n1, d1 := tableDigest(t, pool1, lwwTable, "customer_id")
	n2, d2 := tableDigest(t, pool2, lwwTable, "customer_id")
	if n1 != n2 || d1 != d2 {
		t.Fatalf("tables diverged: pool1=(%d,%s) pool2=(%d,%s)", n1, d1, n2, d2)
	}
	row := getLWWRow(t, pool1, "c1")
	if row.name != "from B" || row.updatedBy != "b" {
		t.Fatalf("winner = (%q, %q), want (from B, b)", row.name, row.updatedBy)
	}

	loserLogged := false
	for _, pool := range []*pgxpool.Pool{pool1, pool2} {
		conflicts := lwwConflicts(t, pool)
		if len(conflicts) == 0 {
			t.Fatal("expected at least one conflict log row")
		}
		for _, c := range conflicts {
			want := ruleDecision(c.incomingAt, c.incomingBy, c.localAt, c.localBy)
			if c.decision != want {
				t.Fatalf("conflict log decision = %q, want %q (incoming %s/%s local %s/%s)",
					c.decision, want, c.incomingAt, c.incomingBy, c.localAt, c.localBy)
			}
			if c.incomingBy == "a" || c.localBy == "a" {
				loserLogged = true
			}
		}
	}
	if !loserLogged {
		t.Fatal("loser (updated_by a) not recorded in any conflict log")
	}
}

func TestLWW_NewerLocalKeepsLocal(t *testing.T) {
	pool := setupLWWDB(t)
	seedLWWRow(t, pool, "c1", "local", "2026-01-02T00:00:00Z", "b")
	reg := prometheus.NewRegistry()
	a := newApplier(t, pool, func(o *apply.Options) { o.Registry = reg })

	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
			row: lwwRowJSON("c1", "incoming", "2026-01-01T00:00:00Z", "z")})
	if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v)", res, err)
	}
	row := getLWWRow(t, pool, "c1")
	if row.name != "local" || row.updatedBy != "b" {
		t.Fatalf("row = (%q, %q), want local kept (local, b)", row.name, row.updatedBy)
	}
	conflicts := lwwConflicts(t, pool)
	if len(conflicts) != 1 || conflicts[0].decision != "local_won" {
		t.Fatalf("conflicts = %+v, want one local_won", conflicts)
	}
	if got := counterValue(t, reg, "hubsync_conflicts_total",
		map[string]string{"table": lwwTable, "decision": "local_won"}); got != 1 {
		t.Fatalf("hubsync_conflicts_total local_won = %v, want 1", got)
	}
}

func TestLWW_OlderLocalIsReplaced(t *testing.T) {
	pool := setupLWWDB(t)
	seedLWWRow(t, pool, "c1", "local", "2026-01-01T00:00:00Z", "z")
	reg := prometheus.NewRegistry()
	a := newApplier(t, pool, func(o *apply.Options) { o.Registry = reg })

	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
			row: lwwRowJSON("c1", "incoming", "2026-01-02T00:00:00Z", "a")})
	if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v)", res, err)
	}
	row := getLWWRow(t, pool, "c1")
	if row.name != "incoming" || row.updatedBy != "a" {
		t.Fatalf("row = (%q, %q), want incoming (incoming, a)", row.name, row.updatedBy)
	}
	conflicts := lwwConflicts(t, pool)
	if len(conflicts) != 1 || conflicts[0].decision != "incoming_won" {
		t.Fatalf("conflicts = %+v, want one incoming_won", conflicts)
	}
	if got := counterValue(t, reg, "hubsync_conflicts_total",
		map[string]string{"table": lwwTable, "decision": "incoming_won"}); got != 1 {
		t.Fatalf("hubsync_conflicts_total incoming_won = %v, want 1", got)
	}
}

func TestLWW_TieBreaksOnUpdatedBy(t *testing.T) {
	cases := []struct {
		name         string
		localBy      string
		incomingBy   string
		wantName     string
		wantBy       string
		wantDecision string
	}{
		{
			name:         "uppercase B loses to lowercase a in C collation",
			localBy:      "a",
			incomingBy:   "B",
			wantName:     "local",
			wantBy:       "a",
			wantDecision: "local_won",
		},
		{
			name:         "lowercase a beats uppercase B in C collation",
			localBy:      "B",
			incomingBy:   "a",
			wantName:     "incoming",
			wantBy:       "a",
			wantDecision: "incoming_won",
		},
		{
			name:         "equal both fields with different content keeps local and logs",
			localBy:      "x",
			incomingBy:   "x",
			wantName:     "local",
			wantBy:       "x",
			wantDecision: "local_won",
		},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := setupLWWDB(t)
			seedLWWRow(t, pool, "c1", "local", "2026-01-01T00:00:00Z", tc.localBy)
			a := newApplier(t, pool)
			body := encodeBatch(t, header(uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("lww-tie-%d", i))), 0, 1, 1, 1),
				batchRow{c: 1, seq: 1, table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
					row: lwwRowJSON("c1", "incoming", "2026-01-01T00:00:00Z", tc.incomingBy)})
			if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
				t.Fatalf("apply = (%q, %v)", res, err)
			}
			row := getLWWRow(t, pool, "c1")
			if row.name != tc.wantName || row.updatedBy != tc.wantBy {
				t.Fatalf("row = (%q, %q), want (%q, %q)", row.name, row.updatedBy, tc.wantName, tc.wantBy)
			}
			conflicts := lwwConflicts(t, pool)
			if len(conflicts) != 1 || conflicts[0].decision != tc.wantDecision {
				t.Fatalf("conflicts = %+v, want one %s", conflicts, tc.wantDecision)
			}
		})
	}
}

func TestLWW_NoLocalRowNotLogged(t *testing.T) {
	pool := setupLWWDB(t)
	a := newApplier(t, pool)
	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: lwwTable, op: "I", pk: lwwPKJSON("c1"),
			row: lwwRowJSON("c1", "incoming", "2026-01-01T00:00:00Z", "a")})
	if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v)", res, err)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.customer WHERE customer_id = 'c1'`); got != 1 {
		t.Fatalf("customer count = %d, want 1", got)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_conflict_log`); got != 0 {
		t.Fatalf("hs_conflict_log rows = %d, want 0", got)
	}
}

func TestLWW_IdenticalRowNotLogged(t *testing.T) {
	pool := setupLWWDB(t)
	seedLWWRow(t, pool, "c1", "same", "2026-01-01T00:00:00Z", "a")
	a := newApplier(t, pool)
	// Use the same content as the seeded row (note is also "seed note").
	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
			row: `{"customer_id":"c1","name":"same","note":"seed note","updated_at":"2026-01-01T00:00:00Z","updated_by":"a","deleted_at":null}`})
	if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v)", res, err)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_conflict_log`); got != 0 {
		t.Fatalf("hs_conflict_log rows = %d, want 0", got)
	}
	row := getLWWRow(t, pool, "c1")
	if row.name != "same" {
		t.Fatalf("name = %q, want same", row.name)
	}
}

func TestLWW_DeleteFailsBatchAsApplyFailed(t *testing.T) {
	for _, forceSeq := range []bool{false, true} {
		name := "fast"
		if forceSeq {
			name = "sequential"
		}
		t.Run(name, func(t *testing.T) {
			pool := setupLWWDB(t)
			seedLWWRow(t, pool, "c1", "local", "2026-01-01T00:00:00Z", "a")
			a := newApplier(t, pool, func(o *apply.Options) { o.ForceSequential = forceSeq })

			const secret = "secret_row_value_delete_987"
			body := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
				batchRow{c: 1, seq: 1, table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
					row: lwwRowJSON("c1", "newer", "2026-01-02T00:00:00Z", "b")},
				batchRow{c: 1, seq: 2, table: lwwTable, op: "D", pk: lwwPKJSON("c1"),
					row: fmt.Sprintf(`{"customer_id":"c1","name":%q,"note":"n","updated_at":"2026-01-02T00:00:00Z","updated_by":"b","deleted_at":null}`, secret)})
			res, err := applyBatch(t, a, body)
			if !errors.Is(err, wire.ErrApplyFailed) {
				t.Fatalf("apply error = %v (result %q), want apply_failed", err, res)
			}
			status, code := wire.Status(err)
			if status != 422 || code != "apply_failed" {
				t.Fatalf("wire.Status = (%d, %q), want (422, apply_failed)", status, code)
			}
			if !strings.Contains(err.Error(), lwwTable) {
				t.Fatalf("error %q does not name table %s", err, lwwTable)
			}
			if !strings.Contains(err.Error(), "c1") {
				t.Fatalf("error %q does not name pk c1", err)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("apply error leaked row contents: %q", err)
			}
			row := getLWWRow(t, pool, "c1")
			if row.name != "local" || row.updatedBy != "a" {
				t.Fatalf("row changed on failed batch: (%q, %q)", row.name, row.updatedBy)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_conflict_log`); got != 0 {
				t.Fatalf("hs_conflict_log rows = %d, want 0", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 0 {
				t.Fatalf("hs_applied_batch rows = %d, want 0", got)
			}
		})
	}
}

func TestLWW_MissingColumnsFails(t *testing.T) {
	cases := []struct {
		name       string
		localDDL   string
		row        string
		wantColumn string
		forceSeq   bool
	}{
		{
			name: "local table missing updated_at",
			localDDL: `CREATE TABLE app.customer (
				customer_id text PRIMARY KEY, name text NOT NULL, updated_by text NOT NULL)`,
			row:        lwwRowJSON("c1", "x", "2026-01-01T00:00:00Z", "a"),
			wantColumn: "updated_at",
		},
		{
			name: "local table missing updated_by",
			localDDL: `CREATE TABLE app.customer (
				customer_id text PRIMARY KEY, name text NOT NULL, updated_at timestamptz NOT NULL)`,
			row:        lwwRowJSON("c1", "x", "2026-01-01T00:00:00Z", "a"),
			wantColumn: "updated_by",
		},
		{
			name: "incoming row missing updated_at fast",
			localDDL: `CREATE TABLE app.customer (
				customer_id text PRIMARY KEY, name text NOT NULL, updated_at timestamptz NOT NULL, updated_by text NOT NULL)`,
			row:        `{"customer_id":"c1","name":"x","updated_by":"a"}`,
			wantColumn: "updated_at",
		},
		{
			name: "incoming row missing updated_by fast",
			localDDL: `CREATE TABLE app.customer (
				customer_id text PRIMARY KEY, name text NOT NULL, updated_at timestamptz NOT NULL, updated_by text NOT NULL)`,
			row:        `{"customer_id":"c1","name":"x","updated_at":"2026-01-01T00:00:00Z"}`,
			wantColumn: "updated_by",
		},
		{
			name: "incoming row missing updated_by sequential",
			localDDL: `CREATE TABLE app.customer (
				customer_id text PRIMARY KEY, name text NOT NULL, updated_at timestamptz NOT NULL, updated_by text NOT NULL)`,
			row:        `{"customer_id":"c1","name":"x","updated_at":"2026-01-01T00:00:00Z"}`,
			wantColumn: "updated_by",
			forceSeq:   true,
		},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, tc.localDDL)
			registerTable(t, pool, lwwTable, "trading", "customer_id")
			mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
				VALUES ($1, 'store', 'hub', true)`, lwwTable)
			a := newApplier(t, pool, func(o *apply.Options) { o.ForceSequential = tc.forceSeq })

			body := encodeBatch(t, header(uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("lww-missing-%d", i))), 0, 1, 1, 1),
				batchRow{c: 1, seq: 1, table: lwwTable, op: "I", pk: lwwPKJSON("c1"), row: tc.row})
			res, err := applyBatch(t, a, body)
			if !errors.Is(err, wire.ErrApplyFailed) {
				t.Fatalf("apply error = %v (result %q), want apply_failed", err, res)
			}
			if !strings.Contains(err.Error(), lwwTable) || !strings.Contains(err.Error(), tc.wantColumn) {
				t.Fatalf("error %q must name table %s and column %s", err, lwwTable, tc.wantColumn)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_applied_batch`); got != 0 {
				t.Fatalf("hs_applied_batch rows = %d, want 0", got)
			}
		})
	}
}

func TestLWW_FastAndSequentialPathsAgree(t *testing.T) {
	fastPool := setupLWWDB(t)
	seqPool := setupLWWDB(t)
	for _, id := range []string{"c0", "c1", "c2"} {
		seedLWWRow(t, fastPool, id, "seed", "2026-01-01T00:00:00Z", "seed")
		seedLWWRow(t, seqPool, id, "seed", "2026-01-01T00:00:00Z", "seed")
	}
	aFast := newApplier(t, fastPool)
	aSeq := newApplier(t, seqPool, func(o *apply.Options) { o.ForceSequential = true })

	rnd := rand.New(rand.NewSource(20261216))
	updatedBys := []string{"A", "B", "a", "b", "z", "é"}
	origins := []string{"storeA", "storeB"}
	for i := 0; i < 100; i++ {
		n := 1 + rnd.Intn(6)
		keys := rnd.Perm(12)[:n]
		rows := make([]batchRow, 0, n)
		for j, k := range keys {
			id := fmt.Sprintf("c%d", k)
			updatedAt := fmt.Sprintf("2026-01-01T00:00:%02dZ", rnd.Intn(4))
			updatedBy := updatedBys[rnd.Intn(len(updatedBys))]
			origin := origins[rnd.Intn(len(origins))]
			op := "I"
			if rnd.Intn(2) == 0 {
				op = "U"
			}
			rows = append(rows, batchRow{
				c:      1,
				seq:    int64(j + 1),
				origin: origin,
				table:  lwwTable,
				op:     op,
				pk:     lwwPKJSON(id),
				row:    lwwRowJSON(id, fmt.Sprintf("n%d", rnd.Intn(50)), updatedAt, updatedBy),
			})
		}
		body := encodeBatch(t,
			header(uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("lww-prop:%d", i))), 0, 1, 1, len(rows)),
			rows...)
		if res, err := applyBatch(t, aFast, body); err != nil || res != apply.Applied {
			t.Fatalf("batch %d fast apply = (%q, %v)", i, res, err)
		}
		if res, err := applyBatch(t, aSeq, body); err != nil || res != apply.Applied {
			t.Fatalf("batch %d sequential apply = (%q, %v)", i, res, err)
		}
	}
	if p := aFast.LastPath(); p != "fast" {
		t.Fatalf("fast LastPath = %q, want fast", p)
	}
	if p := aSeq.LastPath(); p != "sequential" {
		t.Fatalf("sequential LastPath = %q, want sequential", p)
	}

	fn, fd := tableDigest(t, fastPool, lwwTable, "customer_id")
	sn, sd := tableDigest(t, seqPool, lwwTable, "customer_id")
	if fn != sn || fd != sd {
		t.Fatalf("tables differ: fast=(%d,%s) sequential=(%d,%s)", fn, fd, sn, sd)
	}

	logDecisions := func(pool *pgxpool.Pool) []string {
		rows, err := pool.Query(context.Background(), `SELECT pk::text, decision FROM hs_conflict_log ORDER BY pk::text, id`)
		if err != nil {
			t.Fatalf("select conflict log: %v", err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var pk, decision string
			if err := rows.Scan(&pk, &decision); err != nil {
				t.Fatalf("scan conflict log: %v", err)
			}
			out = append(out, pk+"|"+decision)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows conflict log: %v", err)
		}
		return out
	}
	fastLog := logDecisions(fastPool)
	seqLog := logDecisions(seqPool)
	if len(fastLog) == 0 {
		t.Fatal("expected conflict log rows in property test")
	}
	if !reflect.DeepEqual(fastLog, seqLog) {
		t.Fatalf("conflict log decisions differ: fast=%v sequential=%v", fastLog, seqLog)
	}
}

func TestLWW_ReplayDoesNotDuplicateConflictLog(t *testing.T) {
	pool := setupLWWDB(t)
	seedLWWRow(t, pool, "c1", "local", "2026-01-01T00:00:00Z", "a")
	a := newApplier(t, pool)
	body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
		batchRow{c: 1, seq: 1, table: lwwTable, op: "U", pk: lwwPKJSON("c1"),
			row: lwwRowJSON("c1", "incoming", "2026-01-02T00:00:00Z", "b")})

	if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
		t.Fatalf("first apply = (%q, %v)", res, err)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_conflict_log`); got != 1 {
		t.Fatalf("hs_conflict_log rows after first apply = %d, want 1", got)
	}
	n1, d1 := tableDigest(t, pool, lwwTable, "customer_id")
	res, err := applyBatch(t, a, body)
	if err != nil {
		t.Fatalf("second apply error: %v", err)
	}
	if res != apply.Duplicate {
		t.Fatalf("second apply result = %q, want duplicate", res)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_conflict_log`); got != 1 {
		t.Fatalf("hs_conflict_log rows after replay = %d, want 1", got)
	}
	n2, d2 := tableDigest(t, pool, lwwTable, "customer_id")
	if n1 != n2 || d1 != d2 {
		t.Fatalf("table changed on replay: (%d,%s) -> (%d,%s)", n1, d1, n2, d2)
	}
}

func TestLWW_NonLWWTableUnchanged(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.plain (
		id text PRIMARY KEY,
		name text NOT NULL,
		updated_at timestamptz NOT NULL,
		updated_by text NOT NULL
	)`)
	registerTable(t, pool, "app.plain", "trading", "id")
	mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
		VALUES ('app.plain', 'store', 'hub', false)`)
	a := newApplier(t, pool)

	body := encodeBatch(t, header(batchID1, 0, 2, 2, 2),
		batchRow{c: 1, seq: 1, table: "app.plain", op: "I", pk: `{"id":"p1"}`,
			row: `{"id":"p1","name":"first","updated_at":"2026-01-02T00:00:00Z","updated_by":"z"}`},
		batchRow{c: 2, seq: 1, table: "app.plain", op: "U", pk: `{"id":"p1"}`,
			row: `{"id":"p1","name":"second","updated_at":"2026-01-01T00:00:00Z","updated_by":"a"}`})
	if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
		t.Fatalf("apply = (%q, %v)", res, err)
	}
	var name string
	if err := pool.QueryRow(context.Background(), `SELECT name FROM app.plain WHERE id = 'p1'`).Scan(&name); err != nil {
		t.Fatalf("select plain: %v", err)
	}
	if name != "second" {
		t.Fatalf("plain name = %q, want second (non-LWW upsert overwrites)", name)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM hs_conflict_log`); got != 0 {
		t.Fatalf("hs_conflict_log rows = %d, want 0", got)
	}

	deleteBody := encodeBatch(t, header(batchID2, 2, 3, 1, 1),
		batchRow{c: 3, seq: 1, table: "app.plain", op: "D", pk: `{"id":"p1"}`,
			row: `{"id":"p1","name":"second","updated_at":"2026-01-01T00:00:00Z","updated_by":"a"}`})
	if res, err := applyBatch(t, a, deleteBody); err != nil || res != apply.Applied {
		t.Fatalf("delete apply = (%q, %v)", res, err)
	}
	if got := mustCount(t, pool, `SELECT count(*) FROM app.plain`); got != 0 {
		t.Fatalf("plain count = %d, want 0 after hard delete", got)
	}
}
