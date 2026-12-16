//go:build integration

package m2_test

import (
	"context"
	"testing"
	"time"

	"hubsync/internal/admin"
	"hubsync/internal/testutil"
)

func TestTAPPLY3_UnknownColumnHold_E2E(t *testing.T) {
	ctx := context.Background()
	const nodeID = "store1"
	const channel = "catalog"
	const productV1 = `CREATE TABLE public.product (
		id   int  PRIMARY KEY,
		name text NOT NULL
	)`
	const config = `version: 1
channels:
  catalog:
    priority: 10
tables:
  public.product:
    channel: catalog
    capture: row
routes:
  - tables: [public.product]
    flows: [hub->store]
`
	h := testutil.StartHub(t)
	m2Exec(t, h.Pool, productV1)
	_, _ = m2ApplySync(t, h.Pool, config, map[string][]string{"public.product": {"id"}})
	if err := admin.NewCaptureInstaller(h.Pool).Install(ctx, "public.product"); err != nil {
		t.Fatalf("capture install public.product: %v", err)
	}

	spokePool := m2NewSpoke(t, nodeID, productV1)
	token := m2RegisterNode(t, h.Pool, nodeID)
	m2Exec(t, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, nodeID)
	m2Exec(t, spokePool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, nodeID)

	a := m2NewAgent(t, h.URL, nodeID, token, spokePool, nil)
	a.start(t)
	m2WaitConfigVersion(t, spokePool, 1, 15*time.Second)

	// Initial row applies normally.
	m2Exec(t, h.Pool, `INSERT INTO public.product (id, name) VALUES (1, 'one')`)
	m2WaitDigestEqual(t, 30*time.Second, "initial product row", spokePool, h.Pool,
		"public.product", "", "", "id")
	max1 := m2MaxCommitNo(t, h.Pool, channel)
	m2WaitCursorAcked(t, h.Pool, nodeID, channel, max1, 15*time.Second)
	initialApplied := m2AppliedCount(t, spokePool, "hub")
	if initialApplied != 1 {
		t.Fatalf("spoke hs_applied_batch rows = %d, want 1", initialApplied)
	}

	// The hub gains a column the spoke lacks and writes a transaction using it.
	m2Exec(t, h.Pool, `ALTER TABLE public.product ADD COLUMN note text`)
	tx, err := h.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin hub tx: %v", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE public.product SET note = 'n1' WHERE id = 1`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("hub update: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO public.product (id, name, note) VALUES (2, 'two', 'n2')`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("hub insert: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit hub tx: %v", err)
	}
	max2 := m2MaxCommitNo(t, h.Pool, channel)
	if max2 <= max1 {
		t.Fatalf("max commit_no = %d, want > %d", max2, max1)
	}

	// The spoke pull fails with schema_mismatch and holds the batch.
	m2WaitFor(t, 20*time.Second, "schema_mismatch pull error", func() (bool, error) {
		return m2CounterMetric(t, a.Registry, "hubsync_pull_batches_total", channel, "error") >= 1, nil
	})

	batchID := m2QueryString(t, h.Pool, `
		SELECT batch_id::text FROM hs_batch
		 WHERE peer = $1 AND channel = $2 AND status <> 'acked'
		 ORDER BY created_at DESC LIMIT 1`, nodeID, channel)
	status := m2QueryString(t, h.Pool, `SELECT status FROM hs_batch WHERE batch_id = $1`, batchID)
	if status == "acked" {
		t.Fatalf("hub batch %s is acked despite schema_mismatch", batchID)
	}
	if got := m2QueryInt(t, h.Pool,
		`SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = $2`, nodeID, channel); got != max1 {
		t.Fatalf("hub cursor acked_no = %d, want %d (batch must stay unacked)", got, max1)
	}
	if got := m2QueryInt(t, spokePool,
		`SELECT count(*) FROM hs_applied_batch WHERE peer = 'hub' AND batch_id = $1`, batchID); got != 0 {
		t.Fatalf("spoke recorded applied batch %s despite schema_mismatch", batchID)
	}
	if got := m2AppliedCount(t, spokePool, "hub"); got != initialApplied {
		t.Fatalf("spoke hs_applied_batch rows = %d, want %d (no partial apply)", got, initialApplied)
	}
	if got := m2QueryInt(t, spokePool, `SELECT count(*) FROM public.product WHERE id = 2`); got != 0 {
		t.Fatalf("spoke has row id=2 despite schema_mismatch")
	}
	if got := m2QueryInt(t, spokePool,
		`SELECT count(*) FROM information_schema.columns
		  WHERE table_schema = 'public' AND table_name = 'product' AND column_name = 'note'`); got != 0 {
		t.Fatalf("spoke already has column note before ALTER")
	}
	if got := m2QueryInt(t, spokePool,
		`SELECT count(*) FROM public.product WHERE id = 1 AND name = 'one'`); got != 1 {
		t.Fatalf("spoke id=1 row changed before its batch applies")
	}
	// The batch stays held while the column is missing.
	time.Sleep(500 * time.Millisecond)
	if got := m2QueryString(t, h.Pool, `SELECT status FROM hs_batch WHERE batch_id = $1`, batchID); got == "acked" {
		t.Fatalf("hub batch %s became acked while column still missing", batchID)
	}

	// After the spoke adds the column the next pull applies and acks the batch.
	m2Exec(t, spokePool, `ALTER TABLE public.product ADD COLUMN note text`)
	m2WaitDigestEqual(t, 30*time.Second, "product after column added", spokePool, h.Pool,
		"public.product", "", "", "id")
	m2WaitCursorAcked(t, h.Pool, nodeID, channel, max2, 30*time.Second)
	m2WaitFor(t, 15*time.Second, "held batch acked", func() (bool, error) {
		var st string
		err := h.Pool.QueryRow(ctx, `SELECT status FROM hs_batch WHERE batch_id = $1`, batchID).Scan(&st)
		if err != nil {
			return false, err
		}
		return st == "acked", nil
	})
	var n1, n2 *string
	if err := spokePool.QueryRow(ctx, `SELECT note FROM public.product WHERE id = 1`).Scan(&n1); err != nil {
		t.Fatalf("read spoke note id=1: %v", err)
	}
	if err := spokePool.QueryRow(ctx, `SELECT note FROM public.product WHERE id = 2`).Scan(&n2); err != nil {
		t.Fatalf("read spoke note id=2: %v", err)
	}
	if n1 == nil || *n1 != "n1" || n2 == nil || *n2 != "n2" {
		t.Fatalf("spoke notes = (%v, %v), want (n1, n2)", n1, n2)
	}
	m2AssertNoDuplicateApplied(t, spokePool)
}

func TestTAPPLY4_OutOfOrderFK_E2E(t *testing.T) {
	ctx := context.Background()
	const nodeID = "store1"
	const channel = "catalog"
	const parentDDL = `CREATE TABLE public.parent (
		id   int  PRIMARY KEY,
		name text NOT NULL
	)`
	const childDDL = `CREATE TABLE public.child (
		id        int  PRIMARY KEY,
		parent_id int  NOT NULL REFERENCES public.parent (id)
			ON DELETE CASCADE DEFERRABLE INITIALLY IMMEDIATE,
		name      text NOT NULL
	)`
	const config = `version: 1
channels:
  catalog:
    priority: 10
tables:
  public.parent:
    channel: catalog
    capture: row
  public.child:
    channel: catalog
    capture: row
routes:
  - tables: [public.parent, public.child]
    flows: [hub->store]
`
	h := testutil.StartHub(t)
	m2Exec(t, h.Pool, parentDDL)
	m2Exec(t, h.Pool, childDDL)
	_, _ = m2ApplySync(t, h.Pool, config, map[string][]string{
		"public.parent": {"id"},
		"public.child":  {"id"},
	})
	inst := admin.NewCaptureInstaller(h.Pool)
	for _, table := range []string{"public.parent", "public.child"} {
		if err := inst.Install(ctx, table); err != nil {
			t.Fatalf("capture install %s: %v", table, err)
		}
	}

	spokePool := m2NewSpoke(t, nodeID, parentDDL, childDDL)
	token := m2RegisterNode(t, h.Pool, nodeID)
	m2Exec(t, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, nodeID)
	m2Exec(t, spokePool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, nodeID)

	a := m2NewAgent(t, h.URL, nodeID, token, spokePool, nil)
	a.start(t)
	m2WaitConfigVersion(t, spokePool, 1, 15*time.Second)

	// Hub transaction inserts the child before its parent by deferring the FK.
	tx, err := h.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin hub tx: %v", err)
	}
	if _, err := tx.Exec(ctx, `SET CONSTRAINTS ALL DEFERRED`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("defer constraints: %v", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO public.child (id, parent_id, name) VALUES (1, 10, 'c1')`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("insert child: %v", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO public.parent (id, name) VALUES (10, 'p10')`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("insert parent: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit hub tx: %v", err)
	}

	// The batch really has the child row before the parent row.
	rows, err := h.Pool.Query(ctx, `SELECT table_name, op FROM hs_outbox ORDER BY day, seq`)
	if err != nil {
		t.Fatalf("read hub outbox: %v", err)
	}
	var order []string
	for rows.Next() {
		var table, op string
		if err := rows.Scan(&table, &op); err != nil {
			rows.Close()
			t.Fatalf("scan outbox: %v", err)
		}
		order = append(order, table+":"+op)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		t.Fatalf("outbox rows: %v", err)
	}
	rows.Close()
	if len(order) != 2 || order[0] != "public.child:I" || order[1] != "public.parent:I" {
		t.Fatalf("hub outbox order = %v, want [public.child:I public.parent:I]", order)
	}

	// The spoke applies the batch in one transaction with deferred constraints.
	m2WaitDigestEqual(t, 30*time.Second, "speak parent", spokePool, h.Pool,
		"public.parent", "", "", "id")
	m2WaitDigestEqual(t, 30*time.Second, "spoke child", spokePool, h.Pool,
		"public.child", "", "", "id")
	max1 := m2MaxCommitNo(t, h.Pool, channel)
	m2WaitCursorAcked(t, h.Pool, nodeID, channel, max1, 15*time.Second)
	if got := m2QueryInt(t, spokePool,
		`SELECT count(*) FROM public.parent WHERE id = 10 AND name = 'p10'`); got != 1 {
		t.Fatalf("spoke parent row missing")
	}
	if got := m2QueryInt(t, spokePool,
		`SELECT count(*) FROM public.child WHERE id = 1 AND parent_id = 10 AND name = 'c1'`); got != 1 {
		t.Fatalf("spoke child row missing")
	}

	// Deleting the parent on the hub cascades; the spoke converges to empty.
	if _, err := h.Pool.Exec(ctx, `DELETE FROM public.parent WHERE id = 10`); err != nil {
		t.Fatalf("delete parent: %v", err)
	}
	max2 := m2MaxCommitNo(t, h.Pool, channel)
	if max2 <= max1 {
		t.Fatalf("max commit_no = %d, want > %d after delete", max2, max1)
	}
	m2WaitDigestEqual(t, 30*time.Second, "spoke parent after cascade", spokePool, h.Pool,
		"public.parent", "", "", "id")
	m2WaitDigestEqual(t, 30*time.Second, "spoke child after cascade", spokePool, h.Pool,
		"public.child", "", "", "id")
	m2WaitCursorAcked(t, h.Pool, nodeID, channel, max2, 15*time.Second)
	if got := m2QueryInt(t, spokePool, `SELECT count(*) FROM public.parent`); got != 0 {
		t.Fatalf("spoke parent rows after cascade = %d, want 0", got)
	}
	if got := m2QueryInt(t, spokePool, `SELECT count(*) FROM public.child`); got != 0 {
		t.Fatalf("spoke child rows after cascade = %d, want 0", got)
	}
	if failed := m2QueryInt(t, h.Pool,
		`SELECT count(*) FROM hs_batch WHERE peer = $1 AND channel = $2 AND status = 'failed'`,
		nodeID, channel); failed != 0 {
		t.Fatalf("failed batches = %d, want 0", failed)
	}
	if got := m2AppliedCount(t, spokePool, "hub"); got != 2 {
		t.Fatalf("spoke hs_applied_batch rows = %d, want 2", got)
	}
	m2AssertNoDuplicateApplied(t, spokePool)
}
