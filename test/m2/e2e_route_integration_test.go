//go:build integration

package m2_test

import (
	"context"
	"testing"
	"time"

	"hubsync/internal/admin"
	"hubsync/internal/testutil"
)

// T-ROUTE-2 filter switch: a price row updated from store1's filter to
// store2's. Section 6 says filter columns must be immutable after insert and a
// move between targets is "not detected"; the assertion is that store2
// receives the row and store1 is left untouched (stale row).
func TestTROUTE2_FilterSwitch_E2E(t *testing.T) {
	ctx := context.Background()
	const (
		channel   = "catalog"
		store1ID  = "store1"
		store2ID  = "store2"
		priceDDL  = `CREATE TABLE public.price (id int PRIMARY KEY, store_id text NOT NULL, amount int NOT NULL)`
		configYML = `version: 1
channels:
  catalog:
    priority: 10
tables:
  public.price:
    channel: catalog
    capture: row
routes:
  - tables: [public.price]
    flows: [hub->store]
    filter: "o.row_data->>'store_id' = :target"
`
	)

	h := testutil.StartHub(t)
	m2Exec(t, h.Pool, priceDDL)
	_, _ = m2ApplySync(t, h.Pool, configYML, map[string][]string{"public.price": {"id"}})
	if err := admin.NewCaptureInstaller(h.Pool).Install(ctx, "public.price"); err != nil {
		t.Fatalf("capture install public.price: %v", err)
	}

	store1Pool := m2NewSpoke(t, store1ID, priceDDL)
	store2Pool := m2NewSpoke(t, store2ID, priceDDL)
	token1 := m2RegisterNode(t, h.Pool, store1ID)
	token2 := m2RegisterNode(t, h.Pool, store2ID)
	for _, id := range []string{store1ID, store2ID} {
		m2Exec(t, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, id)
	}
	m2Exec(t, store1Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, store1ID)
	m2Exec(t, store2Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, store2ID)

	a1 := m2NewAgent(t, h.URL, store1ID, token1, store1Pool, nil)
	a2 := m2NewAgent(t, h.URL, store2ID, token2, store2Pool, nil)
	a1.start(t)
	a2.start(t)
	m2WaitConfigVersion(t, store1Pool, 1, 15*time.Second)
	m2WaitConfigVersion(t, store2Pool, 1, 15*time.Second)

	// Insert a row for store1: only store1 receives it.
	m2Exec(t, h.Pool, `INSERT INTO public.price (id, store_id, amount) VALUES (10, 'store1', 100)`)
	m2WaitDigestEqual(t, 30*time.Second, "store1 initial price", store1Pool, h.Pool,
		"public.price", "", "WHERE store_id = 'store1'", "id")
	max1 := m2MaxCommitNo(t, h.Pool, channel)
	m2WaitCursorAcked(t, h.Pool, store1ID, channel, max1, 15*time.Second)
	m2WaitCursorAcked(t, h.Pool, store2ID, channel, max1, 15*time.Second)
	if got := m2QueryInt(t, store2Pool, `SELECT count(*) FROM public.price`); got != 0 {
		t.Fatalf("store2 price rows = %d, want 0 before the move", got)
	}

	// Move the row to store2's filter by updating the filter column.
	m2Exec(t, h.Pool, `UPDATE public.price SET store_id = 'store2', amount = 200 WHERE id = 10`)
	max2 := m2MaxCommitNo(t, h.Pool, channel)
	if max2 <= max1 {
		t.Fatalf("max commit_no = %d, want > %d after move", max2, max1)
	}

	m2WaitDigestEqual(t, 30*time.Second, "store2 moved price", store2Pool, h.Pool,
		"public.price", "", "WHERE store_id = 'store2'", "id")
	m2WaitCursorAcked(t, h.Pool, store2ID, channel, max2, 15*time.Second)
	m2WaitCursorAcked(t, h.Pool, store1ID, channel, max2, 15*time.Second)

	// Spec assertion: store2 receives the row.
	if got := m2QueryInt(t, store2Pool,
		`SELECT count(*) FROM public.price WHERE id = 10 AND store_id = 'store2' AND amount = 200`); got != 1 {
		t.Fatalf("store2 missing moved price row (count=%d)", got)
	}
	if got := m2QueryInt(t, store2Pool, `SELECT count(*) FROM public.price`); got != 1 {
		t.Fatalf("store2 price rows = %d, want 1", got)
	}

	// Section 6: "an update that moves a row between targets is not detected".
	// Observed store1 behaviour: the old row remains unchanged.
	var store1StoreID string
	var store1Amount int
	if err := store1Pool.QueryRow(ctx,
		`SELECT store_id, amount FROM public.price WHERE id = 10`).Scan(&store1StoreID, &store1Amount); err != nil {
		t.Fatalf("read store1 stale price row: %v", err)
	}
	if store1StoreID != "store1" || store1Amount != 100 {
		t.Fatalf("store1 row after move = (%q, %d), want unchanged (store1, 100)", store1StoreID, store1Amount)
	}
	if got := m2QueryInt(t, store1Pool, `SELECT count(*) FROM public.price`); got != 1 {
		t.Fatalf("store1 price rows = %d, want 1 unchanged", got)
	}
	t.Logf("observed store1 after filter move: stale row retained (store_id=%s amount=%d), move not detected",
		store1StoreID, store1Amount)
}
