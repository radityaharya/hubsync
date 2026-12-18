//go:build integration

package route_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/outbox"
	"hubsync/internal/route"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

func execSQL(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(ctx, sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

// newCatalogHub creates a hub database with nodes hub/store1/store2, channel
// catalog, tables public.product and public.price, capture triggers and no
// routes.
func newCatalogHub(t *testing.T) (*pgxpool.Pool, context.Context) {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	execSQL(t, ctx, pool, `INSERT INTO hs_node (node_id, node_group, token_hash, status) VALUES
		('hub', 'hub', NULL, 'active'),
		('store1', 'store', NULL, 'active'),
		('store2', 'store', NULL, 'active')`)
	execSQL(t, ctx, pool, `INSERT INTO hs_channel (channel) VALUES ('catalog')`)
	execSQL(t, ctx, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
		('public.product', 'catalog', 'row', ARRAY['id']),
		('public.price', 'catalog', 'row', ARRAY['id'])`)
	execSQL(t, ctx, pool, `CREATE TABLE public.product (id int PRIMARY KEY, name text NOT NULL)`)
	execSQL(t, ctx, pool, `CREATE TABLE public.price (id int PRIMARY KEY, store_id text NOT NULL, amount int NOT NULL)`)
	execSQL(t, ctx, pool, `CREATE TRIGGER hs_cap_product AFTER INSERT OR UPDATE OR DELETE ON public.product
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('catalog', 'id')`)
	execSQL(t, ctx, pool, `CREATE TRIGGER hs_cap_price AFTER INSERT OR UPDATE OR DELETE ON public.price
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('catalog', 'id')`)
	return pool, ctx
}

// captureTx runs stmts in one transaction, optionally overriding the capture
// origin node_id, so the real capture path writes hs_outbox and hs_txn.
func captureTx(t *testing.T, ctx context.Context, pool *pgxpool.Pool, origin string, stmts ...string) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if origin != "" {
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.node_id', $1, true)`, origin); err != nil {
			t.Fatalf("set node_id: %v", err)
		}
	}
	for _, stmt := range stmts {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			t.Fatalf("capture exec %q: %v", stmt, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit capture: %v", err)
	}
}

type rowCollector struct {
	rows []wire.Row
}

func (c *rowCollector) WriteRow(r *wire.Row) error {
	cp := *r
	cp.PK = append([]byte(nil), r.PK...)
	cp.Row = append([]byte(nil), r.Row...)
	c.rows = append(c.rows, cp)
	return nil
}

func cutAndStream(t *testing.T, ctx context.Context, c outbox.Cutter, peer, channel string) (*outbox.Batch, []wire.Row) {
	t.Helper()
	b, err := c.Next(ctx, peer, channel)
	if err != nil {
		t.Fatalf("Next(%s, %s): %v", peer, channel, err)
	}
	if b == nil {
		return nil, nil
	}
	var col rowCollector
	n, err := c.Stream(ctx, b, &col)
	if err != nil {
		t.Fatalf("Stream(%s, %s): %v", peer, channel, err)
	}
	if n != len(col.rows) {
		t.Fatalf("Stream wrote %d rows but also claimed %d", len(col.rows), n)
	}
	return b, col.rows
}

func streamPeer(t *testing.T, ctx context.Context, c outbox.Cutter, peer, channel string) []wire.Row {
	t.Helper()
	b, rows := cutAndStream(t, ctx, c, peer, channel)
	if b == nil {
		t.Fatalf("Next(%s, %s) returned no batch", peer, channel)
	}
	count, err := outbox.CountRows(ctx, c, b)
	if err != nil {
		t.Fatalf("CountRows(%s, %s): %v", peer, channel, err)
	}
	if count != len(rows) {
		t.Fatalf("CountRows(%s) = %d, Stream = %d", peer, count, len(rows))
	}
	return rows
}

func pkID(t *testing.T, raw []byte) int {
	t.Helper()
	var m map[string]int
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("unmarshal pk %s: %v", raw, err)
	}
	id, ok := m["id"]
	if !ok {
		t.Fatalf("pk %s has no id", raw)
	}
	return id
}

func rowKeys(t *testing.T, rows []wire.Row) map[string]bool {
	t.Helper()
	out := make(map[string]bool, len(rows))
	for _, r := range rows {
		out[fmt.Sprintf("%s:%d", r.T, pkID(t, r.PK))] = true
	}
	return out
}

func TestTROUTE2_PerStoreFilterOnPrice(t *testing.T) {
	pool, ctx := newCatalogHub(t)
	execSQL(t, ctx, pool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr) VALUES
		('public.product', 'hub', 'store', NULL),
		('public.price', 'hub', 'store', 'o.row_data->>''store_id'' = :target')`)

	captureTx(t, ctx, pool, "hub",
		`INSERT INTO public.product (id, name) VALUES (1, 'p1'), (2, 'p2')`,
		`INSERT INTO public.price (id, store_id, amount) VALUES (10, 'store1', 100), (11, 'store2', 200), (12, 'store1', 300)`,
	)

	router := route.NewRouter(pool)
	if err := router.Refresh(ctx); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	c := outbox.New(outbox.Options{Pool: pool, Routing: router.Predicate})

	rows1 := streamPeer(t, ctx, c, "store1", "catalog")
	got1 := rowKeys(t, rows1)
	want1 := map[string]bool{
		"public.product:1": true,
		"public.product:2": true,
		"public.price:10":  true,
		"public.price:12":  true,
	}
	if len(got1) != len(want1) {
		t.Fatalf("store1 rows = %v, want %v", got1, want1)
	}
	for k := range want1 {
		if !got1[k] {
			t.Fatalf("store1 missing %s; got %v", k, got1)
		}
	}
	if got1["public.price:11"] {
		t.Fatalf("store1 received store2's price row: %v", got1)
	}

	rows2 := streamPeer(t, ctx, c, "store2", "catalog")
	got2 := rowKeys(t, rows2)
	want2 := map[string]bool{
		"public.product:1": true,
		"public.product:2": true,
		"public.price:11":  true,
	}
	if len(got2) != len(want2) {
		t.Fatalf("store2 rows = %v, want %v", got2, want2)
	}
	for k := range want2 {
		if !got2[k] {
			t.Fatalf("store2 missing %s; got %v", k, got2)
		}
	}
	for _, r := range rows2 {
		if r.T == "public.price" && pkID(t, r.PK) != 11 {
			t.Fatalf("store2 received price id %d, want only 11", pkID(t, r.PK))
		}
	}
}

func TestTROUTE_OriginExclusion(t *testing.T) {
	pool, ctx := newCatalogHub(t)
	execSQL(t, ctx, pool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr) VALUES
		('public.product', 'hub', 'store', NULL),
		('public.product', 'store', 'hub', NULL),
		('public.product', 'store', 'store', NULL)`)

	captureTx(t, ctx, pool, "hub",
		`INSERT INTO public.product (id, name) VALUES (1, 'from-hub')`)
	captureTx(t, ctx, pool, "store1",
		`INSERT INTO public.product (id, name) VALUES (2, 'from-store1')`)

	router := route.NewRouter(pool)
	if err := router.Refresh(ctx); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	c := outbox.New(outbox.Options{Pool: pool, Routing: router.Predicate})

	// store1 gets the hub-origin row, never its own row.
	got1 := rowKeys(t, streamPeer(t, ctx, c, "store1", "catalog"))
	if len(got1) != 1 || !got1["public.product:1"] {
		t.Fatalf("store1 rows = %v, want only public.product:1", got1)
	}
	if got1["public.product:2"] {
		t.Fatalf("store1 received its own origin row: %v", got1)
	}

	// store2 gets both: hub->store for row 1 and store->store relay for row 2.
	got2 := rowKeys(t, streamPeer(t, ctx, c, "store2", "catalog"))
	if len(got2) != 2 || !got2["public.product:1"] || !got2["public.product:2"] {
		t.Fatalf("store2 rows = %v, want public.product:1 and public.product:2", got2)
	}

	// hub gets only the store-origin row via store->hub.
	gotHub := rowKeys(t, streamPeer(t, ctx, c, "hub", "catalog"))
	if len(gotHub) != 1 || !gotHub["public.product:2"] {
		t.Fatalf("hub rows = %v, want only public.product:2", gotHub)
	}
}

func TestTROUTE_DisabledRouteSendsNothing(t *testing.T) {
	pool, ctx := newCatalogHub(t)
	execSQL(t, ctx, pool, `INSERT INTO hs_route (table_name, from_group, to_group, enabled) VALUES
		('public.product', 'hub', 'store', false),
		('public.price', 'hub', 'store', true)`)

	captureTx(t, ctx, pool, "hub",
		`INSERT INTO public.product (id, name) VALUES (1, 'p1')`)

	router := route.NewRouter(pool)
	if err := router.Refresh(ctx); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	c := outbox.New(outbox.Options{Pool: pool, Routing: router.Predicate})

	b, rows := cutAndStream(t, ctx, c, "store1", "catalog")
	if b == nil {
		t.Fatal("expected a cut batch even when the route is disabled")
	}
	if len(rows) != 0 {
		t.Fatalf("disabled route sent %d rows, want 0: %+v", len(rows), rows)
	}
	count, err := outbox.CountRows(ctx, c, b)
	if err != nil {
		t.Fatalf("CountRows: %v", err)
	}
	if count != 0 {
		t.Fatalf("CountRows = %d, want 0", count)
	}
}

func TestTROUTE_NoMatchingRuleSendsNothing(t *testing.T) {
	pool, ctx := newCatalogHub(t)
	captureTx(t, ctx, pool, "hub", `INSERT INTO public.product (id, name) VALUES (1, 'p1')`)

	router := route.NewRouter(pool)
	if err := router.Refresh(ctx); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	c := outbox.New(outbox.Options{Pool: pool, Routing: router.Predicate})

	b, rows := cutAndStream(t, ctx, c, "store1", "catalog")
	if b == nil {
		t.Fatal("expected a cut batch with an AND false predicate")
	}
	if len(rows) != 0 {
		t.Fatalf("no matching rule sent %d rows, want 0: %+v", len(rows), rows)
	}
	count, err := outbox.CountRows(ctx, c, b)
	if err != nil {
		t.Fatalf("CountRows: %v", err)
	}
	if count != 0 {
		t.Fatalf("CountRows = %d, want 0", count)
	}
}

func TestTROUTE_RefreshConfigVersionAndNodes(t *testing.T) {
	pool, ctx := newCatalogHub(t)
	execSQL(t, ctx, pool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr) VALUES
		('public.product', 'hub', 'store', NULL)`)

	captureTx(t, ctx, pool, "hub",
		`INSERT INTO public.product (id, name) VALUES (1, 'p1')`,
		`INSERT INTO public.price (id, store_id, amount) VALUES (10, 'store1', 100), (11, 'store2', 200)`,
	)

	router := route.NewRouter(pool)
	if err := router.Refresh(ctx); err != nil {
		t.Fatalf("Refresh: %v", err)
	}

	// Nodes are reloaded on every Refresh without a config_version bump.
	execSQL(t, ctx, pool, `INSERT INTO hs_node (node_id, node_group, token_hash, status)
		VALUES ('store3', 'store', NULL, 'active')`)
	if err := router.Refresh(ctx); err != nil {
		t.Fatalf("Refresh after node add: %v", err)
	}
	if _, _, err := router.Predicate("store3", "catalog"); err != nil {
		t.Fatalf("Predicate(store3) after Refresh: %v", err)
	}

	c := outbox.New(outbox.Options{Pool: pool, Routing: router.Predicate})
	b, err := c.Next(ctx, "store1", "catalog")
	if err != nil || b == nil {
		t.Fatalf("Next = (%v, %v)", b, err)
	}
	var col rowCollector
	n, err := c.Stream(ctx, b, &col)
	if err != nil {
		t.Fatalf("Stream before route add: %v", err)
	}
	if n != 1 || col.rows[0].T != "public.product" {
		t.Fatalf("before route add stream = %d rows %+v, want only product", n, col.rows)
	}

	// Adding a route without bumping config_version is not picked up.
	execSQL(t, ctx, pool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr) VALUES
		('public.price', 'hub', 'store', 'o.row_data->>''store_id'' = :target')`)
	if err := router.Refresh(ctx); err != nil {
		t.Fatalf("Refresh after unbumped route: %v", err)
	}
	col = rowCollector{}
	n, err = c.Stream(ctx, b, &col)
	if err != nil {
		t.Fatalf("Stream after unbumped route: %v", err)
	}
	if n != 1 || col.rows[0].T != "public.product" {
		t.Fatalf("unbumped route changed routing: %d rows %+v", n, col.rows)
	}

	// Bumping config_version makes Refresh reload routes and tables.
	execSQL(t, ctx, pool, `INSERT INTO hs_meta (key, value) VALUES ('config_version', '1')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	if err := router.Refresh(ctx); err != nil {
		t.Fatalf("Refresh after bump: %v", err)
	}
	rows := streamPeer(t, ctx, c, "store1", "catalog")
	if len(rows) != 2 {
		t.Fatalf("after bump store1 rows = %d, want 2 (product + store1 price)", len(rows))
	}
	got := rowKeys(t, rows)
	if !got["public.product:1"] || !got["public.price:10"] || got["public.price:11"] {
		t.Fatalf("after bump store1 rows = %v", got)
	}
}

func TestTROUTE_UnknownPeer(t *testing.T) {
	pool, ctx := newCatalogHub(t)
	router := route.NewRouter(pool)
	if err := router.Refresh(ctx); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if _, _, err := router.Predicate("nope", "catalog"); !errors.Is(err, route.ErrUnknownPeer) {
		t.Fatalf("Predicate(unknown) err = %v, want ErrUnknownPeer", err)
	}
}

func TestTROUTE_ConcurrentPredicate(t *testing.T) {
	pool, ctx := newCatalogHub(t)
	execSQL(t, ctx, pool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr) VALUES
		('public.product', 'hub', 'store', NULL),
		('public.price', 'hub', 'store', 'o.row_data->>''store_id'' = :target')`)
	router := route.NewRouter(pool)
	if err := router.Refresh(ctx); err != nil {
		t.Fatalf("Refresh: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				peer := "store1"
				if (i+j)%2 == 1 {
					peer = "store2"
				}
				sqlText, args, err := router.Predicate(peer, "catalog")
				if err != nil {
					errCh <- fmt.Errorf("Predicate(%s): %w", peer, err)
					return
				}
				if sqlText == "" || len(args) != 1 || args[0] != peer {
					errCh <- fmt.Errorf("Predicate(%s) = %q, %v", peer, sqlText, args)
					return
				}
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			if err := router.Refresh(ctx); err != nil {
				errCh <- fmt.Errorf("Refresh: %w", err)
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

// TestTROUTE_SpokeDefaultPredicate proves the agent-side push path keeps
// working with the added hs_node join: the spoke has its own hs_node row,
// captured rows carry its node id as origin, and the default (empty)
// predicate returns every row of the channel.
func TestTROUTE_SpokeDefaultPredicate(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	execSQL(t, ctx, pool, `INSERT INTO hs_node (node_id, node_group, token_hash, status)
		VALUES ('store1', 'store', NULL, 'active')`)
	execSQL(t, ctx, pool, `CREATE TABLE public.item (id int PRIMARY KEY, v text NOT NULL)`)
	execSQL(t, ctx, pool, `CREATE TRIGGER hs_cap_item AFTER INSERT OR UPDATE OR DELETE ON public.item
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading', 'id')`)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO public.item (id, v) VALUES (1, 'a'), (2, 'b')`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("insert: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	c := outbox.New(outbox.Options{Pool: pool})
	rows := streamPeer(t, ctx, c, "hub", "trading")
	if len(rows) != 2 {
		t.Fatalf("spoke default predicate returned %d rows, want 2", len(rows))
	}
	for _, r := range rows {
		if r.Origin != "store1" || r.T != "public.item" {
			t.Fatalf("unexpected row %+v", r)
		}
	}
}

// Refresh reads config_version and hs_node in one statement; it must still
// work with no hs_node rows and must not drop a node whose group is set.
func TestTROUTE_RefreshEmptyAndSingleStatement(t *testing.T) {
	pool, ctx := newCatalogHub(t)
	execSQL(t, ctx, pool, `DELETE FROM hs_node`)
	router := route.NewRouter(pool)
	if err := router.Refresh(ctx); err != nil {
		t.Fatalf("Refresh with empty hs_node: %v", err)
	}
	if _, _, err := router.Predicate("store1", "catalog"); !errors.Is(err, route.ErrUnknownPeer) {
		t.Fatalf("Predicate on empty hs_node: err = %v, want ErrUnknownPeer", err)
	}
	execSQL(t, ctx, pool, `INSERT INTO hs_node (node_id, node_group, token_hash, status)
		VALUES ('store9', 'store', NULL, 'active')`)
	if err := router.Refresh(ctx); err != nil {
		t.Fatalf("Refresh after insert: %v", err)
	}
	if _, _, err := router.Predicate("store9", "catalog"); err != nil {
		t.Fatalf("Predicate(store9): %v", err)
	}
}

// TestTROUTE_DeleteFilterSeesFidelityRowData: a route filter over a deleted
// row sees the same fidelity replacements as its insert/update image (float
// -0, XML declaration), so a filter that matched the live row also matches
// the DELETE and the target node receives it.
func TestTROUTE_DeleteFilterSeesFidelityRowData(t *testing.T) {
	pool, ctx := newCatalogHub(t)
	execSQL(t, ctx, pool, `CREATE TABLE public.fxroute (id int PRIMARY KEY, f8 float8, x xml)`)
	execSQL(t, ctx, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.fxroute', 'catalog', 'row', ARRAY['id'])`)
	execSQL(t, ctx, pool, `CREATE TRIGGER hs_cap_fxroute AFTER INSERT OR UPDATE OR DELETE ON public.fxroute
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('catalog', 'id')`)
	execSQL(t, ctx, pool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr) VALUES
		('public.fxroute', 'hub', 'store', 'o.op = ''D'' AND o.row_data->>''f8'' = ''-0'' AND o.row_data->>''x'' = ''<?xml version="1.0"?><r/>''')`)

	captureTx(t, ctx, pool, "hub",
		`INSERT INTO public.fxroute VALUES (1, '-0'::float8, '<?xml version="1.0"?><r/>'::xml)`,
		`DELETE FROM public.fxroute WHERE id = 1`,
	)

	router := route.NewRouter(pool)
	if err := router.Refresh(ctx); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	c := outbox.New(outbox.Options{Pool: pool, Routing: router.Predicate})
	rows := streamPeer(t, ctx, c, "store1", "catalog")
	if len(rows) != 1 {
		t.Fatalf("store1 rows = %d, want 1 delete row; rows=%+v", len(rows), rows)
	}
	if rows[0].Op != "D" || pkID(t, rows[0].PK) != 1 {
		t.Fatalf("routed row = op %q id %d, want D id 1", rows[0].Op, pkID(t, rows[0].PK))
	}
}
