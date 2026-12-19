//go:build integration

package store_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/console/store"
	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

// storePoolStandardStringsOff reopens the test database through a new pool
// whose connections inherit standard_conforming_strings=off from a
// database-level default.
func storePoolStandardStringsOff(t *testing.T, base *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	var dbName string
	if err := base.QueryRow(ctx, `SELECT current_database()`).Scan(&dbName); err != nil {
		t.Fatalf("current_database: %v", err)
	}
	if _, err := base.Exec(ctx, `ALTER DATABASE `+pgx.Identifier{dbName}.Sanitize()+
		` SET standard_conforming_strings = 'off'`); err != nil {
		t.Fatalf("set database standard_conforming_strings: %v", err)
	}
	pool, err := db.NewPool(ctx, testutil.DSN(t, base), db.PoolOptions{})
	if err != nil {
		t.Fatalf("open off-default pool: %v", err)
	}
	t.Cleanup(pool.Close)
	var setting string
	if err := pool.QueryRow(ctx, `SHOW standard_conforming_strings`).Scan(&setting); err != nil {
		t.Fatalf("show standard_conforming_strings: %v", err)
	}
	if setting != "off" {
		t.Fatalf("standard_conforming_strings = %q, want off on new pool", setting)
	}
	return pool
}

// TestConsole_StandardStringsOffBackslashFilter: the console's spoke-detail
// first-batch-row lookup executes the routing predicate in a read transaction.
// With standard_conforming_strings=off, a filter literal 'S\_01%' turns the
// escaped underscore into a wildcard and the failing-change panel picks the
// excluded row. The lookup must pin standard_conforming_strings=on.
func TestConsole_StandardStringsOffBackslashFilter(t *testing.T) {
	base, ctx := setupStoreDB(t)
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	recent := t0.Add(-5 * time.Second)

	addStoreNode(t, ctx, base, "store1", "active", 13, &recent)
	addChannel(t, ctx, base, "catalog")
	execSQL(t, ctx, base, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.item', 'catalog', 'row', ARRAY['id'])`)
	execSQL(t, ctx, base, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr)
		VALUES ($1, 'hub', 'store', $2)`, "public.item", `o.row_data->>'sku' LIKE 'S\_01%'`)
	seedChange(t, ctx, base, 1, "catalog", "hub", "public.item", 1, t0.Add(-40*time.Second),
		`{"id":1}`, `{"id":1,"sku":"SX01-drop"}`)
	seedChange(t, ctx, base, 2, "catalog", "hub", "public.item", 1, t0.Add(-30*time.Second),
		`{"id":2}`, `{"id":2,"sku":"S_01-keep"}`)
	addFailedBatch(t, ctx, base, "store1", "catalog", 0, 2, 2, 1,
		"apply: postgres 23505 constraint item_pkey", t0.Add(-10*time.Second))

	pool := storePoolStandardStringsOff(t, base)
	st := store.New(pool, store.Options{Clock: fc})
	d, err := st.SpokeDetail(ctx, "store1")
	if err != nil {
		t.Fatalf("SpokeDetail: %v", err)
	}
	if d.Failing == nil {
		t.Fatal("Failing is nil, want failed batch")
	}
	var skuIncoming string
	for _, c := range d.Failing.Compare {
		if c.Column == "sku" {
			skuIncoming = c.Incoming
		}
	}
	if !strings.Contains(skuIncoming, "S_01-keep") {
		t.Fatalf("failing change sku = %q, want the row matching S\\_01%% (not SX01-drop)", skuIncoming)
	}
}
