//go:build integration

package hub_test

import (
	"context"
	"net/http"
	"net/url"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

// hubPoolStandardStringsOff reopens the hub database through a new pool whose
// connections inherit standard_conforming_strings=off from a database-level
// default.
func hubPoolStandardStringsOff(t *testing.T, base *pgxpool.Pool) *pgxpool.Pool {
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
		t.Fatalf("standard_conforming_strings = %q, want off on new hub pool", setting)
	}
	return pool
}

// TestPull_StandardStringsOffBackslashFilter: hub incremental pull builds its
// batch count/content queries from route.BuildPredicate, which embeds route
// filter literals. With a hub session or database default of
// standard_conforming_strings=off, 'S\_01%' parses as 'S_01%', turning the
// escaped underscore into a wildcard; the hub counts and streams rows the
// filter excludes. Next/CountRows/Stream/Ack must pin it on.
func TestPull_StandardStringsOffBackslashFilter(t *testing.T) {
	ctx := context.Background()
	base := testutil.NewMigratedDB(t, "hub")
	hubPool := hubPoolStandardStringsOff(t, base)
	h := testutil.StartHub(t, testutil.WithHubPool(hubPool))
	env := newPullITEnvOnHub(t, h)

	pushExec(t, h, `CREATE TABLE public.item (id int PRIMARY KEY, sku text NOT NULL)`)
	pushExec(t, h, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.item', 'catalog', 'row', ARRAY['id'])`)
	if _, err := base.Exec(ctx, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr)
		VALUES ($1, 'hub', 'store', $2)`, "public.item", `o.row_data->>'sku' LIKE 'S\_01%'`); err != nil {
		t.Fatalf("insert item route: %v", err)
	}
	if err := admin.NewCaptureInstaller(base).Install(ctx, "public.item"); err != nil {
		t.Fatalf("install item capture: %v", err)
	}
	if _, err := base.Exec(ctx, `INSERT INTO public.item (id, sku) VALUES
		(1, 'S_01-keep'), (2, 'SX01-drop'), (3, 'S\01-drop')`); err != nil {
		t.Fatalf("insert item rows: %v", err)
	}

	pullURL := env.hub.URL + "/v1/pull?channel=" + url.QueryEscape("catalog")
	resp := pullITDo(t, http.MethodGet, pullURL, pullITNode1, pullITToken1, "zstd", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("pull status = %d, want 200", resp.StatusCode)
	}
	hdr, rows := pullITDecode(t, resp)
	if hdr.RowCount != 1 || len(rows) != 1 {
		t.Fatalf("header row_count=%d rows=%d, want only id 1 matching the backslash-escaped filter",
			hdr.RowCount, len(rows))
	}
	got := pullITRowSet(t, rows)
	if !got["public.item#1"] || len(got) != 1 {
		t.Fatalf("store1 row set = %v, want only public.item#1", got)
	}

	status, body := pullITAck(t, env, pullITNode1, pullITToken1, hdr.BatchID, "applied")
	if status != http.StatusOK {
		t.Fatalf("ack status = %d, want 200: %s", status, body)
	}
	if got := pushCount(t, env.hub,
		`SELECT count(*) FROM hs_cursor WHERE peer = $1 AND channel = 'catalog' AND acked_no = $2`,
		pullITNode1, hdr.ToNo); got != 1 {
		t.Fatalf("hub cursor for store1 not advanced to %d", hdr.ToNo)
	}
	resp = pullITDo(t, http.MethodGet, pullURL, pullITNode1, pullITToken1, "zstd", nil)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("pull after ack status = %d, want 204", resp.StatusCode)
	}
}
