//go:build integration

package agent_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/capture"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

func cfLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func cfQueryCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

func cfCaptureTriggerCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, table string) int {
	t.Helper()
	var n int
	err := pool.QueryRow(ctx, `
		SELECT count(*)
		  FROM pg_trigger tg
		  JOIN pg_class c ON c.oid = tg.tgrelid
		  JOIN pg_namespace ns ON ns.oid = c.relnamespace
		 WHERE ns.nspname = 'public' AND c.relname = $1 AND NOT tg.tgisinternal
		   AND tg.tgname IN ('hs_cap_row', 'hs_no_truncate')`, table).Scan(&n)
	if err != nil {
		t.Fatalf("count triggers on %s: %v", table, err)
	}
	return n
}

func TestAgentConfig_SyncConfigRealDB(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	if _, err := pool.Exec(ctx, `CREATE TABLE public.items (id int PRIMARY KEY, name text)`); err != nil {
		t.Fatalf("create public.items: %v", err)
	}

	cfg := &wire.ConfigResponse{
		ConfigVersion: 7,
		Channels: []wire.ChannelConfig{{
			Channel: "trading", Priority: 20, MaxRows: 20000, MaxBytes: 33554432, ReservedWorkers: 8, Enabled: true,
		}},
		Tables: []wire.TableConfig{{
			Table: "public.items", Channel: "trading", CaptureMode: "row", PKCols: []string{"id"},
		}},
		Routes: []wire.RouteConfig{{
			Table: "public.items", FromGroup: "store", ToGroup: "hub", Filter: "", LWW: false, Enabled: true,
		}},
	}

	var mu sync.Mutex
	var sinces []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		since := r.URL.Query().Get("since")
		mu.Lock()
		sinces = append(sinces, since)
		call := len(sinces)
		mu.Unlock()
		if r.Method != http.MethodGet || r.URL.Path != "/v1/config" {
			http.NotFound(w, r)
			return
		}
		if call > 1 && since == "7" {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := wire.EncodeConfig(w, cfg); err != nil {
			t.Errorf("EncodeConfig: %v", err)
		}
	}))
	t.Cleanup(srv.Close)

	a, err := agent.New(agent.Options{
		NodeID:       "store1",
		HubURL:       srv.URL,
		Token:        "tok",
		HTTPClient:   &http.Client{},
		Pool:         pool,
		Logger:       cfLogger(),
		Version:      "test",
		PollInterval: time.Second,
		Registry:     prometheus.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("agent.New: %v", err)
	}
	if err := a.SyncConfig(ctx); err != nil {
		t.Fatalf("SyncConfig: %v", err)
	}

	mu.Lock()
	gotSinces := append([]string(nil), sinces...)
	mu.Unlock()
	if len(gotSinces) != 1 || gotSinces[0] != "0" {
		t.Errorf("since values = %v, want [0]", gotSinces)
	}

	var priority, maxRows int
	var maxBytes int64
	var rw int
	var enabled bool
	if err := pool.QueryRow(ctx, `SELECT priority, max_rows, max_bytes, reserved_workers, enabled FROM hs_channel WHERE channel = 'trading'`).
		Scan(&priority, &maxRows, &maxBytes, &rw, &enabled); err != nil {
		t.Fatalf("read hs_channel: %v", err)
	}
	if priority != 20 || maxRows != 20000 || maxBytes != 33554432 || rw != 8 || !enabled {
		t.Errorf("hs_channel row = (%d,%d,%d,%d,%v)", priority, maxRows, maxBytes, rw, enabled)
	}
	var ch, mode string
	var pkCols []string
	if err := pool.QueryRow(ctx, `SELECT channel, capture_mode, pk_cols FROM hs_table WHERE table_name = 'public.items'`).
		Scan(&ch, &mode, &pkCols); err != nil {
		t.Fatalf("read hs_table: %v", err)
	}
	if ch != "trading" || mode != "row" || len(pkCols) != 1 || pkCols[0] != "id" {
		t.Errorf("hs_table row = (%q,%q,%v)", ch, mode, pkCols)
	}
	var filter string
	var lww, routeEnabled bool
	if err := pool.QueryRow(ctx, `SELECT coalesce(filter_expr, ''), lww, enabled FROM hs_route WHERE table_name = 'public.items' AND from_group = 'store' AND to_group = 'hub'`).
		Scan(&filter, &lww, &routeEnabled); err != nil {
		t.Fatalf("read hs_route: %v", err)
	}
	if filter != "" || lww || !routeEnabled {
		t.Errorf("hs_route row = (%q,%v,%v)", filter, lww, routeEnabled)
	}
	if v := cfQueryCount(t, ctx, pool, `SELECT count(*) FROM hs_meta WHERE key = 'config_version' AND value = '7'`); v != 1 {
		t.Errorf("hs_meta config_version row count = %d, want 1", v)
	}
	if n := cfCaptureTriggerCount(t, ctx, pool, "items"); n != 2 {
		t.Errorf("capture triggers on public.items = %d, want 2", n)
	}

	if err := a.SyncConfig(ctx); err != nil {
		t.Fatalf("second SyncConfig: %v", err)
	}
	mu.Lock()
	gotSinces = append([]string(nil), sinces...)
	mu.Unlock()
	if len(gotSinces) != 2 || gotSinces[0] != "0" || gotSinces[1] != "7" {
		t.Errorf("since values = %v, want [0 7]", gotSinces)
	}
	if n := cfQueryCount(t, ctx, pool, `SELECT count(*) FROM hs_table`); n != 1 {
		t.Errorf("hs_table rows after 304 = %d, want 1", n)
	}
}

func TestAgentConfig_SyncConfigReconcilesLWWRouteChanges(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	if _, err := pool.Exec(ctx, `CREATE TABLE public.lww_items (
		id int PRIMARY KEY, name text NOT NULL,
		updated_at timestamptz NOT NULL, updated_by text NOT NULL, deleted_at timestamptz)`); err != nil {
		t.Fatalf("create public.lww_items: %v", err)
	}

	cfg := &wire.ConfigResponse{
		ConfigVersion: 1,
		Channels: []wire.ChannelConfig{{
			Channel: "shared", Priority: 30, MaxRows: 20000, MaxBytes: 33554432, Enabled: true,
		}},
		Tables: []wire.TableConfig{{
			Table: "public.lww_items", Channel: "shared", CaptureMode: "row", PKCols: []string{"id"},
		}},
		Routes: []wire.RouteConfig{{
			Table: "public.lww_items", FromGroup: "store", ToGroup: "hub", LWW: true, Enabled: true,
		}},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := wire.EncodeConfig(w, cfg); err != nil {
			t.Errorf("EncodeConfig: %v", err)
		}
	}))
	t.Cleanup(srv.Close)

	a, err := agent.New(agent.Options{
		NodeID:       "store1",
		HubURL:       srv.URL,
		Token:        "tok",
		HTTPClient:   &http.Client{},
		Pool:         pool,
		Logger:       cfLogger(),
		Version:      "test",
		PollInterval: time.Second,
		Registry:     prometheus.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("agent.New: %v", err)
	}
	touchTriggers := func() int {
		var n int
		if err := pool.QueryRow(ctx, `
			SELECT count(*)
			  FROM pg_trigger tg
			  JOIN pg_class c ON c.oid = tg.tgrelid
			  JOIN pg_namespace ns ON ns.oid = c.relnamespace
			 WHERE ns.nspname = 'public' AND c.relname = 'lww_items'
			   AND NOT tg.tgisinternal
			   AND tg.tgname IN ('hs_touch', 'hs_lww_nodelete')`).Scan(&n); err != nil {
			t.Fatalf("count touch triggers: %v", err)
		}
		return n
	}
	if err := a.SyncConfig(ctx); err != nil {
		t.Fatalf("first SyncConfig: %v", err)
	}
	if n := touchTriggers(); n != 2 {
		t.Fatalf("touch triggers with lww route = %d, want 2", n)
	}

	cfg.ConfigVersion = 2
	cfg.Routes[0].LWW = false
	if err := a.SyncConfig(ctx); err != nil {
		t.Fatalf("second SyncConfig: %v", err)
	}
	if n := touchTriggers(); n != 0 {
		t.Fatalf("touch triggers after lww route turned off = %d, want 0", n)
	}
}

func TestAgentConfig_SyncConfigTransactionRollback(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")

	cfg := &wire.ConfigResponse{
		ConfigVersion: 9,
		Channels: []wire.ChannelConfig{{
			Channel: "trading", Priority: 20, MaxRows: 20000, MaxBytes: 33554432, ReservedWorkers: 8, Enabled: true,
		}},
		Tables: []wire.TableConfig{{
			Table: "public.items", Channel: "trading", CaptureMode: "row", PKCols: []string{"id"},
		}},
		// public.missing is not in Tables, so the route upsert fails its FK.
		Routes: []wire.RouteConfig{{
			Table: "public.missing", FromGroup: "store", ToGroup: "hub", Filter: "", LWW: false, Enabled: true,
		}},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := wire.EncodeConfig(w, cfg); err != nil {
			t.Errorf("EncodeConfig: %v", err)
		}
	}))
	t.Cleanup(srv.Close)

	a, err := agent.New(agent.Options{
		NodeID:       "store1",
		HubURL:       srv.URL,
		Token:        "tok",
		HTTPClient:   &http.Client{},
		Pool:         pool,
		Logger:       cfLogger(),
		Version:      "test",
		PollInterval: time.Second,
		Registry:     prometheus.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("agent.New: %v", err)
	}
	if err := a.SyncConfig(ctx); err == nil {
		t.Fatal("SyncConfig succeeded despite FK violation")
	}
	if n := cfQueryCount(t, ctx, pool, `SELECT count(*) FROM hs_channel`); n != 0 {
		t.Errorf("hs_channel rows after rollback = %d, want 0", n)
	}
	if n := cfQueryCount(t, ctx, pool, `SELECT count(*) FROM hs_table`); n != 0 {
		t.Errorf("hs_table rows after rollback = %d, want 0", n)
	}
	if n := cfQueryCount(t, ctx, pool, `SELECT count(*) FROM hs_route`); n != 0 {
		t.Errorf("hs_route rows after rollback = %d, want 0", n)
	}
	if n := cfQueryCount(t, ctx, pool, `SELECT count(*) FROM hs_meta WHERE key = 'config_version'`); n != 0 {
		t.Errorf("config_version rows after rollback = %d, want 0", n)
	}
}

func cfWaitState(t *testing.T, ctx context.Context, pool *pgxpool.Pool, wantVersion int64, wantTables []string, wantTriggers map[string]int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		ok := true
		var version int64
		if err := pool.QueryRow(ctx,
			`SELECT coalesce((SELECT value::bigint FROM hs_meta WHERE key = 'config_version'), 0)`).Scan(&version); err != nil {
			t.Fatalf("read config_version: %v", err)
		}
		if version != wantVersion {
			ok = false
		}
		rows, err := pool.Query(ctx, `SELECT table_name FROM hs_table ORDER BY table_name`)
		if err != nil {
			t.Fatalf("read hs_table: %v", err)
		}
		var tables []string
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				rows.Close()
				t.Fatalf("scan hs_table: %v", err)
			}
			tables = append(tables, name)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatalf("read hs_table: %v", err)
		}
		if strings.Join(tables, ",") != strings.Join(wantTables, ",") {
			ok = false
		}
		for table, want := range wantTriggers {
			if cfCaptureTriggerCount(t, ctx, pool, table) != want {
				ok = false
			}
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			var gotTriggers []string
			for table := range wantTriggers {
				gotTriggers = append(gotTriggers, table)
			}
			t.Fatalf("agent did not converge within 10s: version=%d tables=%v triggers checked=%v", version, tables, gotTriggers)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestAgentConfig_EndToEndApplyAndRemove(t *testing.T) {
	ctx := context.Background()
	h := testutil.StartHub(t)
	agents := testutil.StartAgents(t, h, 1)
	a := agents[0]

	for _, table := range []string{"item_a", "item_b"} {
		ddl := `CREATE TABLE public.` + table + ` (id int PRIMARY KEY, v text)`
		if _, err := a.Pool.Exec(ctx, ddl); err != nil {
			t.Fatalf("create public.%s on agent: %v", table, err)
		}
		if _, err := h.Pool.Exec(ctx, ddl); err != nil {
			t.Fatalf("create public.%s on hub: %v", table, err)
		}
	}

	// Seed the hub rows with pk_cols, which admin.Apply preserves on conflict.
	if _, err := h.Pool.Exec(ctx, `INSERT INTO hs_channel (channel) VALUES ('trading')`); err != nil {
		t.Fatalf("seed hub hs_channel: %v", err)
	}
	if _, err := h.Pool.Exec(ctx, `
		INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
		  ('public.item_a', 'trading', 'row', ARRAY['id']),
		  ('public.item_b', 'trading', 'row', ARRAY['id'])`); err != nil {
		t.Fatalf("seed hub hs_table: %v", err)
	}

	doc1 := `version: 1
channels:
  trading: {}
tables:
  public.item_a: { channel: trading }
  public.item_b: { channel: trading }
routes:
  - tables: [public.item_a, public.item_b]
    flows: [store->hub]
`
	f1, err := syncconf.Parse([]byte(doc1))
	if err != nil {
		t.Fatalf("parse doc1: %v", err)
	}
	res1, err := admin.Apply(ctx, h.Pool, f1, admin.ApplyOptions{})
	if err != nil {
		t.Fatalf("admin.Apply doc1: %v", err)
	}
	if res1.ConfigVersion != 1 {
		t.Fatalf("doc1 config_version = %d, want 1", res1.ConfigVersion)
	}

	cfWaitState(t, ctx, a.Pool, 1,
		[]string{"public.item_a", "public.item_b"},
		map[string]int{"item_a": 2, "item_b": 2})

	doc2 := `version: 1
channels:
  trading: {}
tables:
  public.item_a: { channel: trading }
routes:
  - tables: [public.item_a]
    flows: [store->hub]
`
	f2, err := syncconf.Parse([]byte(doc2))
	if err != nil {
		t.Fatalf("parse doc2: %v", err)
	}
	res2, err := admin.Apply(ctx, h.Pool, f2, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("admin.Apply doc2: %v", err)
	}
	if res2.ConfigVersion != 2 {
		t.Fatalf("doc2 config_version = %d, want 2", res2.ConfigVersion)
	}

	cfWaitState(t, ctx, a.Pool, 2,
		[]string{"public.item_a"},
		map[string]int{"item_a": 2, "item_b": 0})

	// Routes on the agent must match the hub too.
	rows, err := a.Pool.Query(ctx, `SELECT table_name FROM hs_route ORDER BY table_name`)
	if err != nil {
		t.Fatalf("read agent hs_route: %v", err)
	}
	var routeTables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			t.Fatalf("scan hs_route: %v", err)
		}
		routeTables = append(routeTables, name)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatalf("read agent hs_route: %v", err)
	}
	if len(routeTables) != 1 || routeTables[0] != "public.item_a" {
		t.Errorf("agent hs_route tables = %v, want [public.item_a]", routeTables)
	}
}

func cfAllCaptureTriggerCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, table string) int {
	t.Helper()
	var n int
	err := pool.QueryRow(ctx, `
		SELECT count(*)
		  FROM pg_trigger tg
		  JOIN pg_class c ON c.oid = tg.tgrelid
		  JOIN pg_namespace ns ON ns.oid = c.relnamespace
		 WHERE ns.nspname = 'public' AND c.relname = $1 AND NOT tg.tgisinternal
		   AND tg.tgname IN ('hs_cap_row', 'hs_cap_ins', 'hs_cap_upd', 'hs_cap_del', 'hs_no_truncate')`, table).Scan(&n)
	if err != nil {
		t.Fatalf("count capture triggers on %s: %v", table, err)
	}
	return n
}

func cfStmtFunctionCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, tableName string) int {
	t.Helper()
	tbl := capture.Table{Schema: "public", Name: tableName}
	names := []string{
		capture.FunctionName(tbl, "ins"),
		capture.FunctionName(tbl, "upd"),
		capture.FunctionName(tbl, "del"),
	}
	var n int
	err := pool.QueryRow(ctx, `
		SELECT count(*)
		  FROM pg_proc p
		  JOIN pg_namespace ns ON ns.oid = p.pronamespace
		 WHERE ns.nspname = 'public' AND p.proname = ANY($1)`, names).Scan(&n)
	if err != nil {
		t.Fatalf("count statement functions for %s: %v", tableName, err)
	}
	return n
}

func TestAgentConfig_MaxConnsOneRemovesRowAndStatementTables(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	basePool := testutil.NewMigratedDB(t, "store1")
	if _, err := basePool.Exec(ctx, `
		CREATE TABLE public.row_tbl (id int PRIMARY KEY, v text);
		CREATE TABLE public.stmt_tbl (id int PRIMARY KEY, v text);
	`); err != nil {
		t.Fatalf("create tables: %v", err)
	}

	poolCfg := basePool.Config().Copy()
	poolCfg.MaxConns = 1
	poolCfg.MinConns = 0
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		t.Fatalf("pgxpool.NewWithConfig: %v", err)
	}
	t.Cleanup(pool.Close)

	var mu sync.Mutex
	cfg := &wire.ConfigResponse{
		ConfigVersion: 1,
		Channels: []wire.ChannelConfig{{
			Channel: "trading", Priority: 20, MaxRows: 20000, MaxBytes: 33554432, ReservedWorkers: 4, Enabled: true,
		}},
		Tables: []wire.TableConfig{
			{Table: "public.row_tbl", Channel: "trading", CaptureMode: "row", PKCols: []string{"id"}},
			{Table: "public.stmt_tbl", Channel: "trading", CaptureMode: "statement", PKCols: []string{"id"}},
		},
		Routes: []wire.RouteConfig{
			{Table: "public.row_tbl", FromGroup: "store", ToGroup: "hub", Enabled: true},
			{Table: "public.stmt_tbl", FromGroup: "store", ToGroup: "hub", Enabled: true},
		},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		snap := *cfg
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if err := wire.EncodeConfig(w, &snap); err != nil {
			t.Errorf("EncodeConfig: %v", err)
		}
	}))
	t.Cleanup(srv.Close)

	a, err := agent.New(agent.Options{
		NodeID:       "store1",
		HubURL:       srv.URL,
		Token:        "tok",
		HTTPClient:   &http.Client{},
		Pool:         pool,
		Logger:       cfLogger(),
		Version:      "test",
		PollInterval: time.Second,
		Registry:     prometheus.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("agent.New: %v", err)
	}

	if err := a.SyncConfig(ctx); err != nil {
		t.Fatalf("first SyncConfig: %v", err)
	}
	if n := cfAllCaptureTriggerCount(t, ctx, basePool, "row_tbl"); n != 2 {
		t.Fatalf("row_tbl triggers after install = %d, want 2", n)
	}
	if n := cfAllCaptureTriggerCount(t, ctx, basePool, "stmt_tbl"); n != 4 {
		t.Fatalf("stmt_tbl triggers after install = %d, want 4", n)
	}
	if n := cfStmtFunctionCount(t, ctx, basePool, "stmt_tbl"); n != 3 {
		t.Fatalf("stmt_tbl functions after install = %d, want 3", n)
	}

	mu.Lock()
	cfg.ConfigVersion = 2
	cfg.Tables = nil
	cfg.Routes = nil
	mu.Unlock()

	removeCtx, removeCancel := context.WithTimeout(ctx, 5*time.Second)
	defer removeCancel()
	if err := a.SyncConfig(removeCtx); err != nil {
		t.Fatalf("second SyncConfig (remove on MaxConns=1): %v", err)
	}
	if n := cfAllCaptureTriggerCount(t, ctx, basePool, "row_tbl"); n != 0 {
		t.Errorf("row_tbl triggers after remove = %d, want 0", n)
	}
	if n := cfAllCaptureTriggerCount(t, ctx, basePool, "stmt_tbl"); n != 0 {
		t.Errorf("stmt_tbl triggers after remove = %d, want 0", n)
	}
	if n := cfStmtFunctionCount(t, ctx, basePool, "stmt_tbl"); n != 0 {
		t.Errorf("stmt_tbl functions after remove = %d, want 0", n)
	}
	if n := cfQueryCount(t, ctx, basePool, `SELECT count(*) FROM hs_table`); n != 0 {
		t.Errorf("hs_table rows after remove = %d, want 0", n)
	}
}

func TestAgentConfig_RollbackPreservesLiveTriggers(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	if _, err := pool.Exec(ctx, `CREATE TABLE public.keep_trig (id int PRIMARY KEY, v text)`); err != nil {
		t.Fatalf("create public.keep_trig: %v", err)
	}

	var mu sync.Mutex
	cfg := &wire.ConfigResponse{
		ConfigVersion: 1,
		Channels: []wire.ChannelConfig{{
			Channel: "trading", Priority: 20, MaxRows: 20000, MaxBytes: 33554432, ReservedWorkers: 4, Enabled: true,
		}},
		Tables: []wire.TableConfig{
			{Table: "public.keep_trig", Channel: "trading", CaptureMode: "row", PKCols: []string{"id"}},
		},
		Routes: []wire.RouteConfig{
			{Table: "public.keep_trig", FromGroup: "store", ToGroup: "hub", Enabled: true},
		},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		snap := *cfg
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if err := wire.EncodeConfig(w, &snap); err != nil {
			t.Errorf("EncodeConfig: %v", err)
		}
	}))
	t.Cleanup(srv.Close)

	a, err := agent.New(agent.Options{
		NodeID:       "store1",
		HubURL:       srv.URL,
		Token:        "tok",
		HTTPClient:   &http.Client{},
		Pool:         pool,
		Logger:       cfLogger(),
		Version:      "test",
		PollInterval: time.Second,
		Registry:     prometheus.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("agent.New: %v", err)
	}
	if err := a.SyncConfig(ctx); err != nil {
		t.Fatalf("first SyncConfig: %v", err)
	}
	if n := cfAllCaptureTriggerCount(t, ctx, pool, "keep_trig"); n != 2 {
		t.Fatalf("keep_trig triggers after v1 = %d, want 2", n)
	}

	// Cause applyConfig's transaction to fail at COMMIT time after all DML (and
	// pre-fix onPreRemove) has already executed.
	if _, err := pool.Exec(ctx, `
		CREATE FUNCTION hs_test_reject_v2() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.key = 'config_version' AND NEW.value = '2' THEN
				RAISE EXCEPTION 'simulated commit failure';
			END IF;
			RETURN NEW;
		END;
		$$;
		CREATE CONSTRAINT TRIGGER hs_test_reject_v2_trg
			AFTER INSERT OR UPDATE ON hs_meta
			DEFERRABLE INITIALLY DEFERRED
			FOR EACH ROW EXECUTE FUNCTION hs_test_reject_v2();
	`); err != nil {
		t.Fatalf("install deferred commit failure trigger: %v", err)
	}

	mu.Lock()
	cfg.ConfigVersion = 2
	cfg.Tables = nil
	cfg.Routes = nil
	mu.Unlock()

	if err := a.SyncConfig(ctx); err == nil {
		t.Fatal("second SyncConfig succeeded despite deferred commit failure")
	}
	if n := cfQueryCount(t, ctx, pool, `SELECT count(*) FROM hs_table WHERE table_name = 'public.keep_trig'`); n != 1 {
		t.Errorf("hs_table rows after rollback = %d, want 1", n)
	}
	if n := cfAllCaptureTriggerCount(t, ctx, pool, "keep_trig"); n != 2 {
		t.Errorf("keep_trig triggers after rolled-back applyConfig = %d, want 2", n)
	}
}
