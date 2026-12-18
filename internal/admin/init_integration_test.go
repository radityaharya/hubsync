//go:build integration

package admin_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

func openFreshPool(t *testing.T, pool *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	fresh, err := db.NewPool(context.Background(), testutil.DSN(t, pool), db.PoolOptions{})
	if err != nil {
		t.Fatalf("open fresh pool: %v", err)
	}
	t.Cleanup(fresh.Close)
	return fresh
}

func readSettings(t *testing.T, pool *pgxpool.Pool) (nodeID, maxRows, cross string) {
	t.Helper()
	err := pool.QueryRow(context.Background(),
		`SELECT current_setting('hubsync.node_id'),
		        current_setting('hubsync.max_txn_rows'),
		        current_setting('hubsync.cross_channel')`).
		Scan(&nodeID, &maxRows, &cross)
	if err != nil {
		t.Fatalf("read hubsync settings: %v", err)
	}
	return nodeID, maxRows, cross
}

func createCaptureTestTable(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	stmts := []string{
		`CREATE TABLE public.capture_test (id int PRIMARY KEY, name text)`,
		`CREATE TRIGGER hs_cap_capture_test
		   AFTER INSERT OR UPDATE OR DELETE ON public.capture_test
		   FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading', 'id')`,
	}
	for _, s := range stmts {
		if _, err := pool.Exec(ctx, s); err != nil {
			t.Fatalf("setup capture table: %v", err)
		}
	}
}

func TestAdminInit_SetsSettingsMetaAndSelfRow(t *testing.T) {
	tests := []struct {
		name         string
		opts         admin.InitOptions
		wantSettings [3]string
		wantStatus   string
	}{
		{
			name:         "store defaults",
			opts:         admin.InitOptions{NodeID: "store-017", NodeGroup: "store"},
			wantSettings: [3]string{"store-017", "500000", "reject"},
			wantStatus:   "needs_load",
		},
		{
			name:         "store explicit settings",
			opts:         admin.InitOptions{NodeID: "store-017", NodeGroup: "store", MaxTxnRows: 1000, CrossChannel: "split"},
			wantSettings: [3]string{"store-017", "1000", "split"},
			wantStatus:   "needs_load",
		},
		{
			name:         "hub defaults",
			opts:         admin.InitOptions{NodeID: "hub", NodeGroup: "hub"},
			wantSettings: [3]string{"hub", "500000", "reject"},
			wantStatus:   "active",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pool := migratedPool(t)
			ctx := context.Background()
			if err := admin.Init(ctx, pool, tc.opts); err != nil {
				t.Fatalf("Init: %v", err)
			}

			fresh := openFreshPool(t, pool)
			nodeID, maxRows, cross := readSettings(t, fresh)
			if [3]string{nodeID, maxRows, cross} != tc.wantSettings {
				t.Errorf("settings = %q/%q/%q, want %q/%q/%q",
					nodeID, maxRows, cross, tc.wantSettings[0], tc.wantSettings[1], tc.wantSettings[2])
			}

			version, err := db.MigrationVersion(ctx, fresh)
			if err != nil {
				t.Fatalf("MigrationVersion: %v", err)
			}
			var metaNode, metaVersion string
			if err := fresh.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'node_id'`).Scan(&metaNode); err != nil {
				t.Fatalf("read hs_meta node_id: %v", err)
			}
			if metaNode != tc.opts.NodeID {
				t.Errorf("hs_meta node_id = %q, want %q", metaNode, tc.opts.NodeID)
			}
			if err := fresh.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'schema_version'`).Scan(&metaVersion); err != nil {
				t.Fatalf("read hs_meta schema_version: %v", err)
			}
			if metaVersion != strconv.FormatInt(version, 10) {
				t.Errorf("hs_meta schema_version = %q, want %d", metaVersion, version)
			}
			var currentRole, applyingRole string
			if err := fresh.QueryRow(ctx, `SELECT current_user`).Scan(&currentRole); err != nil {
				t.Fatalf("read current_user: %v", err)
			}
			if err := fresh.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'applying_role'`).Scan(&applyingRole); err != nil {
				t.Fatalf("read hs_meta applying_role: %v", err)
			}
			if applyingRole != currentRole {
				t.Errorf("hs_meta applying_role = %q, want current_user %q", applyingRole, currentRole)
			}

			var count int
			if err := fresh.QueryRow(ctx, `SELECT count(*) FROM hs_node`).Scan(&count); err != nil {
				t.Fatalf("count hs_node: %v", err)
			}
			if count != 1 {
				t.Fatalf("hs_node rows = %d, want 1 (only this node)", count)
			}
			var group, status string
			var hashIsNull bool
			if err := fresh.QueryRow(ctx,
				`SELECT node_group, status, token_hash IS NULL FROM hs_node WHERE node_id = $1`,
				tc.opts.NodeID).Scan(&group, &status, &hashIsNull); err != nil {
				t.Fatalf("read self node row: %v", err)
			}
			if group != tc.opts.NodeGroup {
				t.Errorf("node_group = %q, want %q", group, tc.opts.NodeGroup)
			}
			if status != tc.wantStatus {
				t.Errorf("status = %q, want %q", status, tc.wantStatus)
			}
			if !hashIsNull {
				t.Errorf("token_hash is not NULL, want NULL")
			}
		})
	}
}

func TestAdminInit_FailClosedBeforeInit_S4(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	createCaptureTestTable(t, pool)

	_, err := pool.Exec(ctx, `INSERT INTO public.capture_test (id, name) VALUES (1, 'one')`)
	if err == nil {
		t.Fatal("captured insert before admin init: want fail-closed error, got nil")
	}
	if !strings.Contains(err.Error(), "hubsync.node_id") {
		t.Errorf("fail-closed error = %q, want it to mention hubsync.node_id", err.Error())
	}

	var outbox, txn int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_outbox`).Scan(&outbox); err != nil {
		t.Fatalf("count hs_outbox: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_txn`).Scan(&txn); err != nil {
		t.Fatalf("count hs_txn: %v", err)
	}
	if outbox != 0 || txn != 0 {
		t.Errorf("failed insert left hs_outbox=%d hs_txn=%d, want 0/0", outbox, txn)
	}
}

func TestTCAP1_CaptureAfterAdminInit(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	createCaptureTestTable(t, pool)

	if err := admin.Init(ctx, pool, admin.InitOptions{NodeID: "store-017", NodeGroup: "store"}); err != nil {
		t.Fatalf("Init: %v", err)
	}
	fresh := openFreshPool(t, pool)
	if _, err := fresh.Exec(ctx, `INSERT INTO public.capture_test (id, name) VALUES (42, 'widget')`); err != nil {
		t.Fatalf("captured insert after Init: %v", err)
	}

	var outboxRows int
	if err := fresh.QueryRow(ctx, `
		SELECT count(*) FROM hs_outbox
		WHERE table_name = 'public.capture_test'
		  AND origin = 'store-017'
		  AND op = 'I'
		  AND pk = jsonb_build_object('id', 42)
		  AND row_data->>'name' = 'widget'`).Scan(&outboxRows); err != nil {
		t.Fatalf("count captured outbox rows: %v", err)
	}
	if outboxRows != 1 {
		t.Errorf("matching hs_outbox rows = %d, want 1", outboxRows)
	}

	var txnRows int
	var commitNo *int64
	var rowCount int64
	if err := fresh.QueryRow(ctx, `
		SELECT count(*), min(commit_no), coalesce(sum(row_count), 0)
		FROM hs_txn WHERE channel = 'trading'`).
		Scan(&txnRows, &commitNo, &rowCount); err != nil {
		t.Fatalf("read hs_txn: %v", err)
	}
	if txnRows != 1 {
		t.Errorf("hs_txn rows = %d, want 1", txnRows)
	}
	if commitNo == nil || *commitNo <= 0 {
		t.Errorf("hs_txn commit_no = %v, want a positive commit number", commitNo)
	}
	if rowCount != 1 {
		t.Errorf("hs_txn row_count sum = %d, want 1", rowCount)
	}
}

func TestAdminInit_Idempotent(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	opts := admin.InitOptions{NodeID: "store-017", NodeGroup: "store", MaxTxnRows: 1234, CrossChannel: "split"}

	if err := admin.Init(ctx, pool, opts); err != nil {
		t.Fatalf("first Init: %v", err)
	}
	var createdAt1 string
	if err := pool.QueryRow(ctx, `SELECT created_at::text FROM hs_node WHERE node_id = $1`, opts.NodeID).Scan(&createdAt1); err != nil {
		t.Fatalf("read created_at: %v", err)
	}
	var metaCount1 int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_meta`).Scan(&metaCount1); err != nil {
		t.Fatalf("count hs_meta: %v", err)
	}

	if err := admin.Init(ctx, pool, opts); err != nil {
		t.Fatalf("second Init: %v", err)
	}

	var createdAt2 string
	if err := pool.QueryRow(ctx, `SELECT created_at::text FROM hs_node WHERE node_id = $1`, opts.NodeID).Scan(&createdAt2); err != nil {
		t.Fatalf("read created_at after rerun: %v", err)
	}
	if createdAt2 != createdAt1 {
		t.Errorf("created_at changed on rerun: %q -> %q", createdAt1, createdAt2)
	}
	var metaCount2, nodeCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_meta`).Scan(&metaCount2); err != nil {
		t.Fatalf("count hs_meta after rerun: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_node`).Scan(&nodeCount); err != nil {
		t.Fatalf("count hs_node after rerun: %v", err)
	}
	if metaCount2 != metaCount1 {
		t.Errorf("hs_meta row count changed on rerun: %d -> %d", metaCount1, metaCount2)
	}
	if nodeCount != 1 {
		t.Errorf("hs_node rows after rerun = %d, want 1", nodeCount)
	}

	fresh := openFreshPool(t, pool)
	nodeID, maxRows, cross := readSettings(t, fresh)
	if nodeID != "store-017" || maxRows != "1234" || cross != "split" {
		t.Errorf("settings after rerun = %q/%q/%q, want store-017/1234/split", nodeID, maxRows, cross)
	}
}

func TestAdminInit_NodeIDMismatch(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	if err := admin.Init(ctx, pool, admin.InitOptions{NodeID: "store-017", NodeGroup: "store"}); err != nil {
		t.Fatalf("first Init: %v", err)
	}

	err := admin.Init(ctx, pool, admin.InitOptions{NodeID: "store-018", NodeGroup: "store"})
	if !errors.Is(err, admin.ErrNodeIDMismatch) {
		t.Fatalf("second Init with different node_id: err = %v, want ErrNodeIDMismatch", err)
	}

	fresh := openFreshPool(t, pool)
	nodeID, maxRows, cross := readSettings(t, fresh)
	if nodeID != "store-017" || maxRows != "500000" || cross != "reject" {
		t.Errorf("settings changed on mismatch: %q/%q/%q", nodeID, maxRows, cross)
	}
	var metaNode string
	if err := fresh.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'node_id'`).Scan(&metaNode); err != nil {
		t.Fatalf("read hs_meta node_id: %v", err)
	}
	if metaNode != "store-017" {
		t.Errorf("hs_meta node_id = %q, want store-017", metaNode)
	}
	var count int
	if err := fresh.QueryRow(ctx, `SELECT count(*) FROM hs_node`).Scan(&count); err != nil {
		t.Fatalf("count hs_node: %v", err)
	}
	if count != 1 {
		t.Errorf("hs_node rows = %d, want 1", count)
	}
}

func TestAdminInit_InvalidInputsRejectedBeforeAlter(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()

	cases := []admin.InitOptions{
		{NodeID: "Bad!", NodeGroup: "store"},
		{NodeID: "store1", NodeGroup: "hub"},
		{NodeID: "hub", NodeGroup: "store"},
		{NodeID: "store1", NodeGroup: "other"},
		{NodeID: "store1", NodeGroup: "store", MaxTxnRows: -1},
		{NodeID: "store1", NodeGroup: "store", MaxTxnRows: 10_000_001},
		{NodeID: "store1", NodeGroup: "store", CrossChannel: "both"},
	}
	for _, opts := range cases {
		if err := admin.Init(ctx, pool, opts); err == nil {
			t.Errorf("Init(%+v) = nil, want error", opts)
		}
	}

	fresh := openFreshPool(t, pool)
	var allUnset bool
	if err := fresh.QueryRow(ctx, `
		SELECT current_setting('hubsync.node_id', true) IS NULL
		   AND current_setting('hubsync.max_txn_rows', true) IS NULL
		   AND current_setting('hubsync.cross_channel', true) IS NULL`).Scan(&allUnset); err != nil {
		t.Fatalf("read settings after invalid inits: %v", err)
	}
	if !allUnset {
		t.Errorf("database settings were changed by an invalid Init")
	}
	var metaCount, nodeCount int
	if err := fresh.QueryRow(ctx, `SELECT count(*) FROM hs_meta WHERE key = 'node_id'`).Scan(&metaCount); err != nil {
		t.Fatalf("count hs_meta: %v", err)
	}
	if err := fresh.QueryRow(ctx, `SELECT count(*) FROM hs_node`).Scan(&nodeCount); err != nil {
		t.Fatalf("count hs_node: %v", err)
	}
	if metaCount != 0 || nodeCount != 0 {
		t.Errorf("invalid Init wrote rows: hs_meta node_id=%d hs_node=%d, want 0/0", metaCount, nodeCount)
	}
}
