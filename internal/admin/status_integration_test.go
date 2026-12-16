//go:build integration

package admin_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/store"
	"hubsync/internal/testutil"
)

func dxExec(t *testing.T, pool *pgxpool.Pool, q string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), q, args...); err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
}

func dxAddNode(t *testing.T, pool *pgxpool.Pool, id, status string, lastSeen *time.Time) {
	t.Helper()
	if err := admin.RegisterNodeWithToken(context.Background(), pool, id, "store", "token-"+id); err != nil {
		t.Fatalf("register %s: %v", id, err)
	}
	dxExec(t, pool, `UPDATE hs_node SET status = $2, schema_version = 13, last_seen = $3 WHERE node_id = $1`, id, status, lastSeen)
}

// TestDX1_Status_MatchesConsoleStore_Integration seeds every kind of spoke and
// proves the CLI report has the same state for each spoke as the console store.
func TestDX1_Status_MatchesConsoleStore_Integration(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	dxExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES ('schema_version', '13'), ('config_version', '7')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil {
		t.Fatalf("hub node: %v", err)
	}
	dxExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
	dxExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES ('public.sale', 'trading', 'row', ARRAY['id'])`)
	dxExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('public.sale', 'hub', 'store')`)
	recent := t0.Add(-5 * time.Second)
	old := t0.Add(-5 * time.Minute)
	dxAddNode(t, pool, "store-failing", "active", &recent)
	dxAddNode(t, pool, "store-blocked", "blocked", &recent)
	dxAddNode(t, pool, "store-gone", "active", &old)
	dxAddNode(t, pool, "store-fine", "active", &recent)
	dxAddNode(t, pool, "store-off", "disabled", &recent)
	for _, id := range []string{"store-failing", "store-blocked", "store-gone", "store-fine", "store-off"} {
		dxExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ($1, 'trading', 0)`, id)
	}
	dxExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES ('agent_version:store-fine', '1.4.0')`)
	dxExec(t, pool, `INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, last_error, created_at)
		VALUES ($1, 'store-failing', 'trading', 0, 1, 1, 3, 'failed', 10,
		'apply: 23505 duplicate key value violates unique constraint "sale_pkey" Key (id)=(42) already exists', $2)`,
		uuid.New(), t0.Add(-time.Minute))

	rep, err := admin.Status(ctx, pool, admin.StatusOptions{Clock: fc, CLIVersion: "test"})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	_, rows, err := store.New(pool, store.Options{Clock: fc}).Fleet(ctx)
	if err != nil {
		t.Fatalf("console Fleet: %v", err)
	}
	if len(rep.Spokes) != len(rows) || len(rows) != 5 {
		t.Fatalf("spokes = %d, console rows = %d, want 5 each", len(rep.Spokes), len(rows))
	}
	for i, r := range rows {
		got := rep.Spokes[i]
		if got.ID != r.ID || got.State != r.State || got.StateDetail != r.StateDetail {
			t.Errorf("spoke %d = %s/%s/%q, console says %s/%s/%q", i, got.ID, got.State, got.StateDetail, r.ID, r.State, r.StateDetail)
		}
	}
	want := map[string]string{
		"store-failing": dto.StateFailing, "store-blocked": dto.StateBlocked,
		"store-gone": dto.StateDisconnected, "store-fine": dto.StateInSync, "store-off": dto.StateDisabled,
	}
	for _, s := range rep.Spokes {
		if s.State != want[s.ID] {
			t.Errorf("%s state = %s, want %s", s.ID, s.State, want[s.ID])
		}
		if s.ID == "store-failing" {
			if !strings.Contains(s.LastError, "23505") || strings.Contains(s.LastError, "42") {
				t.Errorf("store-failing last_error = %q", s.LastError)
			}
		}
		if s.ID == "store-fine" && (s.AgentVersion != "1.4.0" || s.LastError != "") {
			t.Errorf("store-fine = agent %q error %q", s.AgentVersion, s.LastError)
		}
	}
	if rep.Hub.SchemaVersion != 13 || rep.Hub.ConfigVersion != 7 || rep.Hub.CLIVersion != "test" {
		t.Errorf("hub = %+v", rep.Hub)
	}
	if rep.ExitCode != 2 || rep.Health != admin.StatusCritical {
		t.Errorf("exit %d health %s, want 2 critical", rep.ExitCode, rep.Health)
	}
	if rep.Totals.Spokes != 5 || rep.Totals.ByState[dto.StateFailing] != 1 {
		t.Errorf("totals = %+v", rep.Totals)
	}
}

func TestDX1_Status_NoSpokesIsHealthy_Integration(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	rep, err := admin.Status(context.Background(), pool, admin.StatusOptions{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if rep.ExitCode != 0 || len(rep.Spokes) != 0 || rep.Spokes == nil {
		t.Errorf("report = %+v", rep)
	}
}
