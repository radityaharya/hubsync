//go:build integration

package ops_test

import (
	"context"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/ops"
	"hubsync/internal/janitor"
)

func lifecycleSeedDay(t *testing.T, pool *pgxpool.Pool, day time.Time, channel string, commitNo int64, rows int) {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `SELECT hs_ensure_partitions($1::date, 1)`, day); err != nil {
		t.Fatalf("ensure partitions: %v", err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', $1, true)`,
		strconv.FormatInt(commitNo, 10)); err != nil {
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.rows_' || $1, $2, true)`,
		channel, strconv.Itoa(rows)); err != nil {
		t.Fatalf("set rows: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_outbox (day, channel, origin, table_name, op, pk, row_data)
		SELECT $1::date, $2, 'store-1', 'public.items', 'I',
		       jsonb_build_object('id', g), jsonb_build_object('id', g, 'v', g)
		FROM generate_series(1, $3::int) g`, day, channel, rows); err != nil {
		t.Fatalf("seed hs_outbox: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_txn (day, channel, row_count) VALUES ($1::date, $2, $3)`,
		day, channel, rows); err != nil {
		t.Fatalf("seed hs_txn: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed: %v", err)
	}
}

func lifecycleRelationExists(t *testing.T, pool *pgxpool.Pool, name string) bool {
	t.Helper()
	var ok bool
	if err := pool.QueryRow(context.Background(),
		`SELECT to_regclass($1) IS NOT NULL`, "public."+name).Scan(&ok); err != nil {
		t.Fatalf("to_regclass(%s): %v", name, err)
	}
	return ok
}

// TestPausePurgeResume_PausedNodeUnackedDataNotLost reproduces the loss where
// the janitor purged a paused (disabled) node's unacked partition because the
// purge floor only counted active peers, and resume then declared the node
// active so its cursor jumped past the missing data.
func TestPausePurgeResume_PausedNodeUnackedDataNotLost(t *testing.T) {
	f := newFixture(t, ops.Options{})
	ctx := context.Background()
	if _, err := f.ops.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: "store-1"}, ""); err != nil {
		t.Fatalf("CreateSpoke: %v", err)
	}
	if _, err := f.pool.Exec(ctx, `UPDATE hs_node SET status = 'active' WHERE node_id = 'store-1'`); err != nil {
		t.Fatalf("activate node: %v", err)
	}
	if _, err := f.pool.Exec(ctx, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store-1', 'trading', 9)`); err != nil {
		t.Fatalf("seed cursor: %v", err)
	}
	if err := f.ops.PauseSpoke(ctx, "bob", "store-1"); err != nil {
		t.Fatalf("PauseSpoke: %v", err)
	}

	base := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	day := base.AddDate(0, 0, -2)
	lifecycleSeedDay(t, f.pool, day, "trading", 10, 3)

	j, err := janitor.New(janitor.Options{
		Pool:       f.pool,
		Clock:      &clock.Fake{T: base},
		Logger:     slog.New(slog.NewTextHandler(discardWriter{}, nil)),
		DaysAhead:  3,
		LocalGroup: "hub",
	})
	if err != nil {
		t.Fatalf("janitor.New: %v", err)
	}
	dropped, retained, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions: %v", err)
	}
	key := day.Format("2006-01-02")
	for _, d := range dropped {
		if d == key {
			t.Fatalf("janitor dropped paused node's unacked day %s", key)
		}
	}
	if got := retained[key]; got != "unacked:trading:store-1" {
		t.Fatalf("Retained[%s] = %q, want unacked:trading:store-1 (dropped=%v)", key, got, dropped)
	}
	for _, tbl := range []string{"hs_txn", "hs_outbox"} {
		if !lifecycleRelationExists(t, f.pool, tbl+"_"+day.Format("20060102")) {
			t.Fatalf("partition %s_%s missing after purge", tbl, day.Format("20060102"))
		}
	}

	if err := f.ops.ResumeSpoke(ctx, "bob", "store-1"); err != nil {
		t.Fatalf("ResumeSpoke: %v", err)
	}
	var status string
	if err := f.pool.QueryRow(ctx, `SELECT status FROM hs_node WHERE node_id = 'store-1'`).Scan(&status); err != nil {
		t.Fatalf("read status: %v", err)
	}
	if status != "active" {
		t.Fatalf("status after resume = %q, want active (cursor still covers retained data)", status)
	}
	var acked int64
	if err := f.pool.QueryRow(ctx,
		`SELECT acked_no FROM hs_cursor WHERE peer = 'store-1' AND channel = 'trading'`).Scan(&acked); err != nil {
		t.Fatalf("read cursor: %v", err)
	}
	if acked != 9 {
		t.Fatalf("cursor after resume = %d, want unchanged 9", acked)
	}
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }

func TestResumeSpoke_CursorBehindOldestRetainedSetsNeedsLoad(t *testing.T) {
	f := newFixture(t, ops.Options{})
	ctx := context.Background()
	if _, err := f.ops.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: "store-1"}, ""); err != nil {
		t.Fatalf("CreateSpoke: %v", err)
	}
	if _, err := f.pool.Exec(ctx, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store-1', 'trading', 5)`); err != nil {
		t.Fatalf("seed cursor: %v", err)
	}
	day := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
	lifecycleSeedDay(t, f.pool, day, "trading", 10, 1)
	if err := f.ops.PauseSpoke(ctx, "bob", "store-1"); err != nil {
		t.Fatalf("PauseSpoke: %v", err)
	}
	if err := f.ops.ResumeSpoke(ctx, "bob", "store-1"); err != nil {
		t.Fatalf("ResumeSpoke: %v", err)
	}
	var status string
	if err := f.pool.QueryRow(ctx, `SELECT status FROM hs_node WHERE node_id = 'store-1'`).Scan(&status); err != nil {
		t.Fatalf("read status: %v", err)
	}
	if status != "needs_load" {
		t.Fatalf("status after resume with cursor gap = %q, want needs_load", status)
	}
}

func TestRemoveSpoke_DeletesAllNodeScopedMetaKeys(t *testing.T) {
	f := newFixture(t, ops.Options{})
	ctx := context.Background()
	for _, id := range []string{"store-rm", "store-keep"} {
		if _, err := f.ops.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: id}, ""); err != nil {
			t.Fatalf("CreateSpoke(%s): %v", id, err)
		}
		for _, k := range []string{
			"telemetry:" + id,
			"agent_version:" + id,
			"push_error:" + id,
			"push_skipped:" + id,
			"epoch_floor:" + id,
		} {
			if _, err := f.pool.Exec(ctx, `INSERT INTO hs_meta (key, value) VALUES ($1, '{}') ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`, k); err != nil {
				t.Fatalf("seed %s: %v", k, err)
			}
		}
	}
	if err := f.ops.PauseSpoke(ctx, "bob", "store-rm"); err != nil {
		t.Fatalf("PauseSpoke: %v", err)
	}
	if err := f.ops.RemoveSpoke(ctx, "bob", "store-rm", true); err != nil {
		t.Fatalf("RemoveSpoke: %v", err)
	}
	var leftover int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM hs_meta WHERE key LIKE '%:store-rm'`).Scan(&leftover); err != nil {
		t.Fatalf("count leftover meta: %v", err)
	}
	if leftover != 0 {
		t.Fatalf("leftover hs_meta keys for removed spoke = %d, want 0", leftover)
	}
	var kept int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM hs_meta WHERE key LIKE '%:store-keep'`).Scan(&kept); err != nil {
		t.Fatalf("count kept meta: %v", err)
	}
	if kept < 5 {
		t.Fatalf("kept hs_meta keys for store-keep = %d, want >= 5", kept)
	}
}

func TestResumeSpoke_ChecksStoreRoutedChannelsWithoutCursor(t *testing.T) {
	tests := []struct {
		name           string
		promoRoute     string // "store_enabled", "store_disabled", "hub_only"
		promoWatermark string // "" means absent
		wantStatus     string
	}{
		{
			name:           "store_routed_purged_needs_load",
			promoRoute:     "store_enabled",
			promoWatermark: "5",
			wantStatus:     "needs_load",
		},
		{
			name:           "store_routed_watermark_absent_active",
			promoRoute:     "store_enabled",
			promoWatermark: "",
			wantStatus:     "active",
		},
		{
			name:           "store_routed_watermark_zero_active",
			promoRoute:     "store_enabled",
			promoWatermark: "0",
			wantStatus:     "active",
		},
		{
			name:           "disabled_store_route_purged_active",
			promoRoute:     "store_disabled",
			promoWatermark: "5",
			wantStatus:     "active",
		},
		{
			name:           "hub_only_route_purged_active",
			promoRoute:     "hub_only",
			promoWatermark: "5",
			wantStatus:     "active",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, ops.Options{})
			ctx := context.Background()
			if _, err := f.ops.CreateSpoke(ctx, "alice", dto.NewSpokeRequest{ID: "store-1"}, ""); err != nil {
				t.Fatalf("CreateSpoke: %v", err)
			}
			if _, err := f.pool.Exec(ctx, `
				INSERT INTO hs_channel (channel) VALUES ('catalog'), ('promo')
				ON CONFLICT (channel) DO NOTHING`); err != nil {
				t.Fatalf("seed channels: %v", err)
			}
			if _, err := f.pool.Exec(ctx, `
				INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
				VALUES ('public.items', 'catalog', 'row', ARRAY['id']),
				       ('public.promos', 'promo', 'row', ARRAY['id'])`); err != nil {
				t.Fatalf("seed tables: %v", err)
			}
			if _, err := f.pool.Exec(ctx, `
				INSERT INTO hs_route (table_name, from_group, to_group, enabled)
				VALUES ('public.items', 'hub', 'store', true)`); err != nil {
				t.Fatalf("seed catalog route: %v", err)
			}
			switch tc.promoRoute {
			case "store_enabled":
				if _, err := f.pool.Exec(ctx, `
					INSERT INTO hs_route (table_name, from_group, to_group, enabled)
					VALUES ('public.promos', 'hub', 'store', true)`); err != nil {
					t.Fatalf("seed promo route: %v", err)
				}
			case "store_disabled":
				if _, err := f.pool.Exec(ctx, `
					INSERT INTO hs_route (table_name, from_group, to_group, enabled)
					VALUES ('public.promos', 'hub', 'store', false)`); err != nil {
					t.Fatalf("seed promo route: %v", err)
				}
			case "hub_only":
				if _, err := f.pool.Exec(ctx, `
					INSERT INTO hs_route (table_name, from_group, to_group, enabled)
					VALUES ('public.promos', 'store', 'hub', true)`); err != nil {
					t.Fatalf("seed promo route: %v", err)
				}
			default:
				t.Fatalf("unknown promoRoute %q", tc.promoRoute)
			}
			if _, err := f.pool.Exec(ctx, `
				INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store-1', 'catalog', 10)`); err != nil {
				t.Fatalf("seed cursor: %v", err)
			}
			if _, err := f.pool.Exec(ctx, `
				INSERT INTO hs_meta (key, value) VALUES ('purge_watermark', '1')`); err != nil {
				t.Fatalf("seed purge_watermark: %v", err)
			}
			if tc.promoWatermark != "" {
				if _, err := f.pool.Exec(ctx, `
					INSERT INTO hs_meta (key, value) VALUES ('purge_watermark:promo', $1)`, tc.promoWatermark); err != nil {
					t.Fatalf("seed purge_watermark:promo: %v", err)
				}
			}
			if err := f.ops.PauseSpoke(ctx, "bob", "store-1"); err != nil {
				t.Fatalf("PauseSpoke: %v", err)
			}
			if err := f.ops.ResumeSpoke(ctx, "bob", "store-1"); err != nil {
				t.Fatalf("ResumeSpoke: %v", err)
			}
			var status string
			if err := f.pool.QueryRow(ctx, `SELECT status FROM hs_node WHERE node_id = 'store-1'`).Scan(&status); err != nil {
				t.Fatalf("read status: %v", err)
			}
			if status != tc.wantStatus {
				t.Fatalf("status after resume = %q, want %q", status, tc.wantStatus)
			}
		})
	}
}
