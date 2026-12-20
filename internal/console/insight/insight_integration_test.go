//go:build integration

package insight_test

import (
	"context"
	"math"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/insight"
	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

type fakeFleet struct {
	mu   sync.Mutex
	snap dto.FleetSnapshot
	rows []dto.SpokeRow
}

func (f *fakeFleet) Fleet(ctx context.Context) (dto.FleetSnapshot, []dto.SpokeRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.snap, f.rows, nil
}

func snapshotFrom(at time.Time, cfg int64, rows []dto.SpokeRow) dto.FleetSnapshot {
	s := dto.FleetSnapshot{At: at, ConfigVersion: cfg}
	for _, r := range rows {
		s.Spokes = append(s.Spokes, dto.SpokeSample{
			ID:                r.ID,
			Zone:              r.Zone,
			State:             r.State,
			LagSeconds:        r.LagSeconds,
			LagSendSeconds:    nil,
			LagReceiveSeconds: r.LagSeconds,
			WaitingToHub:      r.WaitingToHub,
			WaitingToSpoke:    r.WaitingToSpoke,
		})
	}
	return s
}

func execSQL(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func TestConsoleInsight_Performance_Postgres(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	execSQL(t, pool, `DROP EXTENSION IF EXISTS pg_stat_statements`)

	// Noon UTC today keeps every synthetic timestamp inside the migrated daily partitions.
	now := time.Now().UTC().Truncate(24 * time.Hour).Add(12 * time.Hour)
	clk := &clock.Fake{T: now}

	// hs_txn rows for hourly buckets, rates and oldest-unsynced. Direct inserts
	// into hs_txn run the commit ticket at commit, which overwrites commit_no
	// and row_count from the transaction-local settings, so set both.
	addTxn := func(channel string, commitNo int64, rowCount int, at time.Time) {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin hs_txn insert: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', $1, true)`, strconv.FormatInt(commitNo, 10)); err != nil {
			t.Fatalf("set commit_no: %v", err)
		}
		if _, err := tx.Exec(ctx, `SELECT set_config($1, $2, true)`, "hubsync.rows_"+channel, strconv.Itoa(rowCount)); err != nil {
			t.Fatalf("set rows_%s: %v", channel, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (channel, started_at) VALUES ($1, $2)`, channel, at); err != nil {
			t.Fatalf("insert hs_txn: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit hs_txn insert: %v", err)
		}
	}
	addTxn("trading", 1, 100, now.Add(-2*time.Hour))
	addTxn("trading", 2, 50, now.Add(-30*time.Minute))
	addTxn("catalog", 3, 20, now.Add(-45*time.Minute))
	addTxn("trading", 5, 7, now.Add(-10*time.Minute))

	// hs_outbox rows for changes by table.
	for _, table := range []string{"public.product", "public.product", "public.customer"} {
		execSQL(t, pool,
			`INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
			 VALUES ('trading', 'store1', $1, 'I', '{}'::jsonb, '{}'::jsonb)`, table)
	}

	// hs_conflict_log rows for conflicts by table x zone.
	addConflict := func(at time.Time, origin string) {
		execSQL(t, pool,
			`INSERT INTO hs_conflict_log (at, table_name, pk, origin, decision, incoming)
			 VALUES ($1, 'public.customer', '{}'::jsonb, $2, 'incoming_won', '{}'::jsonb)`,
			at, origin)
	}
	addConflict(now.Add(-20*time.Minute), "store1")
	addConflict(now.Add(-15*time.Minute), "store1")
	addConflict(now.Add(-12*time.Minute), "store2")
	addConflict(now.Add(-11*time.Minute), "ghost")
	execSQL(t, pool,
		`INSERT INTO hs_meta (key, value) VALUES
		   ('node_meta:store1', '{"zone":"west"}'),
		   ('node_meta:store2', '{"zone":"east"}')
		 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)

	// hs_batch rows: one acked (rates out) and one failed (failing now + failing since).
	execSQL(t, pool,
		`INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, created_at, acked_at)
		 VALUES ($1, 'store1', 'trading', 0, 2, 2, 30, 'acked', $2, $2)`,
		uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f"), now.Add(-10*time.Minute))
	failedID := uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e60")
	execSQL(t, pool,
		`INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, last_error, created_at)
		 VALUES ($1, 'store1', 'catalog', 0, 1, 1, 1, 'failed',
		         'duplicate key value violates unique constraint "catalog_pkey"', $2)`,
		failedID, now.Add(-5*time.Minute))

	// Oldest unsynced: store1 has one unacked trading transaction 10 minutes old.
	execSQL(t, pool,
		`INSERT INTO hs_node (node_id, node_group, status, last_seen) VALUES ('store1', 'store', 'active', $1)`,
		now.Add(-2*time.Hour))
	execSQL(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading') ON CONFLICT DO NOTHING`)
	execSQL(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', 'trading', 2) ON CONFLICT DO NOTHING`)
	execSQL(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store1', 'catalog', 3) ON CONFLICT DO NOTHING`)

	offlineSeen := now.Add(-8 * 24 * time.Hour)
	onlineSeen := now.Add(-5 * time.Second)
	hubWaiting := int64(7)
	rows := []dto.SpokeRow{
		{ID: "store1", Zone: "west", State: dto.StateFailing, LagSeconds: 120, LastSeen: &offlineSeen, WaitingToHub: &hubWaiting},
		{ID: "store2", Zone: "east", State: dto.StateInSync, LagSeconds: 2, LastSeen: &onlineSeen},
	}
	fleet := &fakeFleet{snap: snapshotFrom(now, 7, rows), rows: rows}
	ins := insight.New(insight.Options{
		Pool:      pool,
		Fleet:     fleet,
		Clock:     clk,
		Build:     dto.Build{Version: "test", ConfigVersion: 7},
		LagTarget: 30 * time.Second,
		Config: insight.SettingsInput{
			Listen:        ":8443",
			ConsoleListen: "127.0.0.1:9090",
			ApplyWorkers:  16,
			OnRowError:    "block",
			MaxOutboxAge:  7 * 24 * time.Hour,
			TokenGrace:    24 * time.Hour,
		},
	})

	// Health and Settings against a real pool.
	if h := ins.Health(ctx); h.Hub != "ok" || h.Database != "ok" {
		t.Errorf("Health = %+v, want ok/ok", h)
	}
	sv, err := ins.Settings(ctx)
	if err != nil {
		t.Fatalf("Settings: %v", err)
	}
	if sv.MaxOutboxAgeSeconds != 7*24*3600 || sv.ApplyWorkers != 16 {
		t.Errorf("Settings = %+v", sv)
	}

	perf, err := ins.Performance(ctx, dto.Range24h)
	if err != nil {
		t.Fatalf("Performance: %v", err)
	}
	if perf.DB.Source == "" || !strings.Contains(perf.DB.Source, "pg_stat_statements not installed") {
		t.Errorf("DB.Source = %q, want pg_stat_statements not installed", perf.DB.Source)
	}
	if len(perf.DB.Statements) != 0 {
		t.Errorf("Statements = %+v, want empty", perf.DB.Statements)
	}
	if perf.DB.CacheHit == nil {
		t.Error("DB.CacheHit = nil, want measured cache hit ratio")
	}

	// Changes by hour: columns cover 24h, rows are channels.
	hour10 := now.Add(-2 * time.Hour).Format(time.RFC3339)
	hour11 := now.Add(-1 * time.Hour).Format(time.RFC3339)
	colIndex := map[string]int{}
	for i, c := range perf.ChangesByHour.Columns {
		colIndex[c] = i
	}
	idx10, ok10 := colIndex[hour10]
	idx11, ok11 := colIndex[hour11]
	if !ok10 || !ok11 {
		t.Fatalf("missing hour columns %q/%q in %v", hour10, hour11, perf.ChangesByHour.Columns)
	}
	tradingRow := findHeatRow(t, perf.ChangesByHour, "trading")
	catalogRow := findHeatRow(t, perf.ChangesByHour, "catalog")
	if tradingRow.Values[idx10] != 100 {
		t.Errorf("trading hour10 = %d, want 100", tradingRow.Values[idx10])
	}
	if tradingRow.Values[idx11] != 57 {
		t.Errorf("trading hour11 = %d, want 57 (50 + 7)", tradingRow.Values[idx11])
	}
	if catalogRow.Values[idx11] != 20 {
		t.Errorf("catalog hour11 = %d, want 20", catalogRow.Values[idx11])
	}
	if tradingRow.Total != 157 || catalogRow.Total != 20 || perf.ChangesByHour.Total != 177 {
		t.Errorf("hour totals trading=%d catalog=%d heat=%d", tradingRow.Total, catalogRow.Total, perf.ChangesByHour.Total)
	}
	if perf.ChangesByHour.Insight == "" {
		t.Error("ChangesByHour.Insight empty")
	}

	// Changes by table from hs_outbox.
	tableCounts := map[string]int{}
	for _, b := range perf.ChangesByTable {
		tableCounts[b.Label] = b.Count
	}
	if tableCounts["public.product"] != 2 || tableCounts["public.customer"] != 1 {
		t.Errorf("ChangesByTable = %+v", perf.ChangesByTable)
	}

	// Conflicts by table x zone.
	zoneCol := map[string]int{}
	for i, c := range perf.Conflicts.Columns {
		zoneCol[c] = i
	}
	confRow := findHeatRow(t, perf.Conflicts, "public.customer")
	if confRow.Values[zoneCol["default"]] != 1 || confRow.Values[zoneCol["east"]] != 1 || confRow.Values[zoneCol["west"]] != 2 {
		t.Errorf("conflict row = %+v columns %v", confRow, perf.Conflicts.Columns)
	}
	if perf.Conflicts.Total != 4 {
		t.Errorf("Conflicts.Total = %d, want 4", perf.Conflicts.Total)
	}
	if !strings.Contains(perf.Conflicts.Insight, "give one zone ownership or split records by spoke") {
		t.Errorf("Conflicts.Insight = %q, want ownership advice for >30%% zone share", perf.Conflicts.Insight)
	}

	// Capacity retention uses the oldest offline spoke from the fleet snapshot.
	var retention *dto.CapacityItem
	for i := range perf.Capacity {
		if perf.Capacity[i].Key == "retention" {
			retention = &perf.Capacity[i]
		}
	}
	if retention == nil {
		t.Fatalf("missing retention capacity item: %+v", perf.Capacity)
	}
	if !strings.Contains(retention.Note, "store1") {
		t.Errorf("retention note = %q, want oldest offline spoke store1", retention.Note)
	}
	if retention.Ratio != 1 || retention.Level != "warn" {
		t.Errorf("retention = %+v, want ratio 1 level warn for 8d offline vs 7d limit", retention)
	}

	// Overview for 1h: oldest unsynced, failing since, failing items, rates.
	ov, err := ins.Overview(ctx, dto.Range1h)
	if err != nil {
		t.Fatalf("Overview: %v", err)
	}
	if ov.Tiles.FailingSince == nil || !ov.Tiles.FailingSince.Equal(now.Add(-5*time.Minute)) {
		t.Errorf("FailingSince = %v, want %v", ov.Tiles.FailingSince, now.Add(-5*time.Minute))
	}
	if ov.Tiles.OldestUnsynced.Spoke != "store1" || !ov.Tiles.OldestUnsynced.Offline {
		t.Errorf("OldestUnsynced = %+v, want store1 offline", ov.Tiles.OldestUnsynced)
	}
	if math.Abs(ov.Tiles.OldestUnsynced.Seconds-600) > 1 {
		t.Errorf("OldestUnsynced.Seconds = %v, want ~600", ov.Tiles.OldestUnsynced.Seconds)
	}
	var failedItem *dto.FailingItem
	for i := range ov.Failing {
		if ov.Failing[i].Kind == "apply_failed" {
			failedItem = &ov.Failing[i]
		}
	}
	if failedItem == nil {
		t.Fatalf("missing apply_failed item: %+v", ov.Failing)
	}
	if failedItem.BatchID != failedID.String() {
		t.Errorf("failing item batch = %q, want %q", failedItem.BatchID, failedID.String())
	}
	if len(failedItem.Spokes) != 1 || failedItem.Spokes[0] != "store1" {
		t.Errorf("failing item spokes = %v", failedItem.Spokes)
	}
	if !strings.Contains(failedItem.Detail, "catalog_pkey") {
		t.Errorf("failing item detail = %q", failedItem.Detail)
	}

	// Rates: 50 (trading at -30m) + 20 (catalog at -45m) + 7 (-10m) in; 30 out.
	if math.Abs(ov.Rates.InPerSecond-77.0/3600) > 1e-6 {
		t.Errorf("InPerSecond = %v, want %v", ov.Rates.InPerSecond, 77.0/3600)
	}
	if math.Abs(ov.Rates.OutPerSecond-30.0/3600) > 1e-6 {
		t.Errorf("OutPerSecond = %v, want %v", ov.Rates.OutPerSecond, 30.0/3600)
	}
	if len(ov.Rates.In) == 0 || len(ov.Rates.Out) == 0 {
		t.Fatal("empty rates series")
	}
	inAt := findPoint(ov.Rates.In, now.Add(-30*time.Minute).Unix())
	if inAt == nil || math.Abs(inAt.V-50.0/60) > 1e-6 {
		t.Errorf("In point at -30m = %v, want %v", inAt, 50.0/60)
	}
	outAt := findPoint(ov.Rates.Out, now.Add(-10*time.Minute).Unix())
	if outAt == nil || math.Abs(outAt.V-30.0/60) > 1e-6 {
		t.Errorf("Out point at -10m = %v, want %v", outAt, 30.0/60)
	}
	if math.Abs(ov.Rates.PeakIn-50.0/60) > 1e-6 || math.Abs(ov.Rates.PeakOut-30.0/60) > 1e-6 {
		t.Errorf("peaks in=%v out=%v", ov.Rates.PeakIn, ov.Rates.PeakOut)
	}

	// Hub health from Postgres.
	if ov.Hub.ApplyWorkersTotal != 16 {
		t.Errorf("ApplyWorkersTotal = %d, want 16", ov.Hub.ApplyWorkersTotal)
	}
	if ov.Hub.DBConnections <= 0 || ov.Hub.DBMaxConnections <= 0 {
		t.Errorf("DB connections = %d/%d", ov.Hub.DBConnections, ov.Hub.DBMaxConnections)
	}
	if ov.Hub.OutboxBytes <= 0 || ov.Hub.OutboxDaysKept < 4 {
		t.Errorf("outbox storage bytes=%d days=%d", ov.Hub.OutboxBytes, ov.Hub.OutboxDaysKept)
	}
	if ov.Hub.DiskUsedBytes != nil || ov.Hub.DiskTotalBytes != nil || ov.Hub.StandbyLagSeconds != nil {
		t.Errorf("unmeasured hub fields should be nil: %+v", ov.Hub)
	}
	if ov.Hub.Primary == "" {
		t.Error("Hub.Primary empty")
	}
}

func TestConsoleInsight_Performance_PgStatStatementsAbsent(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	execSQL(t, pool, `DROP EXTENSION IF EXISTS pg_stat_statements`)
	now := time.Now().UTC().Truncate(24 * time.Hour).Add(12 * time.Hour)
	rows := []dto.SpokeRow{{ID: "store1", State: dto.StateInSync, LagSeconds: 1}}
	fleet := &fakeFleet{snap: snapshotFrom(now, 1, rows), rows: rows}
	ins := insight.New(insight.Options{
		Pool:  pool,
		Fleet: fleet,
		Clock: &clock.Fake{T: now},
		Config: insight.SettingsInput{
			ApplyWorkers: 4,
			MaxOutboxAge: 7 * 24 * time.Hour,
		},
		LagTarget: 30 * time.Second,
	})
	perf, err := ins.Performance(ctx, dto.Range1h)
	if err != nil {
		t.Fatalf("Performance: %v", err)
	}
	if perf.DB.Statements == nil || len(perf.DB.Statements) != 0 {
		t.Errorf("Statements = %#v, want empty non-nil slice", perf.DB.Statements)
	}
	if !strings.Contains(perf.DB.Source, "pg_stat_statements not installed") {
		t.Errorf("DB.Source = %q, want mention of pg_stat_statements not installed", perf.DB.Source)
	}
	if perf.DB.StatementsNote != "pg_stat_statements not installed" {
		t.Errorf("DB.StatementsNote = %q, want pg_stat_statements not installed", perf.DB.StatementsNote)
	}
}

func TestConsoleInsight_ChangesByHour_NonWholeHourTimeZone(t *testing.T) {
	ctx := context.Background()
	base := testutil.NewMigratedDB(t, "hub")
	now := time.Date(2026, 12, 18, 12, 45, 0, 0, time.UTC)
	execSQL(t, base, `SELECT hs_ensure_partitions($1::date, 2)`, now.Add(-24*time.Hour).Format("2006-01-02"))
	tx, err := base.Begin(ctx)
	if err != nil {
		t.Fatalf("begin hs_txn insert: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', '1', true)`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.rows_trading', '42', true)`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("set rows_trading: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (day, channel, started_at) VALUES ($1::date, 'trading', $2)`,
		now.Format("2006-01-02"), now.Add(-2*time.Hour)); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("insert hs_txn: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit hs_txn: %v", err)
	}

	// Reconnect with a half-hour offset TimeZone (Asia/Kolkata, UTC+05:30).
	dsn := testutil.DSN(t, base) + "&TimeZone=Asia/Kolkata"
	tzPool, err := db.NewPool(ctx, dsn, db.PoolOptions{WithoutStage: true})
	if err != nil {
		t.Fatalf("NewPool Asia/Kolkata: %v", err)
	}
	defer tzPool.Close()

	rows := []dto.SpokeRow{{ID: "store1", State: dto.StateInSync, LagSeconds: 1}}
	fleet := &fakeFleet{snap: snapshotFrom(now, 1, rows), rows: rows}
	ins := insight.New(insight.Options{
		Pool:      tzPool,
		Fleet:     fleet,
		Clock:     &clock.Fake{T: now},
		Config:    insight.SettingsInput{ApplyWorkers: 4, MaxOutboxAge: 7 * 24 * time.Hour},
		LagTarget: 30 * time.Second,
	})
	perf, err := ins.Performance(ctx, dto.Range24h)
	if err != nil {
		t.Fatalf("Performance: %v", err)
	}
	tr := findHeatRow(t, perf.ChangesByHour, "trading")
	var sum int64
	for _, v := range tr.Values {
		sum += v
	}
	if sum != 42 {
		t.Fatalf("trading heatmap sum under Asia/Kolkata = %d, want 42 (values=%v)", sum, tr.Values)
	}
}

func findHeatRow(t *testing.T, h dto.Heat, name string) dto.HeatRow {
	t.Helper()
	for _, r := range h.Rows {
		if r.Name == name {
			return r
		}
	}
	t.Fatalf("heat row %q not found in %+v", name, h)
	return dto.HeatRow{}
}

func findPoint(points []dto.Point, t int64) *dto.Point {
	for i := range points {
		if points[i].T == t {
			return &points[i]
		}
	}
	return nil
}
