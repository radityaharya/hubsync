//go:build integration

package store_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	tokenauth "hubsync/internal/auth"
	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/store"
	"hubsync/internal/testutil"
)

func execSQL(t *testing.T, ctx context.Context, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(ctx, query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func setupStoreDB(t *testing.T) (*pgxpool.Pool, context.Context) {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	execSQL(t, ctx, pool, `INSERT INTO hs_meta (key, value) VALUES
		('schema_version', '13'), ('config_version', '7')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil {
		t.Fatalf("register hub node: %v", err)
	}
	return pool, ctx
}

func addStoreNode(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id, status string, schemaVersion int, lastSeen *time.Time) {
	t.Helper()
	if err := admin.RegisterNodeWithToken(ctx, pool, id, "store", "token-"+id); err != nil {
		t.Fatalf("register node %s: %v", id, err)
	}
	if _, err := pool.Exec(ctx,
		`UPDATE hs_node SET status = $2, schema_version = $3, last_seen = $4 WHERE node_id = $1`,
		id, status, schemaVersion, lastSeen); err != nil {
		t.Fatalf("update node %s: %v", id, err)
	}
}

func addChannel(t *testing.T, ctx context.Context, pool *pgxpool.Pool, channel string) {
	t.Helper()
	execSQL(t, ctx, pool, `INSERT INTO hs_channel (channel) VALUES ($1)`, channel)
}

func addTableRoute(t *testing.T, ctx context.Context, pool *pgxpool.Pool, table, channel, fromGroup, toGroup string) {
	t.Helper()
	execSQL(t, ctx, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ($1, $2, 'row', ARRAY['id'])`, table, channel)
	execSQL(t, ctx, pool, `INSERT INTO hs_route (table_name, from_group, to_group)
		VALUES ($1, $2, $3)`, table, fromGroup, toGroup)
}

func seedChange(t *testing.T, ctx context.Context, pool *pgxpool.Pool, commitNo int64, channel, origin, table string, rowCount int, startedAt time.Time, pkJSON, rowJSON string) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed change: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', $1, true)`, strconv.FormatInt(commitNo, 10)); err != nil {
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config($1, $2, true)`, "hubsync.rows_"+channel, strconv.Itoa(rowCount)); err != nil {
		t.Fatalf("set row_count: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (channel, started_at) VALUES ($1, $2)`, channel, startedAt); err != nil {
		t.Fatalf("insert hs_txn: %v", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
		 VALUES ($1, $2, $3, 'I', $4::jsonb, $5::jsonb)`,
		channel, origin, table, pkJSON, rowJSON); err != nil {
		t.Fatalf("insert hs_outbox: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed change: %v", err)
	}
}

func addFailedBatch(t *testing.T, ctx context.Context, pool *pgxpool.Pool, peer, channel string, fromNo, toNo int64, rowCount, attempts int, lastError string, createdAt time.Time) uuid.UUID {
	t.Helper()
	id := uuid.New()
	execSQL(t, ctx, pool,
		`INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count,
		                       status, attempts, last_error, created_at)
		 VALUES ($1, $2, $3, $4, $5, 1, $6, 'failed', $7, $8, $9)`,
		id, peer, channel, fromNo, toNo, rowCount, attempts, lastError, createdAt)
	return id
}

func addCursor(t *testing.T, ctx context.Context, pool *pgxpool.Pool, peer, channel string, ackedNo int64) {
	t.Helper()
	execSQL(t, ctx, pool,
		`INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ($1, $2, $3)`,
		peer, channel, ackedNo)
}

func findRow(t *testing.T, rows []dto.SpokeRow, id string) dto.SpokeRow {
	t.Helper()
	for _, r := range rows {
		if r.ID == id {
			return r
		}
	}
	t.Fatalf("spoke %q missing from rows", id)
	return dto.SpokeRow{}
}

func TestD026_Store_StatesAndFleet_Integration(t *testing.T) {
	pool, ctx := setupStoreDB(t)
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}

	addChannel(t, ctx, pool, "trading")
	addTableRoute(t, ctx, pool, "public.sale", "trading", "hub", "store")
	seedChange(t, ctx, pool, 1, "trading", "hub", "public.sale", 3, t0.Add(-40*time.Second), `{"id":1}`, `{"id":1,"name":"x"}`)

	recent := t0.Add(-5 * time.Second)
	oldSeen := t0.Add(-120 * time.Second)
	addStoreNode(t, ctx, pool, "store-failing", "active", 13, &recent)
	addStoreNode(t, ctx, pool, "store-schema", "active", 12, &recent)
	addStoreNode(t, ctx, pool, "store-blocked", "blocked", 13, &recent)
	addStoreNode(t, ctx, pool, "store-disabled", "disabled", 13, &recent)
	addStoreNode(t, ctx, pool, "store-needs", "needs_load", 13, &recent)
	addStoreNode(t, ctx, pool, "store-loading", "loading", 13, &recent)
	addStoreNode(t, ctx, pool, "store-disconnected", "active", 13, &oldSeen)
	addStoreNode(t, ctx, pool, "store-never", "active", 13, nil)
	addStoreNode(t, ctx, pool, "store-behind", "active", 13, &recent)
	addStoreNode(t, ctx, pool, "store-insync", "active", 13, &recent)

	addFailedBatch(t, ctx, pool, "store-failing", "trading", 0, 1, 3, 10,
		"apply: postgres 23505 constraint sale_pkey", t0.Add(-time.Minute))

	for _, id := range []string{
		"store-failing", "store-schema", "store-blocked", "store-disabled",
		"store-needs", "store-loading", "store-disconnected", "store-never", "store-insync",
	} {
		addCursor(t, ctx, pool, id, "trading", 1)
	}

	st := store.New(pool, store.Options{Clock: fc})
	page, err := st.Spokes(ctx, dto.SpokeQuery{Limit: 100})
	if err != nil {
		t.Fatalf("Spokes: %v", err)
	}
	if page.Total != 10 || len(page.Rows) != 10 {
		t.Fatalf("Spokes Total/Rows = %d/%d, want 10/10", page.Total, len(page.Rows))
	}
	wantStates := map[string]string{
		"store-failing":      dto.StateFailing,
		"store-schema":       dto.StateSchemaBehind,
		"store-blocked":      dto.StateBlocked,
		"store-disabled":     dto.StateDisabled,
		"store-needs":        dto.StateNeedsLoad,
		"store-loading":      dto.StateLoading,
		"store-disconnected": dto.StateDisconnected,
		"store-never":        dto.StateDisconnected,
		"store-behind":       dto.StateBehind,
		"store-insync":       dto.StateInSync,
	}
	for id, want := range wantStates {
		r := findRow(t, page.Rows, id)
		if r.State != want {
			t.Errorf("%s state = %q, want %q (detail %q)", id, r.State, want, r.StateDetail)
		}
	}
	if r := findRow(t, page.Rows, "store-failing"); r.StateDetail != "can't apply 3 changes" {
		t.Errorf("failing detail = %q", r.StateDetail)
	}
	if r := findRow(t, page.Rows, "store-schema"); r.StateDetail != "schema v12, hub v13" {
		t.Errorf("schema detail = %q", r.StateDetail)
	}
	if r := findRow(t, page.Rows, "store-behind"); r.LagSeconds < 39.9 || r.LagSeconds > 40.1 || r.WaitingToSpoke != 3 || r.WaitingToHub != nil {
		t.Errorf("behind row = lag %v waiting %d/%v", r.LagSeconds, r.WaitingToSpoke, r.WaitingToHub)
	}
	if r := findRow(t, page.Rows, "store-insync"); r.LagSeconds != 0 || r.WaitingToSpoke != 0 || r.WaitingToHub != nil {
		t.Errorf("insync row = lag %v waiting %d/%v", r.LagSeconds, r.WaitingToSpoke, r.WaitingToHub)
	}
	if page.Fleet.Config.Version != 7 || page.Fleet.Config.Applied != nil ||
		page.Fleet.Config.Waiting != 0 || page.Fleet.Config.AppliedAt != nil {
		t.Errorf("fleet config = %+v, want version 7, unknown applied, 0 known waiting", page.Fleet.Config)
	}
	if page.Counts["all"] != 10 || page.Counts["failing"] != 1 || page.Counts["behind"] != 1 ||
		page.Counts["disconnected"] != 2 || page.Counts["old_agent"] != 0 {
		t.Errorf("counts = %v", page.Counts)
	}

	failingPage, err := st.Spokes(ctx, dto.SpokeQuery{Filter: "failing", Limit: 100})
	if err != nil {
		t.Fatalf("Spokes failing filter: %v", err)
	}
	if failingPage.Total != 1 || len(failingPage.Rows) != 1 || failingPage.Rows[0].ID != "store-failing" {
		t.Fatalf("failing filter = total %d rows %+v", failingPage.Total, failingPage.Rows)
	}

	snap, allRows, err := st.Fleet(ctx)
	if err != nil {
		t.Fatalf("Fleet: %v", err)
	}
	if len(snap.Spokes) != 10 || len(allRows) != 10 {
		t.Fatalf("Fleet sizes = %d/%d, want 10/10", len(snap.Spokes), len(allRows))
	}
	if snap.ConfigVersion != 7 || !snap.At.Equal(t0) {
		t.Errorf("snapshot at/version = %v/%d, want %v/7", snap.At, snap.ConfigVersion, t0)
	}
	var behindSample *dto.SpokeSample
	for i := range snap.Spokes {
		if snap.Spokes[i].ID == "store-behind" {
			behindSample = &snap.Spokes[i]
		}
	}
	if behindSample == nil {
		t.Fatal("store-behind missing from snapshot")
	}
	if behindSample.State != dto.StateBehind || behindSample.Zone != "default" ||
		behindSample.LagReceiveSeconds < 39.9 || behindSample.LagReceiveSeconds > 40.1 ||
		behindSample.LagSendSeconds != nil || behindSample.LagSeconds != behindSample.LagReceiveSeconds ||
		behindSample.WaitingToSpoke != 3 || behindSample.WaitingToHub != nil {
		t.Errorf("behind sample = %+v", behindSample)
	}
}

func TestD026_Store_NodeMetaDetailEventsAndToken_Integration(t *testing.T) {
	pool, ctx := setupStoreDB(t)
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	recent := t0.Add(-5 * time.Second)

	addStoreNode(t, ctx, pool, "store1", "active", 13, &recent)
	addStoreNode(t, ctx, pool, "store2", "active", 13, &recent)
	execSQL(t, ctx, pool, `INSERT INTO hs_meta (key, value) VALUES
		('node_meta:store2', '{"zone":"zone-c","tags":["pilot","ssd"]}'),
		('agent_version:store2', '1.2.3')`)
	tokenExpiry := t0.Add(24 * time.Hour)
	execSQL(t, ctx, pool, `INSERT INTO hs_meta (key, value) VALUES ($1, $2)`,
		tokenauth.PrevKey("store1"), tokenauth.FormatPrevious(make([]byte, 32), tokenExpiry))

	addChannel(t, ctx, pool, "trading")
	addChannel(t, ctx, pool, "catalog")
	addChannel(t, ctx, pool, "bothc")
	addTableRoute(t, ctx, pool, "public.sale", "trading", "hub", "store")
	addTableRoute(t, ctx, pool, "public.item", "catalog", "store", "hub")
	addTableRoute(t, ctx, pool, "public.shared", "bothc", "store", "store")

	seedChange(t, ctx, pool, 1, "trading", "hub", "public.sale", 1, t0.Add(-2*time.Second),
		`{"id":1}`, `{"id":1,"name":"secret-name","amount":12345678901234567890}`)
	batchID := addFailedBatch(t, ctx, pool, "store1", "trading", 0, 1, 3, 4,
		"apply: postgres 23505 constraint sale_pkey", t0.Add(-30*time.Second))
	execSQL(t, ctx, pool, `INSERT INTO hs_conflict_log
		(at, table_name, pk, origin, decision, local_row, incoming)
		VALUES ($1, 'public.sale', '{"id":1}'::jsonb, 'store1', 'incoming_won',
		        '{"id":1,"name":"old"}'::jsonb, '{"id":1,"name":"new"}'::jsonb)`, t0.Add(-10*time.Second))

	st := store.New(pool, store.Options{Clock: fc, TokenGrace: 24 * time.Hour})
	d, err := st.SpokeDetail(ctx, "store1")
	if err != nil {
		t.Fatalf("SpokeDetail store1: %v", err)
	}
	if d.Row.Zone != "default" || d.Row.AgentVersion != "unknown" || d.Row.SchemaVersion == nil || *d.Row.SchemaVersion != 13 {
		t.Errorf("store1 row = zone %q agent %q schema %v", d.Row.Zone, d.Row.AgentVersion, d.Row.SchemaVersion)
	}
	if d.Row.Tags == nil || len(d.Row.Tags) != 0 {
		t.Errorf("store1 tags = %#v, want non-nil empty", d.Row.Tags)
	}
	if d.Row.State != dto.StateFailing || d.Row.StateDetail != "can't apply 3 changes" {
		t.Errorf("state = %q/%q", d.Row.State, d.Row.StateDetail)
	}
	if d.Row.WaitingToHub != nil || d.Row.WaitingToSpoke != 1 {
		t.Errorf("waiting = %v/%d, want nil/1", d.Row.WaitingToHub, d.Row.WaitingToSpoke)
	}
	if d.ClockLimitSeconds != 2 || d.RTTMs != nil || d.ClockOffsetSeconds != nil || d.LagSince != nil || d.LagTrend != "flat" {
		t.Errorf("clock/rtt/lag metadata = %+v", d)
	}
	if d.LagSend == nil || len(d.LagSend) != 0 || d.LagReceive == nil || len(d.LagReceive) != 0 {
		t.Errorf("lag series must be non-nil empty: send=%#v receive=%#v", d.LagSend, d.LagReceive)
	}
	if d.Agent.UptimeSeconds != nil || d.Agent.DiskFreeBytes != nil || d.Agent.OutboxRows != nil {
		t.Errorf("agent health must be null: %+v", d.Agent)
	}
	if d.Failing == nil {
		t.Fatal("Failing is nil, want failed batch")
	}
	f := d.Failing
	if f.BatchID != batchID.String() || f.Channel != "trading" || f.Table != "public.sale" ||
		f.Attempts != 4 || f.MaxAttempts != 10 || f.QueuedBehind != 0 || f.SameErrorSpokes != 0 ||
		!f.Since.Equal(t0.Add(-30*time.Second)) {
		t.Errorf("Failing = %+v", f)
	}
	if f.Summary != "duplicate key in public.sale" || !strings.Contains(f.Error, "23505") {
		t.Errorf("Failing summary/error = %q / %q", f.Summary, f.Error)
	}
	if len(f.Compare) != 3 {
		t.Fatalf("Compare = %+v, want 3 columns", f.Compare)
	}
	byCol := map[string]dto.ColumnCompare{}
	for _, c := range f.Compare {
		byCol[c.Column] = c
		if c.LocalKnown || c.Differs || c.Local != "" {
			t.Errorf("compare column %s must be incoming only: %+v", c.Column, c)
		}
	}
	if c := byCol["name"]; c.Incoming != "secret-name" {
		t.Errorf("name incoming = %q", c.Incoming)
	}
	if c := byCol["amount"]; c.Incoming != "12345678901234567890" {
		t.Errorf("amount incoming = %q, numeric text changed", c.Incoming)
	}
	if byCol["id"].Incoming != "1" {
		t.Errorf("id incoming = %q", byCol["id"].Incoming)
	}

	if d.Token.PreviousValidUntil == nil || !d.Token.PreviousValidUntil.Equal(tokenExpiry) {
		t.Errorf("token previous_valid_until = %v, want %v", d.Token.PreviousValidUntil, tokenExpiry)
	}
	if d.Token.GraceSeconds == nil || *d.Token.GraceSeconds != (24*time.Hour).Seconds() {
		t.Errorf("token grace seconds = %v, want 86400", d.Token.GraceSeconds)
	}

	if len(d.Events) == 0 {
		t.Fatal("Events is empty")
	}
	var sawFailed, sawConflict bool
	for _, e := range d.Events {
		if strings.Contains(e.Message, batchID.String()) && strings.Contains(e.Message, "failed") && e.Level == "err" {
			sawFailed = true
		}
		if strings.Contains(e.Message, "public.sale") && strings.Contains(e.Message, "incoming_won") && e.Level == "wrn" {
			sawConflict = true
		}
	}
	if !sawFailed || !sawConflict {
		t.Errorf("events missing failed/conflict: %+v", d.Events)
	}

	queues := map[string]dto.Queue{}
	for _, q := range d.Queues {
		queues[q.Channel] = q
	}
	if len(queues) != 3 {
		t.Fatalf("queues = %+v, want 3 channels", d.Queues)
	}
	if q := queues["trading"]; q.Direction != "from hub" || q.State != "blocked" || q.Behind != 1 {
		t.Errorf("trading queue = %+v", q)
	}
	if q := queues["catalog"]; q.Direction != "to hub" || q.State != "idle" || q.Behind != 0 {
		t.Errorf("catalog queue = %+v", q)
	}
	if q := queues["bothc"]; q.Direction != "both" || q.State != "idle" || q.Behind != 0 {
		t.Errorf("bothc queue = %+v", q)
	}
	if !strings.Contains(d.QueueNote, "spoke-to-hub lag is reported by agents") {
		t.Errorf("QueueNote = %q", d.QueueNote)
	}
	if d.ChangesRecvToday != 3 || d.ChangesSentToday != nil {
		t.Errorf("changes today sent/recv = %v/%d, want nil/3", d.ChangesSentToday, d.ChangesRecvToday)
	}

	expired := t0.Add(-time.Hour)
	execSQL(t, ctx, pool, `INSERT INTO hs_meta (key, value) VALUES ($1, $2)`,
		tokenauth.PrevKey("store2"), tokenauth.FormatPrevious(make([]byte, 32), expired))
	d2, err := st.SpokeDetail(ctx, "store2")
	if err != nil {
		t.Fatalf("SpokeDetail store2: %v", err)
	}
	if d2.Row.Zone != "zone-c" || d2.Row.AgentVersion != "1.2.3" ||
		len(d2.Row.Tags) != 2 || d2.Row.Tags[0] != "pilot" || d2.Row.Tags[1] != "ssd" {
		t.Errorf("store2 row = %+v", d2.Row)
	}
	if d2.Failing != nil {
		t.Errorf("store2 Failing = %+v, want nil", d2.Failing)
	}
	if d2.Token.PreviousValidUntil == nil || !d2.Token.PreviousValidUntil.Equal(expired) ||
		d2.Token.GraceSeconds != nil {
		t.Errorf("store2 expired token = %+v, want expiry %v and nil grace", d2.Token, expired)
	}
	if d2.ChangesSentToday != nil || d2.Row.WaitingToHub != nil {
		t.Errorf("store2 unknown fields = sent %v waiting %v", d2.ChangesSentToday, d2.Row.WaitingToHub)
	}
	if _, err := st.SpokeDetail(ctx, "hub"); !errors.Is(err, dto.ErrNotFound) {
		t.Errorf("SpokeDetail(hub) err = %v, want ErrNotFound", err)
	}
	if _, err := st.SpokeDetail(ctx, "store404"); !errors.Is(err, dto.ErrNotFound) {
		t.Errorf("SpokeDetail(store404) err = %v, want ErrNotFound", err)
	}
}

func TestD026_Store_ErrorsGroupsAndConflicts_Integration(t *testing.T) {
	pool, ctx := setupStoreDB(t)
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	recent := t0.Add(-5 * time.Second)

	addChannel(t, ctx, pool, "trading")
	addTableRoute(t, ctx, pool, "public.sale", "trading", "hub", "store")
	seedChange(t, ctx, pool, 1, "trading", "hub", "public.sale", 1, t0.Add(-5*time.Second), `{"id":1}`, `{"id":1}`)

	const dupErr = "apply: postgres 23505 constraint sale_pkey"
	var batchIDs []uuid.UUID
	for i, name := range []string{"store-a", "store-b", "store-c"} {
		addStoreNode(t, ctx, pool, name, "active", 13, &recent)
		addCursor(t, ctx, pool, name, "trading", 1)
		id := addFailedBatch(t, ctx, pool, name, "trading", 0, 1, 1, 11,
			dupErr, t0.Add(-time.Duration(3-i)*time.Minute))
		batchIDs = append(batchIDs, id)
	}
	// Dead letters carry row JSON but the DTO exposes only its count.
	execSQL(t, ctx, pool, `INSERT INTO hs_dead_letter (at, batch_id, commit_no, error, rows) VALUES
		($1, $2, 1, $3, '[{"t":"public.sale","row":{"id":1}}]'::jsonb),
		($4, $5, 2, $3, '[{"t":"public.sale"},{"t":"public.sale_line"}]'::jsonb)`,
		t0.Add(-2*time.Minute), batchIDs[0], dupErr,
		t0.Add(-time.Minute), batchIDs[1])

	// Conflict rows: ids grow in insert order.
	insertConflict := func(at time.Time, table, origin, decision, localRow, incoming string) {
		t.Helper()
		execSQL(t, ctx, pool, `INSERT INTO hs_conflict_log
			(at, table_name, pk, origin, decision, local_row, incoming)
			VALUES ($1, $2, '{"id":1}'::jsonb, $3, $4, $5::jsonb, $6::jsonb)`,
			at, table, origin, decision, localRow, incoming)
	}
	localSale := `{"id":1,"name":"old","updated_at":"2026-01-01T00:00:00Z"}`
	incomingSale := `{"id":1,"name":"new","updated_at":"2026-01-02T00:00:00Z"}`
	insertConflict(t0.Add(-2*time.Hour), "public.sale", "store-a", "incoming_won", localSale, incomingSale)
	insertConflict(t0.Add(-30*time.Minute), "public.sale", "store-a", "local_won", localSale, incomingSale)
	insertConflict(t0.Add(-10*time.Minute), "public.sale", "store-b", "incoming_won", localSale, incomingSale)
	insertConflict(t0.Add(-5*time.Minute), "public.customer", "store-a", "local_won", `{"id":1}`, `{"id":2}`)
	insertConflict(t0.Add(-1*time.Minute), "public.sale", "store-a", "incoming_won", localSale, incomingSale)

	st := store.New(pool, store.Options{Clock: fc})

	errPage, err := st.Errors(ctx)
	if err != nil {
		t.Fatalf("Errors: %v", err)
	}
	if errPage.FailedBatchesTruncated {
		t.Error("FailedBatchesTruncated = true under cap, want false")
	}
	var group *dto.ErrorGroup
	for i := range errPage.Groups {
		g := &errPage.Groups[i]
		if g.Channel == "trading" && len(g.Spokes) == 3 {
			group = g
		}
	}
	if group == nil {
		t.Fatalf("no 3-spoke trading group in %+v", errPage.Groups)
	}
	if group.Kind != "apply_failed" || group.Count != 3 || group.Table != "public.sale" ||
		group.Title != "duplicate key in public.sale" {
		t.Errorf("group = %+v", group)
	}
	if len(group.Spokes) != 3 || group.Spokes[0] != "store-a" || group.Spokes[1] != "store-b" || group.Spokes[2] != "store-c" {
		t.Errorf("group spokes = %v", group.Spokes)
	}
	if !group.First.Equal(t0.Add(-3*time.Minute)) || !group.Last.Equal(t0.Add(-1*time.Minute)) {
		t.Errorf("group first/last = %v/%v", group.First, group.Last)
	}
	if !strings.Contains(group.Detail, "23505") || !strings.Contains(group.Detail, "sale_pkey") {
		t.Errorf("group detail = %q", group.Detail)
	}
	if len(errPage.DeadLetters) != 2 {
		t.Fatalf("dead letters = %+v, want 2", errPage.DeadLetters)
	}
	if errPage.DeadLetters[0].Rows != 2 || errPage.DeadLetters[1].Rows != 1 {
		t.Errorf("dead letter row counts = %d/%d, want 2/1 newest first", errPage.DeadLetters[0].Rows, errPage.DeadLetters[1].Rows)
	}
	if errPage.DeadLetters[0].CommitNo != 2 || !strings.Contains(errPage.DeadLetters[0].Error, "23505") {
		t.Errorf("dead letter = %+v", errPage.DeadLetters[0])
	}

	page, err := st.Conflicts(ctx, dto.ConflictQuery{Limit: 2})
	if err != nil {
		t.Fatalf("Conflicts page 1: %v", err)
	}
	if page.Total != 5 || len(page.Rows) != 2 || page.Next == 0 {
		t.Fatalf("page1 total/rows/next = %d/%d/%d", page.Total, len(page.Rows), page.Next)
	}
	if page.Rows[0].Table != "public.sale" || !page.Rows[0].At.Equal(t0.Add(-1*time.Minute)) {
		t.Errorf("page1 newest row = %+v", page.Rows[0])
	}
	if page.Rows[0].PK["id"] != "1" {
		t.Errorf("pk = %v", page.Rows[0].PK)
	}
	if len(page.Rows[0].Fields) != 2 || page.Rows[0].Fields[0].Column != "name" || page.Rows[0].Fields[1].Column != "updated_at" {
		t.Errorf("fields = %+v, want name and updated_at", page.Rows[0].Fields)
	}
	for _, f := range page.Rows[0].Fields {
		if !f.Differs || !f.LocalKnown {
			t.Errorf("conflict field must be Differs+LocalKnown: %+v", f)
		}
	}
	if page.Rows[0].Fields[0].Incoming != "new" || page.Rows[0].Fields[0].Local != "old" {
		t.Errorf("name field = %+v", page.Rows[0].Fields[0])
	}
	before := page.Next
	page2, err := st.Conflicts(ctx, dto.ConflictQuery{Limit: 2, Before: before})
	if err != nil {
		t.Fatalf("Conflicts page 2: %v", err)
	}
	if page2.Total != 5 || len(page2.Rows) != 2 || page2.Next == 0 || page2.Rows[0].ID >= before {
		t.Fatalf("page2 total/rows/next/id = %d/%d/%d/%d", page2.Total, len(page2.Rows), page2.Next, page2.Rows[0].ID)
	}
	page3, err := st.Conflicts(ctx, dto.ConflictQuery{Limit: 2, Before: page2.Next})
	if err != nil {
		t.Fatalf("Conflicts page 3: %v", err)
	}
	if len(page3.Rows) != 1 || page3.Next != 0 {
		t.Fatalf("page3 rows/next = %d/%d, want 1/0", len(page3.Rows), page3.Next)
	}

	filtered, err := st.Conflicts(ctx, dto.ConflictQuery{
		Table: "public.sale", Origin: "store-a", Range: dto.Range1h, Limit: 50,
	})
	if err != nil {
		t.Fatalf("Conflicts filtered: %v", err)
	}
	if filtered.Total != 2 || len(filtered.Rows) != 2 || filtered.Next != 0 {
		t.Fatalf("filtered total/rows/next = %d/%d/%d, want 2/2/0", filtered.Total, len(filtered.Rows), filtered.Next)
	}
	for _, r := range filtered.Rows {
		if r.Table != "public.sale" || r.Origin != "store-a" || r.At.Before(t0.Add(-time.Hour)) {
			t.Errorf("filtered row escaped filter: %+v", r)
		}
	}
	if _, err := st.Conflicts(ctx, dto.ConflictQuery{Range: dto.Range("2h")}); !errors.Is(err, dto.ErrInvalid) {
		t.Errorf("invalid range err = %v, want ErrInvalid", err)
	}
}

func TestD026_Store_Fleet500Spokes_Integration(t *testing.T) {
	pool, ctx := setupStoreDB(t)
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	for _, c := range []string{"trading", "catalog", "stocktake", "pricing", "customers", "orders"} {
		addChannel(t, ctx, pool, c)
	}
	execSQL(t, ctx, pool, `
		INSERT INTO hs_node (node_id, node_group, status, schema_version, last_seen)
		SELECT 'store-' || lpad(g::text, 3, '0'), 'store', 'active', 13, $1
		FROM generate_series(0, 499) g`, t0.Add(-5*time.Second))

	st := store.New(pool, store.Options{Clock: fc})
	start := time.Now()
	snap, rows, err := st.Fleet(ctx)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Fleet 500: %v", err)
	}
	t.Logf("Fleet 500 spokes x 6 channels took %s", elapsed)
	if len(snap.Spokes) != 500 || len(rows) != 500 {
		t.Fatalf("Fleet sizes = %d/%d, want 500/500", len(snap.Spokes), len(rows))
	}
	if elapsed > 500*time.Millisecond {
		t.Errorf("Fleet 500 spokes took %s, want under 500ms", elapsed)
	}
}
