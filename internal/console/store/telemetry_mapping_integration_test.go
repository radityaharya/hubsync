//go:build integration

package store_test

import (
	"encoding/json"
	"testing"
	"time"

	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/store"
)

func TestD027_Store_TelemetryMappings_Integration(t *testing.T) {
	pool, ctx := setupStoreDB(t)
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	recent := t0.Add(-5 * time.Second)

	addChannel(t, ctx, pool, "trading")
	addChannel(t, ctx, pool, "catalog")
	addTableRoute(t, ctx, pool, "public.sale", "trading", "hub", "store")
	addTableRoute(t, ctx, pool, "public.item", "catalog", "store", "hub")
	addStoreNode(t, ctx, pool, "store1", "active", 13, &recent)
	addStoreNode(t, ctx, pool, "store2", "active", 13, &recent)
	addCursor(t, ctx, pool, "store1", "catalog", 0)

	// 4 hub-to-spoke rows waiting on trading for store1.
	seedChange(t, ctx, pool, 1, "trading", "hub", "public.sale", 4, t0.Add(-30*time.Second), `{"id":1}`, `{"id":1}`)

	telemetry := map[string]any{
		"at":                    t0.Add(-5 * time.Second).UTC().Format(time.RFC3339Nano),
		"uptime_s":              90,
		"disk_free_bytes":       500,
		"disk_total_bytes":      1000,
		"db_bytes":              4096,
		"outbox_rows":           12,
		"outbox_oldest_age_s":   172800,
		"capture_mean_ms":       1.5,
		"memory_bytes":          2048,
		"goroutines":            42,
		"oldest_open_txn_age_s": 7,
		"compression":           "zstd",
		"rtt_ms":                3400,
		"retries":               3,
		"timeouts":              1,
		"sent_today_rows":       200,
		"received_today_rows":   20,
		"backlog_rows":          55,
		"backlog_txns":          5,
		"lag": map[string]any{
			"trading": map[string]any{"pending_txns": 9, "oldest_age_s": 2},
			"catalog": map[string]any{"pending_txns": 7, "oldest_age_s": 65},
		},
	}
	raw, err := json.Marshal(telemetry)
	if err != nil {
		t.Fatalf("marshal telemetry: %v", err)
	}
	execSQL(t, ctx, pool, `INSERT INTO hs_meta (key, value) VALUES
		('telemetry:store1', $1),
		('agent_version:store1', '1.4.2')`, string(raw))

	st := store.New(pool, store.Options{Clock: fc})

	page, err := st.Spokes(ctx, dto.SpokeQuery{Limit: 100})
	if err != nil {
		t.Fatalf("Spokes: %v", err)
	}
	r1 := findRow(t, page.Rows, "store1")
	if r1.WaitingToHub == nil || *r1.WaitingToHub != 55 {
		t.Errorf("store1 waiting_to_hub = %v, want 55", r1.WaitingToHub)
	}
	if r1.AgentVersion != "1.4.2" {
		t.Errorf("store1 agent version = %q, want 1.4.2", r1.AgentVersion)
	}
	if r1.State != dto.StateSlowLink || r1.StateDetail != "slow link, rtt 3.4s" {
		t.Errorf("store1 state = %q/%q, want slow_link rtt 3.4s", r1.State, r1.StateDetail)
	}
	r2 := findRow(t, page.Rows, "store2")
	if r2.WaitingToHub != nil || r2.AgentVersion != "unknown" {
		t.Errorf("store2 waiting/agent = %v/%q, want nil/unknown", r2.WaitingToHub, r2.AgentVersion)
	}

	snap, _, err := st.Fleet(ctx)
	if err != nil {
		t.Fatalf("Fleet: %v", err)
	}
	var sample1, sample2 *dto.SpokeSample
	for i := range snap.Spokes {
		switch snap.Spokes[i].ID {
		case "store1":
			sample1 = &snap.Spokes[i]
		case "store2":
			sample2 = &snap.Spokes[i]
		}
	}
	if sample1 == nil || sample2 == nil {
		t.Fatalf("missing samples in %+v", snap.Spokes)
	}
	if sample1.WaitingToHub == nil || *sample1.WaitingToHub != 55 {
		t.Errorf("store1 sample waiting_to_hub = %v, want 55", sample1.WaitingToHub)
	}
	if sample1.LagSendSeconds == nil || *sample1.LagSendSeconds != 65 {
		t.Errorf("store1 sample lag_send = %v, want 65", sample1.LagSendSeconds)
	}
	if sample1.LagReceiveSeconds < 29.9 || sample1.LagReceiveSeconds > 30.1 {
		t.Errorf("store1 sample lag_receive = %v, want ~30", sample1.LagReceiveSeconds)
	}
	if sample1.LagSeconds != 65 {
		t.Errorf("store1 sample lag total = %v, want worst of 30/65", sample1.LagSeconds)
	}
	if sample2.WaitingToHub != nil || sample2.LagSendSeconds != nil {
		t.Errorf("store2 sample waiting/send = %v/%v, want nil/nil", sample2.WaitingToHub, sample2.LagSendSeconds)
	}

	d1, err := st.SpokeDetail(ctx, "store1")
	if err != nil {
		t.Fatalf("SpokeDetail store1: %v", err)
	}
	if d1.RTTMs == nil || *d1.RTTMs != 3400 {
		t.Errorf("store1 RTTMs = %v, want 3400", d1.RTTMs)
	}
	if d1.ClockOffsetSeconds != nil {
		t.Errorf("store1 ClockOffsetSeconds = %v, want nil", *d1.ClockOffsetSeconds)
	}
	if d1.ChangesSentToday == nil || *d1.ChangesSentToday != 200 {
		t.Errorf("store1 ChangesSentToday = %v, want 200", d1.ChangesSentToday)
	}
	if d1.ChangesRecvToday != 0 {
		t.Errorf("store1 ChangesRecvToday = %d, want hub-side 0", d1.ChangesRecvToday)
	}
	if d1.Retries == nil || *d1.Retries != 3 || d1.Timeouts == nil || *d1.Timeouts != 1 {
		t.Errorf("store1 retries/timeouts = %v/%v, want 3/1", d1.Retries, d1.Timeouts)
	}
	wantAt := t0.Add(-5 * time.Second)
	if d1.TelemetryAt == nil || !d1.TelemetryAt.Equal(wantAt) {
		t.Errorf("store1 telemetry_at = %v, want %v", d1.TelemetryAt, wantAt)
	}
	a := d1.Agent
	checkF := func(name string, got *float64, want float64) {
		t.Helper()
		if got == nil || *got != want {
			t.Errorf("agent %s = %v, want %v", name, got, want)
		}
	}
	checkI := func(name string, got *int64, want int64) {
		t.Helper()
		if got == nil || *got != want {
			t.Errorf("agent %s = %v, want %v", name, got, want)
		}
	}
	checkF("uptime", a.UptimeSeconds, 90)
	checkI("disk_free", a.DiskFreeBytes, 500)
	checkI("disk_total", a.DiskTotalBytes, 1000)
	checkI("outbox_rows", a.OutboxRows, 12)
	checkF("outbox_days_kept", a.OutboxDaysKept, 2)
	checkF("capture_mean_ms", a.CaptureMeanMs, 1.5)
	checkI("memory", a.MemoryBytes, 2048)
	checkI("goroutines", a.Goroutines, 42)
	checkI("db_bytes", a.DBBytes, 4096)
	checkF("oldest_open_txn", a.OldestOpenTxnSeconds, 7)
	if a.Compression != "zstd" {
		t.Errorf("agent compression = %q, want zstd", a.Compression)
	}

	queues := map[string]dto.Queue{}
	for _, q := range d1.Queues {
		queues[q.Channel] = q
	}
	if q := queues["catalog"]; q.Direction != "to hub" || q.Behind != 7 || q.State != "ok" {
		t.Errorf("catalog queue = %+v, want to hub behind 7 pending_txns state ok", q)
	}
	if q := queues["trading"]; q.Direction != "from hub" || q.Behind != 4 {
		t.Errorf("trading queue = %+v, want from hub behind 4 hub backlog", q)
	}

	d2, err := st.SpokeDetail(ctx, "store2")
	if err != nil {
		t.Fatalf("SpokeDetail store2: %v", err)
	}
	if d2.RTTMs != nil || d2.ChangesSentToday != nil || d2.Retries != nil || d2.Timeouts != nil || d2.TelemetryAt != nil {
		t.Errorf("store2 telemetry fields must be nil: %+v", d2)
	}
	if d2.Agent.UptimeSeconds != nil || d2.Agent.DiskFreeBytes != nil || d2.Agent.OutboxRows != nil ||
		d2.Agent.CaptureMeanMs != nil || d2.Agent.Goroutines != nil || d2.Agent.DBBytes != nil ||
		d2.Agent.Compression != "" {
		t.Errorf("store2 agent must be empty: %+v", d2.Agent)
	}
	for _, q := range d2.Queues {
		if q.Channel == "catalog" && q.Behind != 0 {
			t.Errorf("store2 catalog queue = %+v, want behind 0", q)
		}
	}
}

func TestD027_Store_StaleTelemetry_Integration(t *testing.T) {
	pool, ctx := setupStoreDB(t)
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	recent := t0.Add(-5 * time.Second)

	addChannel(t, ctx, pool, "catalog")
	addTableRoute(t, ctx, pool, "public.item", "catalog", "store", "hub")
	addStoreNode(t, ctx, pool, "store-stale", "active", 13, &recent)
	addStoreNode(t, ctx, pool, "store-edge", "active", 13, &recent)
	addStoreNode(t, ctx, pool, "store-never", "active", 13, &recent)

	stale := map[string]any{
		"at":              t0.Add(-181 * time.Second).Format(time.RFC3339Nano),
		"uptime_s":        90,
		"rtt_ms":          5000,
		"backlog_rows":    99,
		"capture_mean_ms": 4.5,
		"lag":             map[string]any{"catalog": map[string]any{"pending_txns": 8, "oldest_age_s": 60}},
	}
	edge := map[string]any{
		"at":           t0.Add(-180 * time.Second).Format(time.RFC3339Nano),
		"rtt_ms":       3400,
		"backlog_rows": 1,
		"lag":          map[string]any{"catalog": map[string]any{"pending_txns": 2, "oldest_age_s": 10}},
	}
	for node, payload := range map[string]map[string]any{"store-stale": stale, "store-edge": edge} {
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("marshal %s telemetry: %v", node, err)
		}
		execSQL(t, ctx, pool, `INSERT INTO hs_meta (key, value) VALUES ($1, $2)`,
			"telemetry:"+node, string(raw))
	}

	st := store.New(pool, store.Options{Clock: fc})
	page, err := st.Spokes(ctx, dto.SpokeQuery{Limit: 100})
	if err != nil {
		t.Fatalf("Spokes: %v", err)
	}
	rs := findRow(t, page.Rows, "store-stale")
	if rs.WaitingToHub != nil || rs.State != dto.StateInSync || rs.StateDetail != "in sync" {
		t.Errorf("stale row = waiting %v state %q/%q, want nil in sync", rs.WaitingToHub, rs.State, rs.StateDetail)
	}
	ds, err := st.SpokeDetail(ctx, "store-stale")
	if err != nil {
		t.Fatalf("SpokeDetail stale: %v", err)
	}
	if ds.RTTMs != nil || ds.ChangesSentToday != nil || ds.Retries != nil || ds.Timeouts != nil || ds.TelemetryAt != nil {
		t.Errorf("stale detail telemetry must be nil: %+v", ds)
	}
	if ds.Agent.UptimeSeconds != nil || ds.Agent.CaptureMeanMs != nil || ds.Agent.Compression != "" {
		t.Errorf("stale agent must be empty: %+v", ds.Agent)
	}
	for _, q := range ds.Queues {
		if q.Channel == "catalog" && q.Behind != 0 {
			t.Errorf("stale catalog queue = %+v, want behind 0", q)
		}
	}
	snap, _, err := st.Fleet(ctx)
	if err != nil {
		t.Fatalf("Fleet: %v", err)
	}
	for _, s := range snap.Spokes {
		switch s.ID {
		case "store-stale", "store-never":
			if s.WaitingToHub != nil || s.LagSendSeconds != nil {
				t.Errorf("%s sample = %+v, want nil waiting/send", s.ID, s)
			}
		case "store-edge":
			if s.WaitingToHub == nil || *s.WaitingToHub != 1 || s.LagSendSeconds == nil || *s.LagSendSeconds != 10 {
				t.Errorf("store-edge sample = %+v, want waiting 1 send 10", s)
			}
		}
	}
	re := findRow(t, page.Rows, "store-edge")
	if re.State != dto.StateSlowLink || re.StateDetail != "slow link, rtt 3.4s" {
		t.Errorf("edge row state = %q/%q, want slow_link", re.State, re.StateDetail)
	}
	dn, err := st.SpokeDetail(ctx, "store-never")
	if err != nil {
		t.Fatalf("SpokeDetail never: %v", err)
	}
	if dn.RTTMs != nil || dn.Agent.UptimeSeconds != nil || dn.TelemetryAt != nil {
		t.Errorf("never-reported detail must be nil: %+v", dn)
	}
}
