//go:build integration

package metrics_test

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"encoding/json"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/metrics"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func exec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

func queryInt(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	return n
}

func newCollector(pool *pgxpool.Pool, clk clock.Clock) *metrics.HubCollector {
	return metrics.NewHubCollector(pool, clk, discardLogger())
}

func gather(t *testing.T, c *metrics.HubCollector) []*dto.MetricFamily {
	t.Helper()
	reg := prometheus.NewRegistry()
	if err := reg.Register(c); err != nil {
		t.Fatalf("register collector: %v", err)
	}
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	return mfs
}

func gauge(t *testing.T, c *metrics.HubCollector, family string, labels map[string]string) (float64, bool) {
	t.Helper()
	for _, mf := range gather(t, c) {
		if mf.GetName() != family {
			continue
		}
		for _, m := range mf.GetMetric() {
			match := len(m.GetLabel()) == len(labels)
			for _, l := range m.GetLabel() {
				if labels[l.GetName()] != l.GetValue() {
					match = false
					break
				}
			}
			if match {
				return m.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

func mustGauge(t *testing.T, c *metrics.HubCollector, family string, labels map[string]string) float64 {
	t.Helper()
	v, ok := gauge(t, c, family, labels)
	if !ok {
		t.Fatalf("gauge %s{%v} missing", family, labels)
	}
	return v
}

func TestMetrics_PeerLagAndBacklogReflectUnackedRows(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	exec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
	exec(t, pool, `CREATE TABLE public.metrics_ord (id int PRIMARY KEY, v text)`)
	exec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.metrics_ord', 'trading', 'row', ARRAY['id'])`)
	if err := admin.NewCaptureInstaller(pool).Install(ctx, "public.metrics_ord"); err != nil {
		t.Fatalf("capture install: %v", err)
	}
	exec(t, pool, `INSERT INTO hs_node (node_id, node_group, status)
		VALUES ('store1', 'store', 'active')`)
	exec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no)
		VALUES ('store1', 'trading', 0)`)

	// Two captured transactions: row_count 2 and 1 (backlog 3 at acked_no 0).
	exec(t, pool, `INSERT INTO public.metrics_ord (id, v) VALUES (1, 'a'), (2, 'b')`)
	exec(t, pool, `INSERT INTO public.metrics_ord (id, v) VALUES (3, 'c')`)

	unacked := queryInt(t, pool, `SELECT coalesce(sum(row_count), 0)::bigint
		FROM hs_txn WHERE channel = 'trading' AND commit_no IS NOT NULL`)
	if unacked != 3 {
		t.Fatalf("seeded unacked row_count sum = %d, want 3", unacked)
	}

	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	firstCommit := queryInt(t, pool, `SELECT min(commit_no) FROM hs_txn
		WHERE channel = 'trading' AND commit_no IS NOT NULL`)
	lastCommit := queryInt(t, pool, `SELECT max(commit_no) FROM hs_txn
		WHERE channel = 'trading' AND commit_no IS NOT NULL`)
	exec(t, pool, `UPDATE hs_txn SET started_at = $1
		WHERE channel = 'trading' AND commit_no = $2`, t0.Add(-30*time.Second), firstCommit)
	exec(t, pool, `UPDATE hs_txn SET started_at = $1
		WHERE channel = 'trading' AND commit_no = $2`, t0.Add(-10*time.Second), lastCommit)

	fc := &clock.Fake{T: t0}
	c := newCollector(pool, fc)

	labels := map[string]string{"peer": "store1", "channel": "trading"}
	// Lag is the age of the next unacked transaction: the earliest commit_no
	// above acked_no started 30 s before the fake clock.
	if got := mustGauge(t, c, "hubsync_peer_backlog_rows", labels); int64(got) != unacked {
		t.Fatalf("backlog = %v, want %d", got, unacked)
	}
	if got := mustGauge(t, c, "hubsync_peer_lag_seconds", labels); math.Abs(got-30) > 0.001 {
		t.Fatalf("lag = %v, want 30", got)
	}

	// An open batch created long before the transactions does not change lag:
	// the metric comes from hs_txn.started_at, not hs_batch.created_at.
	batchID := "0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f"
	exec(t, pool, `INSERT INTO hs_batch
		(batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, created_at)
		VALUES ($1, 'store1', 'trading', 0, $2, 2, 3, 'sent', $3)`,
		batchID, lastCommit, t0.Add(-100*time.Second))
	fc.Advance(6 * time.Second)
	if got := mustGauge(t, c, "hubsync_peer_lag_seconds", labels); math.Abs(got-36) > 0.001 {
		t.Fatalf("lag with open batch = %v, want 36", got)
	}
	if got := mustGauge(t, c, "hubsync_peer_backlog_rows", labels); int64(got) != unacked {
		t.Fatalf("backlog with open batch = %v, want %d", got, unacked)
	}

	// Acking the first transaction moves lag to the next unacked transaction.
	exec(t, pool, `UPDATE hs_cursor SET acked_no = $1
		WHERE peer = 'store1' AND channel = 'trading'`, firstCommit)
	fc.Advance(6 * time.Second)
	if got := mustGauge(t, c, "hubsync_peer_lag_seconds", labels); math.Abs(got-22) > 0.001 {
		t.Fatalf("lag after first ack = %v, want 22", got)
	}
	if got := mustGauge(t, c, "hubsync_peer_backlog_rows", labels); got != 1 {
		t.Fatalf("backlog after first ack = %v, want 1", got)
	}

	// Ack every transaction: backlog and lag drop to 0 even while a batch is
	// still open.
	exec(t, pool, `UPDATE hs_cursor
		SET acked_no = (SELECT max(commit_no) FROM hs_txn WHERE channel = 'trading')
		WHERE peer = 'store1' AND channel = 'trading'`)
	fc.Advance(6 * time.Second)
	if got := mustGauge(t, c, "hubsync_peer_backlog_rows", labels); got != 0 {
		t.Fatalf("backlog after ack = %v, want 0", got)
	}
	if got := mustGauge(t, c, "hubsync_peer_lag_seconds", labels); got != 0 {
		t.Fatalf("lag after ack = %v, want 0", got)
	}
}

func TestMetrics_PeerReportedLagFromTelemetry(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	exec(t, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES
		('store1', 'store', 'active'),
		('store2', 'store', 'blocked'),
		('store3', 'store', 'active')`)
	exec(t, pool, `INSERT INTO hs_meta (key, value) VALUES
		('telemetry:store1', '{"at":"2026-12-16T10:00:00Z","lag":{"trading":{"pending_txns":4,"oldest_age_s":950},"stocktake":{"pending_txns":1,"oldest_age_s":20},"catalog":{"pending_txns":2}}}'),
		('telemetry:store2', '{"lag":{"trading":{"pending_txns":1,"oldest_age_s":9999}}}'),
		('telemetry:store3', '{not json')`)
	c := newCollector(pool, &clock.Fake{T: time.Now().UTC()})

	labels := map[string]string{"peer": "store1", "channel": "trading"}
	if got, ok := gauge(t, c, "hubsync_peer_reported_lag_seconds", labels); !ok || got != 950 {
		t.Fatalf("reported lag store1/trading = %v, %v; want 950, true", got, ok)
	}
	labels = map[string]string{"peer": "store1", "channel": "stocktake"}
	if got, ok := gauge(t, c, "hubsync_peer_reported_lag_seconds", labels); !ok || got != 20 {
		t.Fatalf("reported lag store1/stocktake = %v, %v; want 20, true", got, ok)
	}
	for _, labels := range []map[string]string{
		{"peer": "store1", "channel": "catalog"},
		{"peer": "store2", "channel": "trading"},
		{"peer": "store3", "channel": "trading"},
	} {
		if got, ok := gauge(t, c, "hubsync_peer_reported_lag_seconds", labels); ok {
			t.Errorf("unexpected reported lag series %v = %v", labels, got)
		}
	}
}

func TestMetrics_DefaultPartitionRowsZeroAndDetected(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	fc := &clock.Fake{T: time.Now().UTC()}
	c := newCollector(pool, fc)

	if got := mustGauge(t, c, "hubsync_default_partition_rows", map[string]string{}); got != 0 {
		t.Fatalf("default partition rows initially = %v, want 0", got)
	}

	// A day with no partition lands in hs_outbox_default.
	exec(t, pool, `INSERT INTO hs_outbox (day, channel, origin, table_name, op, pk, row_data)
		VALUES ('2000-01-01'::date, 'trading', 'hub', 'public.x', 'I', '{}'::jsonb, '{}'::jsonb)`)

	fc.Advance(6 * time.Second)
	if got := mustGauge(t, c, "hubsync_default_partition_rows", map[string]string{}); got != 1 {
		t.Fatalf("default partition rows after insert = %v, want 1", got)
	}
}

func TestMetrics_PartitionsCount(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	fc := &clock.Fake{T: time.Now().UTC()}
	c := newCollector(pool, fc)

	countSQL := `SELECT count(*)::bigint
		FROM pg_inherits
		WHERE inhparent = 'hs_outbox'::regclass
		  AND inhrelid <> 'hs_outbox_default'::regclass`
	before := queryInt(t, pool, countSQL)
	if got := mustGauge(t, c, "hubsync_outbox_partitions", map[string]string{}); int64(got) != before {
		t.Fatalf("outbox partitions gauge = %v, want %d", got, before)
	}

	if _, err := pool.Exec(ctx, `SELECT hs_ensure_partitions((now() AT TIME ZONE 'UTC')::date, 5)`); err != nil {
		t.Fatalf("hs_ensure_partitions: %v", err)
	}
	after := queryInt(t, pool, countSQL)
	if after != before+1 {
		t.Fatalf("db partitions after ensure = %d, want %d", after, before+1)
	}
	fc.Advance(6 * time.Second)
	if got := mustGauge(t, c, "hubsync_outbox_partitions", map[string]string{}); int64(got) != after {
		t.Fatalf("outbox partitions gauge after ensure = %v, want %d", got, after)
	}
}

func TestMetrics_LastSeen(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	seen := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	exec(t, pool, `INSERT INTO hs_node (node_id, node_group, status, last_seen)
		VALUES ('store1', 'store', 'active', $1), ('store2', 'store', 'active', NULL)`, seen)

	c := newCollector(pool, &clock.Fake{T: time.Now().UTC()})
	got := mustGauge(t, c, "hubsync_peer_last_seen_timestamp", map[string]string{"peer": "store1"})
	if int64(got) != seen.Unix() {
		t.Fatalf("last_seen timestamp = %v, want %d", got, seen.Unix())
	}
	if _, ok := gauge(t, c, "hubsync_peer_last_seen_timestamp", map[string]string{"peer": "store2"}); ok {
		t.Fatal("node with NULL last_seen emitted a timestamp series")
	}
}

func TestMetrics_ScrapeUnderOutboxLoad(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	exec(t, pool, `INSERT INTO hs_outbox (day, channel, origin, table_name, op, pk, row_data)
		SELECT (now() AT TIME ZONE 'UTC')::date, 'trading', 'hub', 'public.bulk', 'I',
		       jsonb_build_object('id', g), jsonb_build_object('id', g)
		FROM generate_series(1, 50000) AS g`)

	c := newCollector(pool, &clock.Fake{T: time.Now().UTC()})
	reg := prometheus.NewRegistry()
	if err := reg.Register(c); err != nil {
		t.Fatalf("register collector: %v", err)
	}
	start := time.Now()
	mfs, err := reg.Gather()
	elapsed := time.Since(start)
	t.Logf("scrape with 50k outbox rows took %s", elapsed)
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	if elapsed >= 5*time.Second {
		t.Fatalf("scrape with 50k outbox rows took %s, want < 5s", elapsed)
	}
	var rows float64
	found := false
	for _, mf := range mfs {
		if mf.GetName() != "hubsync_outbox_rows" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "channel" && l.GetValue() == "trading" {
					rows = m.GetGauge().GetValue()
					found = true
				}
			}
		}
	}
	if !found || int64(rows) != 50000 {
		t.Fatalf("outbox_rows{trading} = %v (found=%v), want 50000", rows, found)
	}
}

func TestMetrics_HubMetricsEndpointContainsNewFamilies(t *testing.T) {
	h := testutil.StartHub(t)
	exec(t, h.Pool, `INSERT INTO hs_channel (channel) VALUES ('trading')`)
	exec(t, h.Pool, `INSERT INTO hs_node (node_id, node_group, status, last_seen)
		VALUES ('store1', 'store', 'active', now())`)
	exec(t, h.Pool, `INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)
		VALUES ('trading', 'hub', 'public.x', 'I', '{}'::jsonb, '{}'::jsonb)`)
	exec(t, h.Pool, `INSERT INTO hs_meta (key, value) VALUES
		('telemetry:store1', '{"lag":{"trading":{"pending_txns":1,"oldest_age_s":42}}}')`)

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(h.AdminURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200: %s", resp.StatusCode, body)
	}
	text := string(body)
	for _, family := range []string{
		"hubsync_outbox_rows",
		"hubsync_outbox_partitions",
		"hubsync_default_partition_rows",
		"hubsync_peer_lag_seconds",
		"hubsync_peer_backlog_rows",
		"hubsync_peer_reported_lag_seconds",
		"hubsync_peer_last_seen_timestamp",
		"hubsync_commit_ticket_waiters",
	} {
		if !strings.Contains(text, family) {
			t.Errorf("/metrics output missing family %s", family)
		}
	}
}

func scrapeMetricsText(t *testing.T, adminURL string) string {
	t.Helper()
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(adminURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200: %s", resp.StatusCode, body)
	}
	return string(body)
}

func metricFromText(t *testing.T, text, series string) (float64, bool) {
	t.Helper()
	prefix := series + " "
	for _, line := range strings.Split(text, "\n") {
		if !strings.HasPrefix(line, prefix) {
			continue
		}
		v, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimPrefix(line, prefix)), 64)
		if err != nil {
			t.Fatalf("parse metric %q: %v", line, err)
		}
		return v, true
	}
	return 0, false
}

func TestMetrics_ClockSkewFromHello(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	h := testutil.StartHub(t, testutil.WithHubClock(fc))

	token1, err := admin.RegisterNode(ctx, h.Pool, "store1", "store", crand.Reader)
	if err != nil {
		t.Fatalf("register store1: %v", err)
	}
	token2, err := admin.RegisterNode(ctx, h.Pool, "store2", "store", crand.Reader)
	if err != nil {
		t.Fatalf("register store2: %v", err)
	}
	exec(t, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id IN ('store1', 'store2')`)

	client := &http.Client{Timeout: 10 * time.Second}
	hello := func(nodeID, token string, clock time.Time) {
		t.Helper()
		body, err := json.Marshal(wire.HelloRequest{
			NodeID:        nodeID,
			AgentVersion:  "test",
			SchemaVersion: 1,
			ConfigVersion: 0,
			Clock:         clock,
			Lag:           map[string]wire.LagInfo{},
		})
		if err != nil {
			t.Fatalf("marshal hello: %v", err)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.URL+"/v1/hello", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("new hello request: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-Node-Id", nodeID)
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("POST /v1/hello: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("/v1/hello %s status = %d, want 200: %s", nodeID, resp.StatusCode, b)
		}
	}

	hello("store1", token1, t0.Add(5*time.Second))
	text := scrapeMetricsText(t, h.AdminURL)
	got, ok := metricFromText(t, text, `hubsync_clock_skew_seconds{peer="store1"}`)
	if !ok || math.Abs(got-5) > 1e-6 {
		t.Fatalf("clock skew gauge = %v (found=%v), want 5", got, ok)
	}

	hello("store1", token1, t0.Add(-5*time.Second))
	text = scrapeMetricsText(t, h.AdminURL)
	got, ok = metricFromText(t, text, `hubsync_clock_skew_seconds{peer="store1"}`)
	if !ok || math.Abs(got-(-5)) > 1e-6 {
		t.Fatalf("clock skew gauge = %v (found=%v), want -5", got, ok)
	}

	hello("store2", token2, time.Time{})
	text = scrapeMetricsText(t, h.AdminURL)
	if _, ok := metricFromText(t, text, `hubsync_clock_skew_seconds{peer="store2"}`); ok {
		t.Fatal("zero hello clock emitted a clock skew sample")
	}
}

func TestMetrics_PeerReportedLagFromHello(t *testing.T) {
	ctx := context.Background()
	h := testutil.StartHub(t)
	token, err := admin.RegisterNode(ctx, h.Pool, "store1", "store", crand.Reader)
	if err != nil {
		t.Fatalf("register store1: %v", err)
	}
	exec(t, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = 'store1'`)

	body, err := json.Marshal(wire.HelloRequest{
		NodeID:        "store1",
		AgentVersion:  "test",
		SchemaVersion: 1,
		ConfigVersion: 0,
		Lag: map[string]wire.LagInfo{
			"trading": {PendingTxns: 3, OldestAgeS: 950},
		},
	})
	if err != nil {
		t.Fatalf("marshal hello: %v", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.URL+"/v1/hello", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new hello request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", "store1")
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("POST /v1/hello: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("/v1/hello status = %d, want 200: %s", resp.StatusCode, b)
	}

	text := scrapeMetricsText(t, h.AdminURL)
	got, ok := metricFromText(t, text, `hubsync_peer_reported_lag_seconds{channel="trading",peer="store1"}`)
	if !ok || got != 950 {
		t.Fatalf("reported lag gauge = %v (found=%v), want 950", got, ok)
	}
}

func TestObs_NodeBlockedAndPushErrorMetrics(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	exec(t, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES
		('store-blocked', 'store', 'blocked'),
		('store-paused', 'store', 'disabled'),
		('store-ok', 'store', 'active')`)
	exec(t, pool, `INSERT INTO hs_meta (key, value) VALUES
		('push_error:store-ok', '{"code":"apply_failed"}'),
		('push_error:store-paused', '{"code":"bad_batch"}'),
		('push_error:store-removed', '{"code":"bad_batch"}')`)
	c := newCollector(pool, &clock.Fake{T: time.Now().UTC()})
	if got, ok := gauge(t, c, "hubsync_node_blocked", map[string]string{"peer": "store-blocked"}); !ok || got != 1 {
		t.Errorf("hubsync_node_blocked{store-blocked} = %v, %v; want 1, true", got, ok)
	}
	if _, ok := gauge(t, c, "hubsync_node_blocked", map[string]string{"peer": "store-paused"}); ok {
		t.Error("disabled node emitted hubsync_node_blocked series")
	}
	if _, ok := gauge(t, c, "hubsync_node_blocked", map[string]string{"peer": "store-ok"}); ok {
		t.Error("active node emitted hubsync_node_blocked series")
	}
	for _, peer := range []string{"store-ok", "store-paused"} {
		if got, ok := gauge(t, c, "hubsync_push_error", map[string]string{"peer": peer}); !ok || got != 1 {
			t.Errorf("hubsync_push_error{%s} = %v, %v; want 1, true", peer, got, ok)
		}
	}
	if _, ok := gauge(t, c, "hubsync_push_error", map[string]string{"peer": "store-blocked"}); ok {
		t.Error("node without push_error emitted hubsync_push_error series")
	}
	if _, ok := gauge(t, c, "hubsync_push_error", map[string]string{"peer": "store-removed"}); ok {
		t.Error("orphan push_error for removed node emitted hubsync_push_error series")
	}
}
