//go:build integration

package metrics_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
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

	fc := &clock.Fake{T: time.Now().UTC().Add(time.Hour)}
	c := newCollector(pool, fc)
	fc.Advance(time.Hour)

	labels := map[string]string{"peer": "store1", "channel": "trading"}
	if got := mustGauge(t, c, "hubsync_peer_backlog_rows", labels); int64(got) != unacked {
		t.Fatalf("backlog = %v, want %d", got, unacked)
	}
	if got := mustGauge(t, c, "hubsync_peer_lag_seconds", labels); got <= 0 {
		t.Fatalf("lag = %v, want > 0", got)
	}

	// Ack every transaction: backlog and lag drop to 0.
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
		"hubsync_peer_last_seen_timestamp",
		"hubsync_commit_ticket_waiters",
	} {
		if !strings.Contains(text, family) {
			t.Errorf("/metrics output missing family %s", family)
		}
	}
}
