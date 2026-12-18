//go:build integration

package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/config"
	"hubsync/internal/testutil"
)

func janitorTestToday(t *testing.T, pool *pgxpool.Pool) time.Time {
	t.Helper()
	var d time.Time
	if err := pool.QueryRow(context.Background(),
		"SELECT (now() AT TIME ZONE 'UTC')::date").Scan(&d); err != nil {
		t.Fatalf("query db today: %v", err)
	}
	return time.Date(d.Year(), d.Month(), d.Day(), 0, 0, 0, 0, time.UTC)
}

func janitorSeedOldPartitions(t *testing.T, pool *pgxpool.Pool, day time.Time) {
	t.Helper()
	if _, err := pool.Exec(context.Background(),
		"SELECT hs_ensure_partitions($1::date, 1)", day); err != nil {
		t.Fatalf("create old partitions for %s: %v", day.Format("2006-01-02"), err)
	}
	for _, name := range []string{
		"hs_outbox_" + day.Format("20060102"),
		"hs_txn_" + day.Format("20060102"),
	} {
		var exists bool
		if err := pool.QueryRow(context.Background(),
			"SELECT to_regclass($1) IS NOT NULL", "public."+name).Scan(&exists); err != nil {
			t.Fatalf("to_regclass(%s): %v", name, err)
		}
		if !exists {
			t.Fatalf("seeded partition %s does not exist", name)
		}
	}
}

func janitorSeedOldRows(t *testing.T, pool *pgxpool.Pool, day time.Time) {
	t.Helper()
	janitorSeedOldPartitions(t, pool, day)
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin old row seed: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `ALTER TABLE hs_txn DISABLE TRIGGER hs_commit_ticket`); err != nil {
		t.Fatalf("disable commit ticket: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_txn (day, txid, channel, commit_no, row_count)
		SELECT $1::date, (920000000 + g)::text::xid8, 'trading', g, 1
		FROM generate_series(1, 5) g`, day); err != nil {
		t.Fatalf("seed hs_txn: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_outbox (day, txid, channel, origin, table_name, op, pk, row_data)
		SELECT $1::date, (920000000 + g)::text::xid8, 'trading', 'store1', 'public.items', 'I',
		       jsonb_build_object('id', g), jsonb_build_object('id', g, 'v', g)
		FROM generate_series(1, 5) g`, day); err != nil {
		t.Fatalf("seed hs_outbox: %v", err)
	}
	if _, err := tx.Exec(ctx, `ALTER TABLE hs_txn ENABLE ALWAYS TRIGGER hs_commit_ticket`); err != nil {
		t.Fatalf("enable commit ticket: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit old row seed: %v", err)
	}
}

func janitorRelationExists(t *testing.T, pool *pgxpool.Pool, name string) bool {
	t.Helper()
	var exists bool
	if err := pool.QueryRow(context.Background(),
		"SELECT to_regclass($1) IS NOT NULL", "public."+name).Scan(&exists); err != nil {
		t.Fatalf("to_regclass(%s): %v", name, err)
	}
	return exists
}

func janitorWaitRelationGone(t *testing.T, pool *pgxpool.Pool, name string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var exists bool
		if err := pool.QueryRow(context.Background(),
			"SELECT to_regclass($1) IS NOT NULL", "public."+name).Scan(&exists); err != nil {
			t.Fatalf("to_regclass(%s): %v", name, err)
		}
		if !exists {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("old partition %s was not dropped by the janitor", name)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func janitorOutboxPartitionCount(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `
		SELECT count(*)::int FROM pg_inherits
		WHERE inhparent = 'hs_outbox'::regclass
		  AND inhrelid <> 'hs_outbox_default'::regclass`).Scan(&n); err != nil {
		t.Fatalf("count outbox partitions: %v", err)
	}
	return n
}

func janitorFetchMetrics(t *testing.T, url string) map[string]float64 {
	t.Helper()
	client := &http.Client{
		Transport: &http.Transport{DisableKeepAlives: true},
		Timeout:   5 * time.Second,
	}
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", url, err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status = %d", url, resp.StatusCode)
	}
	out := make(map[string]float64)
	for _, line := range strings.Split(string(body), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || strings.HasPrefix(fields[0], "#") {
			continue
		}
		v, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			continue
		}
		out[fields[0]] = v
	}
	return out
}

func janitorWaitMetric(t *testing.T, url, name string, want float64) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	var last float64
	var lastPresent bool
	for {
		metrics := janitorFetchMetrics(t, url)
		got, ok := metrics[name]
		last, lastPresent = got, ok
		if ok && got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("metric %s = %v (present=%v), want %v", name, last, lastPresent, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func janitorWaitGoroutines(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if got := runtime.NumGoroutine(); got <= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutines = %d, want <= %d after shutdown", runtime.NumGoroutine(), want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestJanitorWire_HubRunsPurgeOnStart(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	today := janitorTestToday(t, pool)
	oldDay := today.AddDate(0, 0, -2)
	janitorSeedOldPartitions(t, pool, oldDay)
	oldRowDay := today.AddDate(0, 0, -3)
	janitorSeedOldRows(t, pool, oldRowDay)

	// Deliberately give the local hub row the wrong group: the hub process must
	// pass LocalGroup "hub" explicitly, not rely on the hs_node lookup.
	if _, err := pool.Exec(context.Background(),
		`INSERT INTO hs_node (node_id, node_group, status) VALUES ('hub', 'store', 'active')`); err != nil {
		t.Fatalf("seed hub hs_node row: %v", err)
	}

	pubLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen hub public: %v", err)
	}
	hubAdmLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = pubLn.Close()
		t.Fatalf("listen hub admin: %v", err)
	}

	baselineGoroutines := runtime.NumGoroutine()

	cfg := &config.Config{
		NodeID:      "hub",
		Role:        config.RoleHub,
		DatabaseURL: testutil.DSN(t, pool),
		Hub: config.HubConfig{
			InsecurePlaintext: true,
			ApplyWorkers:      2,
			MaxOutboxAge:      168 * time.Hour,
		},
	}

	runCtx, cancel := context.WithCancel(context.Background())
	hubErr := make(chan error, 1)
	go func() {
		hubErr <- runHub(runCtx, cfg, discardLogger(), &hubListeners{public: pubLn, admin: hubAdmLn})
	}()

	janitorWaitRelationGone(t, pool, "hs_outbox_"+oldDay.Format("20060102"))
	janitorWaitRelationGone(t, pool, "hs_txn_"+oldDay.Format("20060102"))
	janitorWaitRelationGone(t, pool, "hs_outbox_"+oldRowDay.Format("20060102"))
	janitorWaitRelationGone(t, pool, "hs_txn_"+oldRowDay.Format("20060102"))

	wantPartitions := janitorOutboxPartitionCount(t, pool)
	if wantPartitions < 4 {
		t.Fatalf("outbox partition count after purge = %d, want at least 4", wantPartitions)
	}
	metricsURL := "http://" + hubAdmLn.Addr().String() + "/metrics"
	janitorWaitMetric(t, metricsURL, "hubsync_outbox_partitions", float64(wantPartitions))
	janitorWaitMetric(t, metricsURL, "hubsync_default_partition_rows", 0)

	cancel()
	select {
	case err := <-hubErr:
		if err != nil {
			t.Fatalf("runHub returned %v, want nil", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("runHub did not stop after context cancel")
	}
	janitorWaitGoroutines(t, baselineGoroutines+4)
}

func TestJanitorWire_AgentRunsPurgeOnStart(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store1")
	today := janitorTestToday(t, pool)
	oldDay := today.AddDate(0, 0, -2)
	janitorSeedOldPartitions(t, pool, oldDay)
	oldRowDay := today.AddDate(0, 0, -3)
	janitorSeedOldRows(t, pool, oldRowDay)

	// Deliberately give the local spoke row the wrong group: the agent process
	// must pass LocalGroup "store" explicitly, not rely on the hs_node lookup.
	if _, err := pool.Exec(context.Background(),
		`INSERT INTO hs_node (node_id, node_group, status) VALUES ('store1', 'hub', 'active')`); err != nil {
		t.Fatalf("seed store1 hs_node row: %v", err)
	}

	admLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen agent admin: %v", err)
	}

	cfg := &config.Config{
		NodeID:      "store1",
		Role:        config.RoleAgent,
		DatabaseURL: testutil.DSN(t, pool),
		Agent: config.AgentConfig{
			HubURL:            "http://127.0.0.1:1",
			Token:             "token",
			InsecurePlaintext: true,
			PollInterval:      50 * time.Millisecond,
		},
	}

	runCtx, cancel := context.WithCancel(context.Background())
	agentErr := make(chan error, 1)
	go func() {
		agentErr <- runAgent(runCtx, cfg, discardLogger(), &agentListeners{admin: admLn})
	}()

	janitorWaitRelationGone(t, pool, "hs_outbox_"+oldDay.Format("20060102"))
	janitorWaitRelationGone(t, pool, "hs_txn_"+oldDay.Format("20060102"))

	// The unacked day must stay on the spoke: only the hub's cursor can retire it.
	for _, name := range []string{
		"hs_outbox_" + oldRowDay.Format("20060102"),
		"hs_txn_" + oldRowDay.Format("20060102"),
	} {
		if !janitorRelationExists(t, pool, name) {
			t.Errorf("spoke dropped unacked partition %s", name)
		}
	}
	var rows int64
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM hs_outbox WHERE day = $1::date`, oldRowDay).Scan(&rows); err != nil {
		t.Fatalf("count retained spoke hs_outbox rows: %v", err)
	}
	if rows != 5 {
		t.Errorf("retained spoke hs_outbox rows = %d, want 5", rows)
	}

	metricsURL := "http://" + admLn.Addr().String() + "/metrics"
	janitorWaitMetric(t, metricsURL, "hubsync_outbox_partitions",
		float64(janitorOutboxPartitionCount(t, pool)))
	janitorWaitMetric(t, metricsURL, "hubsync_default_partition_rows", 0)

	cancel()
	select {
	case err := <-agentErr:
		if err != nil {
			t.Fatalf("runAgent returned %v, want nil", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("runAgent did not stop after context cancel")
	}
}
