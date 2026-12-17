//go:build integration

package m1_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
)

const (
	saleDDL = `CREATE TABLE public.sale (
		site_id int     NOT NULL,
		sale_id bigint  NOT NULL,
		total   bigint  NOT NULL,
		note    text,
		PRIMARY KEY (site_id, sale_id)
	)`

	saleLineDDL = `CREATE TABLE public.sale_line (
		site_id int    NOT NULL,
		sale_id bigint NOT NULL,
		line_no int    NOT NULL,
		item_id int    NOT NULL,
		qty     int    NOT NULL,
		PRIMARY KEY (site_id, sale_id, line_no),
		CONSTRAINT sale_line_sale_fk FOREIGN KEY (site_id, sale_id)
			REFERENCES public.sale (site_id, sale_id)
			DEFERRABLE INITIALLY IMMEDIATE
	)`

	stocktakeLineDDL = `CREATE TABLE public.stocktake_line (
		store_id     int NOT NULL,
		stocktake_id int NOT NULL,
		line_no      int NOT NULL,
		item_id      int NOT NULL,
		counted_qty  int NOT NULL,
		PRIMARY KEY (store_id, stocktake_id, line_no)
	)`
)

const (
	tradingChannel   = "trading"
	stocktakeChannel = "stocktake"

	saleOrderBy          = "site_id, sale_id"
	saleLineOrderBy      = "site_id, sale_id, line_no"
	stocktakeLineOrderBy = "store_id, stocktake_id, line_no"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func execSQL(t testing.TB, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func queryInt(t testing.TB, pool *pgxpool.Pool, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

// setupM1Schema creates the three synced tables and registers the two channels
// and three tables in the control tables of pool.
func setupM1Schema(t testing.TB, pool *pgxpool.Pool) {
	t.Helper()
	execSQL(t, pool, saleDDL)
	execSQL(t, pool, saleLineDDL)
	execSQL(t, pool, stocktakeLineDDL)
	execSQL(t, pool, `INSERT INTO hs_channel (channel, priority, max_rows) VALUES
		('trading', 20, 20000),
		('stocktake', 90, 50000)`)
	execSQL(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
		('public.sale', 'trading', 'row', ARRAY['site_id','sale_id']),
		('public.sale_line', 'trading', 'row', ARRAY['site_id','sale_id','line_no']),
		('public.stocktake_line', 'stocktake', 'statement', ARRAY['store_id','stocktake_id','line_no'])`)
	// D-037.1: the hub applies a pushed row only for a table routed store->hub.
	execSQL(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES
		('public.sale', 'store', 'hub'),
		('public.sale_line', 'store', 'hub'),
		('public.stocktake_line', 'store', 'hub')`)
}

// setupSpokeAndHub creates the schema on both nodes and installs capture on
// the spoke only.
func setupSpokeAndHub(t testing.TB, spoke, hub *pgxpool.Pool) {
	t.Helper()
	setupM1Schema(t, spoke)
	setupM1Schema(t, hub)
	installer := admin.NewCaptureInstaller(spoke)
	for _, table := range []string{"public.sale", "public.sale_line", "public.stocktake_line"} {
		if err := installer.Install(context.Background(), table); err != nil {
			t.Fatalf("capture install %s: %v", table, err)
		}
	}
}

func tableCount(ctx context.Context, pool *pgxpool.Pool, table string) (int64, error) {
	var n int64
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		return 0, fmt.Errorf("count %s: %w", table, err)
	}
	return n, nil
}

func tableDigest(ctx context.Context, pool *pgxpool.Pool, table, orderBy string) (int64, string, error) {
	var n int64
	var sum string
	query := fmt.Sprintf(
		"SELECT count(*), coalesce(md5(string_agg(to_jsonb(t)::text, '|' ORDER BY %s)), '') FROM %s t",
		orderBy, table)
	if err := pool.QueryRow(ctx, query).Scan(&n, &sum); err != nil {
		return 0, "", fmt.Errorf("digest %s: %w", table, err)
	}
	return n, sum, nil
}

// waitTableConverged polls until both nodes have wantRows rows and the md5 of
// the ordered to_jsonb rows matches. It returns the elapsed time.
func waitTableConverged(
	t testing.TB,
	ctx context.Context,
	spoke, hub *pgxpool.Pool,
	table, orderBy string,
	wantRows int64,
	timeout time.Duration,
) time.Duration {
	t.Helper()
	start := time.Now()
	deadline := start.Add(timeout)
	for {
		sn, err := tableCount(ctx, spoke, table)
		if err != nil {
			t.Fatalf("spoke count: %v", err)
		}
		hn, err := tableCount(ctx, hub, table)
		if err != nil {
			t.Fatalf("hub count: %v", err)
		}
		if sn == wantRows && hn == wantRows {
			_, ss, err := tableDigest(ctx, spoke, table, orderBy)
			if err != nil {
				t.Fatalf("spoke digest: %v", err)
			}
			_, hs, err := tableDigest(ctx, hub, table, orderBy)
			if err != nil {
				t.Fatalf("hub digest: %v", err)
			}
			if ss == hs {
				return time.Since(start)
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s not converged after %s: spoke rows=%d, hub rows=%d, want rows=%d",
				table, timeout, sn, hn, wantRows)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func envPositiveInt(t testing.TB, key string, def int) int {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		t.Fatalf("%s=%q is not a positive integer", key, raw)
	}
	return n
}

func envSeeds(t testing.TB, key string, def []uint64) []uint64 {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	parts := strings.Split(raw, ",")
	out := make([]uint64, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			t.Fatalf("%s=%q contains an empty seed", key, raw)
		}
		n, err := strconv.ParseUint(p, 10, 64)
		if err != nil {
			t.Fatalf("%s=%q: invalid seed %q: %v", key, raw, p, err)
		}
		out = append(out, n)
	}
	if len(out) == 0 {
		t.Fatalf("%s=%q contains no seeds", key, raw)
	}
	return out
}

func envDuration(t testing.TB, key string, def time.Duration) time.Duration {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		t.Fatalf("%s=%q is not a positive duration", key, raw)
	}
	return d
}

func waitAgentHelloStatus(t testing.TB, ag *agent.Agent, wantStatus string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		resp, _, ok := ag.LastHello()
		if ok && (wantStatus == "" || resp.NodeStatus == wantStatus) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("agent hello: want status %q within %s (ok=%v status=%q)", wantStatus, timeout, ok, resp.NodeStatus)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// scrapeHubMetrics fetches the hub admin /metrics text and returns the raw
// sample values keyed by their full label set.
func scrapeHubMetrics(ctx context.Context, adminURL string) (map[string]float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(adminURL, "/")+"/metrics", nil)
	if err != nil {
		return nil, fmt.Errorf("build metrics request: %w", err)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("get metrics: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("get metrics: status %d", resp.StatusCode)
	}
	out := make(map[string]float64)
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			continue
		}
		out[fields[0]] = v
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("scan metrics: %w", err)
	}
	return out, nil
}

func metricSum(metrics map[string]float64, name, labelSubstr string) (float64, bool) {
	var sum float64
	found := false
	prefix := name + "{"
	for key, v := range metrics {
		if strings.HasPrefix(key, prefix) && strings.Contains(key, labelSubstr) {
			sum += v
			found = true
		}
	}
	return sum, found
}

// waitFor polls cond until it returns true or timeout expires.
func waitFor(t testing.TB, timeout time.Duration, what string, cond func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ok, err := cond()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: not done within %s", what, timeout)
		}
		time.Sleep(25 * time.Millisecond)
	}
}
