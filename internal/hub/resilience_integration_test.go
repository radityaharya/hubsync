//go:build integration

package hub_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/db"
	"hubsync/internal/hub"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

const resilienceToken = "resilience-integration-token-0123456789"

func resilienceMetric(t *testing.T, adminURL, prefix string) float64 {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(adminURL + "/metrics")
	if err != nil {
		t.Fatalf("get metrics: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read metrics: %v", err)
	}
	var total float64
	for _, line := range strings.Split(string(raw), "\n") {
		if !strings.HasPrefix(line, prefix) || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		var v float64
		if _, err := fmt.Sscanf(fields[len(fields)-1], "%g", &v); err != nil {
			continue
		}
		total += v
	}
	return total
}

func TestHub_SlowLorisPushAbortedWithoutPoolConnection(t *testing.T) {
	h := testutil.StartHub(t, testutil.WithHubOptions(func(o *hub.Options) {
		o.ApplyWorkers = 1
		o.PushMaxDuration = 250 * time.Millisecond
		o.PushMinBytesPerSec = 1
		o.SpoolDir = t.TempDir()
	}))
	ctx := context.Background()
	if err := admin.RegisterNodeWithToken(ctx, h.Pool, "store1", "store", resilienceToken); err != nil {
		t.Fatalf("register node: %v", err)
	}
	pushExec(t, h, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, "store1")
	pushExec(t, h, `INSERT INTO hs_channel (channel) VALUES ('trading')`)

	u, err := url.Parse(h.URL)
	if err != nil {
		t.Fatalf("parse hub url: %v", err)
	}
	conn, err := net.DialTimeout("tcp", u.Host, 2*time.Second)
	if err != nil {
		t.Fatalf("dial hub: %v", err)
	}
	defer conn.Close()

	body := pushValidBody(t)
	headerEnd := bytes.IndexByte(body, '\n') + 1
	head := fmt.Sprintf("POST /v1/push?channel=trading HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nX-Node-Id: store1\r\nContent-Type: application/x-ndjson\r\nContent-Length: %d\r\n\r\n",
		u.Host, resilienceToken, len(body))
	if _, err := io.WriteString(conn, head); err != nil {
		t.Fatalf("write headers: %v", err)
	}
	if _, err := conn.Write(body[:headerEnd]); err != nil {
		t.Fatalf("write header line: %v", err)
	}

	// While the client stalls mid-body, the hub must hold no pool connection
	// and no apply slot.
	time.Sleep(100 * time.Millisecond)
	if got := h.Pool.Stat().AcquiredConns(); got != 0 {
		t.Fatalf("acquired pool connections during slow upload = %d, want 0", got)
	}
	if got := resilienceMetric(t, h.AdminURL, `hubsync_apply_workers_in_use{`); got != 0 {
		t.Fatalf("apply workers in use during slow upload = %v, want 0", got)
	}

	// Another authenticated request is served while the slow upload stalls.
	client := &http.Client{Timeout: 5 * time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.URL+"/v1/config?since=0", nil)
	if err != nil {
		t.Fatalf("build config request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+resilienceToken)
	req.Header.Set("X-Node-Id", "store1")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("config during stall: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotModified {
		t.Fatalf("config during stall status = %d, want 200/304", resp.StatusCode)
	}

	// The slow stream is aborted promptly with an error or a closed connection.
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	rawResp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err == nil {
		_ = rawResp.Body.Close()
		if rawResp.StatusCode != http.StatusServiceUnavailable && rawResp.StatusCode != http.StatusRequestTimeout {
			t.Fatalf("slowloris status = %d, want 503/408", rawResp.StatusCode)
		}
	}
	if got := resilienceMetric(t, h.AdminURL, `hubsync_stream_aborted_total{direction="push",`); got < 1 {
		t.Fatalf("hubsync_stream_aborted_total{direction=push} = %v, want >= 1", got)
	}
}

func TestHub_AuthNotStarvedWhileAllApplyWorkersBusy(t *testing.T) {
	base := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, base)
	ctx := context.Background()

	// Pool just large enough for one apply worker plus one control request.
	pool, err := db.NewPool(ctx, dsn, db.PoolOptions{MaxConns: 2})
	if err != nil {
		t.Fatalf("open pool: %v", err)
	}
	t.Cleanup(pool.Close)

	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil {
		t.Fatalf("register hub: %v", err)
	}
	if err := admin.RegisterNodeWithToken(ctx, pool, "store1", "store", resilienceToken); err != nil {
		t.Fatalf("register node: %v", err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, q, args...); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}
	exec(`UPDATE hs_node SET status = 'active' WHERE node_id = 'store1'`)
	exec(`INSERT INTO hs_channel (channel) VALUES ('trading')`)
	exec(`CREATE TABLE public.items (id bigint PRIMARY KEY, name text)`)
	exec(`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES ('public.items', 'trading', 'row', ARRAY['id'])`)
	exec(`INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('public.items', 'store', 'hub')`)

	srv, err := hub.New(hub.Options{
		NodeID:        "hub",
		Pool:          pool,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		Version:       "test",
		Registry:      prometheus.NewRegistry(),
		ApplyWorkers:  1,
		PullPoolSize:  1,
		HelloPoolSize: 1,
		AdminPoolSize: 1,
	})
	if err != nil {
		t.Fatalf("hub.New: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Hold an exclusive lock on the target table so the single apply worker
	// blocks inside its transaction while holding the apply connection.
	lockConn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect lock conn: %v", err)
	}
	defer func() { _ = lockConn.Close(context.Background()) }()
	if _, err := lockConn.Exec(ctx, "BEGIN"); err != nil {
		t.Fatalf("begin lock: %v", err)
	}
	if _, err := lockConn.Exec(ctx, "LOCK TABLE public.items IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatalf("lock table: %v", err)
	}
	unlock := func() {
		_, _ = lockConn.Exec(ctx, "ROLLBACK")
		_ = lockConn.Close(context.Background())
	}

	client := &http.Client{Timeout: 15 * time.Second}
	pushDone := make(chan int, 1)
	go func() {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/push?channel=trading", bytes.NewReader(pushValidBody(t)))
		req.Header.Set("Authorization", "Bearer "+resilienceToken)
		req.Header.Set("X-Node-Id", "store1")
		req.Header.Set("Content-Type", "application/x-ndjson")
		resp, err := client.Do(req)
		if err != nil {
			pushDone <- 0
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		pushDone <- resp.StatusCode
	}()

	deadline := time.Now().Add(5 * time.Second)
	for pool.Stat().AcquiredConns() < 1 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if got := pool.Stat().AcquiredConns(); got < 1 {
		unlock()
		t.Fatalf("apply did not acquire a connection; acquired=%d", got)
	}
	time.Sleep(100 * time.Millisecond)

	helloBodyRaw, err := json.Marshal(wire.HelloRequest{
		NodeID:        "store1",
		SchemaVersion: 1,
		ConfigVersion: 0,
		Clock:         time.Now().UTC(),
	})
	if err != nil {
		unlock()
		t.Fatalf("marshal hello: %v", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/hello", bytes.NewReader(helloBodyRaw))
	if err != nil {
		unlock()
		t.Fatalf("build hello: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+resilienceToken)
	req.Header.Set("X-Node-Id", "store1")
	req.Header.Set("Content-Type", "application/json")
	helloStart := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		unlock()
		t.Fatalf("hello while apply busy: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		unlock()
		t.Fatalf("hello while apply busy status = %d, want 200", resp.StatusCode)
	}
	if elapsed := time.Since(helloStart); elapsed > 2*time.Second {
		unlock()
		t.Fatalf("hello took %s while apply busy, want fast", elapsed)
	}

	unlock()
	select {
	case status := <-pushDone:
		if status != http.StatusOK {
			t.Fatalf("blocked push status = %d, want 200", status)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("blocked push did not finish after unlock")
	}
}
