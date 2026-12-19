//go:build integration

package hub_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/hub"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

func loadHardeningHub(t *testing.T, mutate func(*hub.Options)) (*pgxpool.Pool, string, string) {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil {
		t.Fatalf("register hub node: %v", err)
	}
	pub, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen public: %v", err)
	}
	adm, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = pub.Close()
		t.Fatalf("listen admin: %v", err)
	}
	opts := hub.Options{
		NodeID:   "hub",
		Pool:     pool,
		Logger:   loadLogger(),
		Version:  "test",
		Registry: prometheus.NewRegistry(),
	}
	if mutate != nil {
		mutate(&opts)
	}
	srv, err := hub.New(opts)
	if err != nil {
		_ = pub.Close()
		_ = adm.Close()
		t.Fatalf("hub.New: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(runCtx, pub, adm, nil) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("hub.Run: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Errorf("hub.Run did not stop")
		}
		_ = pub.Close()
		_ = adm.Close()
	})
	return pool, "http://" + pub.Addr().String(), "http://" + adm.Addr().String()
}

func loadMetricSum(t *testing.T, adminURL, match string) float64 {
	t.Helper()
	resp, err := http.Get(adminURL + "/metrics") //nolint:gosec // local test listener
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	var total float64
	for _, line := range strings.Split(string(body), "\n") {
		if line == "" || strings.HasPrefix(line, "#") || !strings.Contains(line, match) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			t.Fatalf("parse metric line %q: %v", line, err)
		}
		total += v
	}
	return total
}

func getLoadTable(t *testing.T, baseURL, token, nodeID, loadID, snapshot, table, acceptEnc string) (int, http.Header, http.Header, []byte) {
	t.Helper()
	u := fmt.Sprintf("%s/v1/load/%s?snapshot=%s", baseURL, table, url.QueryEscape(snapshot))
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, u, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", nodeID)
	req.Header.Set("X-Load-Id", loadID)
	req.Header.Set("Accept-Encoding", acceptEnc)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", u, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", u, err)
	}
	enc := wire.Encoding(strings.TrimSpace(resp.Header.Get("Content-Encoding")))
	if enc != "" && enc != wire.EncIdentity {
		rc, err := wire.NewDecompressReader(strings.NewReader(string(raw)), enc)
		if err != nil {
			t.Fatalf("decompress %s (%s): %v", table, enc, err)
		}
		defer func() { _ = rc.Close() }()
		raw, err = io.ReadAll(rc)
		if err != nil {
			t.Fatalf("read decompressed %s: %v", table, err)
		}
	}
	return resp.StatusCode, resp.Header, resp.Trailer, raw
}

func TestLoadTable_SlowReaderAbortedAndConcurrentRejected(t *testing.T) {
	ctx := context.Background()
	// PullPoolSize=2 holds 1 slot for the load session's held snapshot and 1
	// slot for an active GET /v1/load/{table} stream.
	hubPool, hubURL, adminURL := loadHardeningHub(t, func(o *hub.Options) {
		o.PullMaxDuration = 300 * time.Millisecond
		o.PullMinBytesPerSec = 1 << 20
		o.PullPoolSize = 2
		o.MaxConcurrentLoads = 1
	})
	setupLoadSchema(t, hubPool)
	registerLoadConfig(t, hubPool)
	if err := admin.RegisterNodeWithToken(ctx, hubPool, "store1", "store", loadTestToken); err != nil {
		t.Fatalf("register store1: %v", err)
	}

	// Seed enough uncompressed CSV payload (> 8 MiB) to fill loopback TCP
	// buffers when the client refuses to read, and a few small price rows to
	// verify subsequent reads and HTTP trailers.
	loadExec(t, hubPool, `INSERT INTO public.product (product_id, sku, name)
		SELECT g, 'sku-' || g, repeat('x', 4096) FROM generate_series(1, 2500) g`)
	loadExec(t, hubPool, `INSERT INTO public.price (store_id, product_id, price) VALUES
		('store1', 1, 10.50),
		('store1', 2, 20.75),
		('store1', 3, 30.00)`)

	begin := postLoadBegin(t, hubURL, loadTestToken, "store1")
	waitForCondition(t, 3*time.Second, "held snapshot in_use=1", func() bool {
		return loadMetricSum(t, adminURL, `hubsync_db_pool_in_use{class="pull"}`) == 1
	})

	u, err := url.Parse(hubURL)
	if err != nil {
		t.Fatalf("parse hub url: %v", err)
	}
	conn, err := net.DialTimeout("tcp", u.Host, time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()

	reqHead := fmt.Sprintf(
		"GET /v1/load/public.product?snapshot=%s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nX-Node-Id: store1\r\nX-Load-Id: %s\r\nAccept-Encoding: identity\r\n\r\n",
		url.QueryEscape(begin.Snapshot), u.Host, loadTestToken, begin.LoadID,
	)
	if _, err := io.WriteString(conn, reqHead); err != nil {
		t.Fatalf("write stalled load request: %v", err)
	}

	// Wait until the stalled stream holds both the session stream slot and the
	// second classPull slot. While it is active, a concurrent request on the
	// same load_id must be rejected by the per-session cap BEFORE classPull
	// (429 channel_busy with "already in progress", not "hub busy").
	waitForCondition(t, 2*time.Second, "stalled stream holding classPull=2", func() bool {
		return loadMetricSum(t, adminURL, `hubsync_db_pool_in_use{class="pull"}`) == 2
	})
	code, _, body := doHTTP(
		t, http.MethodGet,
		hubURL+"/v1/load/public.price?snapshot="+url.QueryEscape(begin.Snapshot),
		loadTestToken, "store1",
		map[string]string{"X-Load-Id": begin.LoadID, "Accept-Encoding": "identity"},
		"",
	)
	if code != http.StatusTooManyRequests {
		t.Fatalf("concurrent load table status = %d, want 429: %s", code, body)
	}
	envl := decodeEnvelope(t, body)
	if envl.Error.Code != "channel_busy" || !strings.Contains(envl.Error.Message, "already in progress") {
		t.Fatalf("concurrent load table error = %+v, want channel_busy / already in progress", envl.Error)
	}
	if sat := loadMetricSum(t, adminURL, `hubsync_db_pool_saturated_total{class="pull"}`); sat != 0 {
		t.Fatalf("classPull saturated_total = %v, want 0 (session stream cap runs before classPull)", sat)
	}

	// The stalled reader must be aborted promptly by the watchdog / max duration
	// and release its DB connection, classPull slot, and session stream slot.
	waitForCondition(t, 3*time.Second, "load stream abort metric", func() bool {
		return loadMetricSum(t, adminURL, `hubsync_stream_aborted_total{direction="load",`) >= 1
	})
	waitForCondition(t, 3*time.Second, "classPull returned to 1", func() bool {
		return loadMetricSum(t, adminURL, `hubsync_db_pool_in_use{class="pull"}`) == 1
	})
	waitForCondition(t, 3*time.Second, "only held snapshot idle in txn", func() bool {
		return idleInTxnCount(t, hubPool) == 1
	})
	_ = conn.Close()

	// Subsequent legitimate table loads on the same session must succeed with
	// intact X-Load-Rows and X-Load-Bytes trailers (both identity and zstd).
	for _, enc := range []string{"identity", "zstd"} {
		t.Run("trailers/"+enc, func(t *testing.T) {
			status, _, trailers, data := getLoadTable(
				t, hubURL, loadTestToken, "store1", begin.LoadID, begin.Snapshot, "public.price", enc,
			)
			if status != http.StatusOK {
				t.Fatalf("status = %d, want 200: %s", status, data)
			}
			if got := trailers.Get("X-Load-Rows"); got != "3" {
				t.Fatalf("X-Load-Rows trailer = %q, want 3 (body=%q)", got, data)
			}
			wantBytes := strconv.Itoa(len(data))
			if got := trailers.Get("X-Load-Bytes"); got != wantBytes {
				t.Fatalf("X-Load-Bytes trailer = %q, want %s (body=%q)", got, wantBytes, data)
			}
		})
	}

	if finishCode, finishBody := postLoadFinish(t, hubURL, loadTestToken, "store1", begin.LoadID); finishCode != http.StatusOK {
		t.Fatalf("load finish status = %d: %s", finishCode, finishBody)
	}
	waitForCondition(t, 3*time.Second, "classPull returned to 0 after finish", func() bool {
		return loadMetricSum(t, adminURL, `hubsync_db_pool_in_use{class="pull"}`) == 0
	})
}
