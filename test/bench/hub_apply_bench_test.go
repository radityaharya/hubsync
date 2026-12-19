//go:build integration && bench

package bench_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
	bench "hubsync/test/bench"
)

const (
	hubApplyDefaultSpokes     = 100
	hubApplyDefaultRows       = 300
	hubApplyFullRows          = 130_000
	hubApplyThresholdRowsPer  = 10000.0
	hubApplyWorkers           = 16
	hubApplyTableName         = "public.stocktake_line"
	hubApplyChannel           = "stocktake"
	hubApplyPoolConns         = 64
	hubApplyRunTimeout        = 12 * time.Hour
	hubApplyMaxResponseBytes  = 64 << 10
	hubApplyRetryFallbackSecs = 2
)

// BenchmarkHubApply_16Workers_100Spokes posts one pre-built wire batch per
// simulated spoke concurrently through the real hub (testutil.StartHub, whose
// hub default is ApplyWorkers=16, backed by a pool of 64 connections) into a
// 10-column stocktake_line table with a composite PK and one secondary index.
// Each spoke retries 429 channel_busy after the server's retry_after_s.
// Threshold: at least 10,000 rows/s sustained over the whole run (spec section
// 12). Rows per spoke default to 300; 130,000 when HS_BENCH_FULL=1, overridable
// with HS_BENCH_STOCKTAKE_ROWS. HS_BENCH_SPOKES overrides the spoke count.
func BenchmarkHubApply_16Workers_100Spokes(b *testing.B) {
	r := runHubApply(b)
	b.ReportMetric(r.rowsPerSec, "rows/s")
	b.ReportMetric(float64(r.p50Req.Microseconds())/1000, "p50-ms")
	b.ReportMetric(float64(r.p95Req.Microseconds())/1000, "p95-ms")
}

// TestHubApply_Throughput runs the same 100-spoke push through the hub as the
// benchmark and reports rows/s and 429 count as PERF lines, so make bench-check
// tracks them. Informational: hub apply is bound by a shared runner's Postgres.
func TestHubApply_Throughput(t *testing.T) {
	r := runHubApply(t)
	perfMetric(t, "hub_apply_rows_per_s", r.rowsPerSec, "rows/s", higherIsBetter, false)
	perfMetric(t, "hub_apply_p95_request_ms", float64(r.p95Req.Microseconds())/1000, "ms", lowerIsBetter, false)
	perfMetric(t, "hub_apply_busy_429", float64(r.busy), "requests", lowerIsBetter, false)
}

type hubApplyResult struct {
	rowsPerSec     float64
	p50Req, p95Req time.Duration
	busy           int64
}

func runHubApply(b testing.TB) hubApplyResult {
	ctx := context.Background()
	spokes := envInt(b, "HS_BENCH_SPOKES", hubApplyDefaultSpokes)
	rowsPerSpoke := hubApplyDefaultRows
	if fullRun() {
		rowsPerSpoke = hubApplyFullRows
	}
	rowsPerSpoke = envInt(b, "HS_BENCH_STOCKTAKE_ROWS", rowsPerSpoke)
	if spokes <= 0 || rowsPerSpoke <= 0 {
		b.Fatalf("spokes=%d rowsPerSpoke=%d must be positive", spokes, rowsPerSpoke)
	}
	b.Logf("machine: %s", bench.MachineInfo())

	pool := newNamedMigratedPool(b, "hub", hubApplyPoolConns)
	pgSettings, err := postgresSettings(ctx, pool)
	if err != nil {
		b.Fatalf("read postgres settings: %v", err)
	}
	b.Logf("pg settings: %s", pgSettings)
	hub := testutil.StartHub(b, testutil.WithHubPool(pool))

	setupStart := time.Now()
	if err := setupHubApplySchema(ctx, pool); err != nil {
		b.Fatalf("hub apply schema: %v", err)
	}
	spokeList, err := buildHubApplySpokes(ctx, pool, spokes, rowsPerSpoke)
	if err != nil {
		b.Fatalf("build hub apply batches: %v", err)
	}
	setupDur := time.Since(setupStart)
	b.Logf("hub apply setup: spokes=%d rows_per_spoke=%d total_rows=%d setup_s=%.2f",
		spokes, rowsPerSpoke, spokes*rowsPerSpoke, setupDur.Seconds())

	runCtx, cancelRun := context.WithTimeout(ctx, hubApplyRunTimeout)
	defer cancelRun()

	client := &http.Client{Transport: &http.Transport{
		MaxIdleConns:        spokes * 2,
		MaxIdleConnsPerHost: spokes * 2,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}}
	defer client.CloseIdleConnections()

	outcomes := make([]spokeOutcome, len(spokeList))
	var busyTotal atomic.Int64
	var firstFail atomic.Pointer[spokeFailure]
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	for i := range spokeList {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			sb := spokeList[idx]
			res := postSpokeBatch(runCtx, client, hub.URL, sb)
			outcomes[idx] = res
			busyTotal.Add(res.busyCount)
			if res.err != nil && !errors.Is(res.err, context.Canceled) {
				// Record the spoke that failed first: the others then fail
				// with "context canceled", which hides the cause.
				firstFail.CompareAndSwap(nil, &spokeFailure{node: res.node, err: res.err})
				cancelRun()
			}
		}(i)
	}

	runStart := time.Now()
	close(startCh)
	wg.Wait()
	elapsed := time.Since(runStart)
	if elapsed <= 0 {
		elapsed = time.Nanosecond
	}

	var firstErr error
	if f := firstFail.Load(); f != nil {
		firstErr = fmt.Errorf("spoke %s: %w", f.node, f.err)
	}
	reqDur := make([]time.Duration, 0, len(outcomes))
	spokeDur := make([]time.Duration, 0, len(outcomes))
	for _, o := range outcomes {
		if o.err != nil && firstErr == nil {
			firstErr = fmt.Errorf("spoke %s: %w", o.node, o.err)
		}
		if o.reqDur > 0 {
			reqDur = append(reqDur, o.reqDur)
		}
		if o.spokeDur > 0 {
			spokeDur = append(spokeDur, o.spokeDur)
		}
	}
	if firstErr != nil {
		b.Fatalf("hub apply run failed: %v", firstErr)
	}
	if len(reqDur) != len(spokeList) {
		b.Fatalf("successful batches = %d, want %d", len(reqDur), len(spokeList))
	}

	totalRows := int64(spokes) * int64(rowsPerSpoke)
	if err := verifyHubApplyRows(ctx, pool, totalRows); err != nil {
		b.Fatalf("verify hub apply rows: %v", err)
	}

	rowsPerSec := float64(totalRows) / elapsed.Seconds()
	p50Req := bench.Percentile(reqDur, 50)
	p95Req := bench.Percentile(reqDur, 95)
	maxReq := bench.Percentile(reqDur, 100)
	p50Spoke := bench.Percentile(spokeDur, 50)
	p95Spoke := bench.Percentile(spokeDur, 95)
	maxSpoke := bench.Percentile(spokeDur, 100)
	verdict := bench.VerdictPass
	if rowsPerSec < hubApplyThresholdRowsPer {
		verdict = bench.VerdictMiss
	}
	b.Logf("machine_end: %s", bench.MachineInfo())
	b.Logf("HUB_APPLY spokes=%d rows_per_spoke=%d total_rows=%d workers=%d setup_s=%.2f elapsed_s=%.2f rows_per_sec=%.1f threshold_rows_per_sec=%.0f verdict=%s busy_429=%d p50_req_ms=%.2f p95_req_ms=%.2f max_req_ms=%.2f p50_spoke_ms=%.2f p95_spoke_ms=%.2f max_spoke_ms=%.2f",
		spokes, rowsPerSpoke, totalRows, hubApplyWorkers, setupDur.Seconds(),
		elapsed.Seconds(), rowsPerSec, hubApplyThresholdRowsPer, verdict,
		busyTotal.Load(),
		float64(p50Req.Microseconds())/1000, float64(p95Req.Microseconds())/1000, float64(maxReq.Microseconds())/1000,
		float64(p50Spoke.Microseconds())/1000, float64(p95Spoke.Microseconds())/1000, float64(maxSpoke.Microseconds())/1000)

	measured := fmt.Sprintf("%.1f rows/s sustained over %.2f s for %d rows; 429 channel_busy=%d; per-batch request latency p50 %.1f ms, p95 %.1f ms, max %.1f ms; per-spoke completion p50 %.1f ms, p95 %.1f ms, max %.1f ms; setup %.1f s",
		rowsPerSec, elapsed.Seconds(), totalRows, busyTotal.Load(),
		float64(p50Req.Microseconds())/1000, float64(p95Req.Microseconds())/1000, float64(maxReq.Microseconds())/1000,
		float64(p50Spoke.Microseconds())/1000, float64(p95Spoke.Microseconds())/1000, float64(maxSpoke.Microseconds())/1000,
		setupDur.Seconds())
	recordBenchResult(b, bench.Result{
		Threshold: "Hub apply: at least 10,000 rows/s sustained across 16 workers with 100 spokes posting stocktakes",
		Measured:  measured,
		Verdict:   verdict,
		Size:      fmt.Sprintf("spokes=%d rows_per_spoke=%d total_rows=%d (HS_BENCH_FULL=%t)", spokes, rowsPerSpoke, totalRows, fullRun()),
		Settings:  benchSettingsLine(pgSettings),
		Date:      todayUTC(),
	})
	return hubApplyResult{rowsPerSec: rowsPerSec, p50Req: p50Req, p95Req: p95Req, busy: busyTotal.Load()}
}

type spokeBatch struct {
	nodeID string
	token  string
	body   []byte
}

func setupHubApplySchema(ctx context.Context, pool *pgxpool.Pool) error {
	stmts := []string{
		`CREATE TABLE public.stocktake_line (
			store_id     int NOT NULL,
			stocktake_id bigint NOT NULL,
			line_no      int NOT NULL,
			item_id      bigint NOT NULL,
			sku          text NOT NULL,
			counted_qty  numeric(12,3) NOT NULL,
			counted_at   timestamptz NOT NULL,
			counted_by   text NOT NULL,
			note         text NOT NULL,
			updated_at   timestamptz NOT NULL,
			PRIMARY KEY (store_id, stocktake_id, line_no)
		)`,
		`CREATE INDEX stocktake_line_item_idx ON public.stocktake_line (item_id)`,
		`INSERT INTO hs_channel (channel, priority, max_rows, reserved_workers)
		 VALUES ($1, 90, 50000, 0)
		 ON CONFLICT (channel) DO UPDATE
		 SET priority = EXCLUDED.priority, max_rows = EXCLUDED.max_rows, reserved_workers = EXCLUDED.reserved_workers`,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		 VALUES ($2, $1, 'statement', ARRAY['store_id','stocktake_id','line_no'])
		 ON CONFLICT (table_name) DO UPDATE
		 SET channel = EXCLUDED.channel, capture_mode = EXCLUDED.capture_mode, pk_cols = EXCLUDED.pk_cols`,
		// The hub applies only tables routed from the pushing group to hub
		// (D-037.1); without the route every row would be skipped.
		`INSERT INTO hs_route (table_name, from_group, to_group) VALUES ($1, 'store', 'hub')
		 ON CONFLICT (table_name, from_group, to_group) DO NOTHING`,
	}
	for i, q := range stmts {
		var err error
		switch i {
		case 2:
			_, err = pool.Exec(ctx, q, hubApplyChannel)
		case 3:
			_, err = pool.Exec(ctx, q, hubApplyChannel, hubApplyTableName)
		case 4:
			_, err = pool.Exec(ctx, q, hubApplyTableName)
		default:
			_, err = pool.Exec(ctx, q)
		}
		if err != nil {
			return fmt.Errorf("statement %d: %w", i+1, err)
		}
	}
	return nil
}

func buildHubApplySpokes(ctx context.Context, pool *pgxpool.Pool, spokes, rowsPerSpoke int) ([]spokeBatch, error) {
	list := make([]spokeBatch, 0, spokes)
	for i := 1; i <= spokes; i++ {
		nodeID := fmt.Sprintf("store-%03d", i)
		token := "m4-bench-token-" + nodeID
		if err := admin.RegisterNodeWithToken(ctx, pool, nodeID, "store", token); err != nil {
			return nil, fmt.Errorf("register %s: %w", nodeID, err)
		}
		body, err := buildHubApplyBatch(nodeID, int64(i), rowsPerSpoke)
		if err != nil {
			return nil, fmt.Errorf("build batch %s: %w", nodeID, err)
		}
		list = append(list, spokeBatch{nodeID: nodeID, token: token, body: body})
	}
	if _, err := pool.Exec(ctx,
		`UPDATE hs_node SET status = 'active' WHERE node_group = 'store'`); err != nil {
		return nil, fmt.Errorf("activate spoke nodes: %w", err)
	}
	return list, nil
}

func buildHubApplyBatch(nodeID string, storeID int64, rows int) ([]byte, error) {
	var buf bytes.Buffer
	cw, err := wire.NewCompressWriter(&buf, wire.EncZstd)
	if err != nil {
		return nil, fmt.Errorf("compress writer: %w", err)
	}
	enc := wire.NewEncoder(cw)
	batchID, err := uuid.NewV7()
	if err != nil {
		return nil, fmt.Errorf("batch id: %w", err)
	}
	hdr := wire.Header{
		BatchID:       batchID,
		Node:          nodeID,
		Channel:       hubApplyChannel,
		SchemaVersion: 1,
		FromNo:        0,
		ToNo:          1,
		TxnCount:      1,
		RowCount:      rows,
	}
	if err := enc.WriteHeader(&hdr); err != nil {
		return nil, fmt.Errorf("write header: %w", err)
	}
	var pkBuf, rowBuf []byte
	for line := 1; line <= rows; line++ {
		lineNo := int64(line)
		itemID := lineNo%10000 + 1
		pkBuf = appendStocktakePK(pkBuf[:0], storeID, 1, lineNo)
		rowBuf = appendStocktakeRow(rowBuf[:0], storeID, 1, lineNo, itemID)
		if err := enc.WriteRow(&wire.Row{
			C:      1,
			Seq:    lineNo,
			Origin: nodeID,
			T:      hubApplyTableName,
			Op:     "I",
			PK:     json.RawMessage(pkBuf),
			Row:    json.RawMessage(rowBuf),
		}); err != nil {
			return nil, fmt.Errorf("write row %d: %w", line, err)
		}
	}
	if err := enc.Flush(); err != nil {
		return nil, fmt.Errorf("flush: %w", err)
	}
	if err := cw.Close(); err != nil {
		return nil, fmt.Errorf("close compressor: %w", err)
	}
	return buf.Bytes(), nil
}

func appendStocktakePK(dst []byte, storeID, stocktakeID, lineNo int64) []byte {
	dst = append(dst, `{"store_id":`...)
	dst = strconv.AppendInt(dst, storeID, 10)
	dst = append(dst, `,"stocktake_id":`...)
	dst = strconv.AppendInt(dst, stocktakeID, 10)
	dst = append(dst, `,"line_no":`...)
	dst = strconv.AppendInt(dst, lineNo, 10)
	dst = append(dst, '}')
	return dst
}

func appendStocktakeRow(dst []byte, storeID, stocktakeID, lineNo, itemID int64) []byte {
	dst = append(dst, `{"store_id":`...)
	dst = strconv.AppendInt(dst, storeID, 10)
	dst = append(dst, `,"stocktake_id":`...)
	dst = strconv.AppendInt(dst, stocktakeID, 10)
	dst = append(dst, `,"line_no":`...)
	dst = strconv.AppendInt(dst, lineNo, 10)
	dst = append(dst, `,"item_id":`...)
	dst = strconv.AppendInt(dst, itemID, 10)
	dst = append(dst, `,"sku":"SKU-`...)
	dst = strconv.AppendInt(dst, itemID, 10)
	dst = append(dst, `","counted_qty":1,"counted_at":"2026-12-16T02:11:09Z","counted_by":"`...)
	dst = append(dst, "store"...)
	dst = append(dst, `","note":"count","updated_at":"2026-12-16T02:11:09Z"}`...)
	return dst
}

type spokeOutcome struct {
	node      string
	reqDur    time.Duration
	spokeDur  time.Duration
	busyCount int64
	err       error
}

// postSpokeBatch posts one pre-built batch for a spoke, retrying 429
// channel_busy after retry_after_s until it succeeds or ctx ends.
func postSpokeBatch(ctx context.Context, client *http.Client, hubURL string, sb spokeBatch) spokeOutcome {
	out := spokeOutcome{node: sb.nodeID}
	start := time.Now()
	for {
		if err := ctx.Err(); err != nil {
			out.err = fmt.Errorf("context ended: %w", err)
			out.spokeDur = time.Since(start)
			return out
		}
		reqStart := time.Now()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost,
			hubURL+"/v1/push?channel="+url.QueryEscape(hubApplyChannel), bytes.NewReader(sb.body))
		if err != nil {
			out.err = fmt.Errorf("new request: %w", err)
			out.spokeDur = time.Since(start)
			return out
		}
		req.Header.Set("Authorization", "Bearer "+sb.token)
		req.Header.Set("X-Node-Id", sb.nodeID)
		req.Header.Set("Content-Type", "application/x-ndjson")
		req.Header.Set("Content-Encoding", string(wire.EncZstd))
		resp, err := client.Do(req)
		if err != nil {
			out.err = fmt.Errorf("post: %w", err)
			out.spokeDur = time.Since(start)
			return out
		}
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, hubApplyMaxResponseBytes))
		closeErr := resp.Body.Close()
		if readErr != nil {
			out.err = fmt.Errorf("read response: %w", readErr)
			out.spokeDur = time.Since(start)
			return out
		}
		if closeErr != nil {
			out.err = fmt.Errorf("close response: %w", closeErr)
			out.spokeDur = time.Since(start)
			return out
		}
		switch resp.StatusCode {
		case http.StatusOK:
			var parsed struct {
				Result string `json:"result"`
			}
			if err := json.Unmarshal(raw, &parsed); err != nil {
				out.err = fmt.Errorf("decode result %q: %w", truncateErrorText(raw), err)
				out.spokeDur = time.Since(start)
				return out
			}
			if parsed.Result != "applied" {
				out.err = fmt.Errorf("push result %q, want applied", parsed.Result)
				out.spokeDur = time.Since(start)
				return out
			}
			out.reqDur = time.Since(reqStart)
			out.spokeDur = time.Since(start)
			return out
		case http.StatusTooManyRequests:
			out.busyCount++
			retry := hubApplyRetryFallbackSecs
			var env wire.Envelope
			if json.Unmarshal(raw, &env) == nil && env.Error.RetryAfterS > 0 {
				retry = env.Error.RetryAfterS
			} else if ra := resp.Header.Get("Retry-After"); ra != "" {
				if n, aerr := strconv.Atoi(ra); aerr == nil && n > 0 {
					retry = n
				}
			}
			timer := time.NewTimer(time.Duration(retry) * time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				out.err = fmt.Errorf("context ended during retry wait: %w", ctx.Err())
				out.spokeDur = time.Since(start)
				return out
			case <-timer.C:
			}
		default:
			out.err = fmt.Errorf("status %d: %s", resp.StatusCode, truncateErrorText(raw))
			out.spokeDur = time.Since(start)
			return out
		}
	}
}

func truncateErrorText(raw []byte) string {
	const max = 256
	if len(raw) > max {
		return string(raw[:max]) + "..."
	}
	return string(raw)
}

func verifyHubApplyRows(ctx context.Context, pool *pgxpool.Pool, want int64) error {
	var got int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM public.stocktake_line`).Scan(&got); err != nil {
		return fmt.Errorf("count stocktake_line: %w", err)
	}
	if got != want {
		return fmt.Errorf("stocktake_line rows = %d, want %d", got, want)
	}
	return nil
}

type spokeFailure struct {
	node string
	err  error
}
