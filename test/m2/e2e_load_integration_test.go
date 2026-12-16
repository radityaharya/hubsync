//go:build integration

package m2_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/db"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

const (
	m2ProductDDL = `CREATE TABLE public.product (
		product_id int    PRIMARY KEY,
		sku        text   NOT NULL,
		name       text   NOT NULL
	)`
	m2PriceDDL = `CREATE TABLE public.price (
		store_id   text           NOT NULL,
		product_id int            NOT NULL REFERENCES public.product (product_id) DEFERRABLE INITIALLY IMMEDIATE,
		price      numeric(14,2)  NOT NULL,
		PRIMARY KEY (store_id, product_id)
	)`
	m2ProbeDDL = `CREATE TABLE public.probe (
		id   int         PRIMARY KEY,
		ts   timestamptz NOT NULL,
		tick bigint      NOT NULL
	)`
)

const m2LoadConfig = `version: 1
channels:
  catalog:
    priority: 10
    reserved_workers: 2
  trading:
    priority: 20
    reserved_workers: 8
tables:
  public.product:
    channel: catalog
    capture: row
  public.price:
    channel: catalog
    capture: row
  public.probe:
    channel: catalog
    capture: row
routes:
  - tables: [public.product, public.probe]
    flows: [hub->store]
  - tables: [public.price]
    flows: [hub->store]
    filter: "o.row_data->>'store_id' = :target"
`

const m2LoadChannel = "catalog"

func m2LoadRowCount(t testing.TB) int {
	t.Helper()
	if raw := strings.TrimSpace(os.Getenv("HS_M2_ROWS")); raw != "" {
		n := m2EnvPositiveInt(t, "HS_M2_ROWS", 0)
		if n <= 0 {
			t.Fatalf("HS_M2_ROWS=%q is not positive", raw)
		}
		return n
	}
	if os.Getenv("HS_M2_FULL") == "1" {
		return 1_000_000
	}
	return 50_000
}

func m2Percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

type m2ProbeSample struct {
	tick     int64
	ts       time.Time
	observed time.Time
}

func TestM2_NewSpokeLoadsThenFollowsLive(t *testing.T) {
	ctx := context.Background()
	rows := m2LoadRowCount(t)
	t.Logf("HS_M2 load row count: %d", rows)

	h := testutil.StartHub(t)
	for _, ddl := range []string{m2ProductDDL, m2PriceDDL, m2ProbeDDL} {
		m2Exec(t, h.Pool, ddl)
	}
	_, cfgVersion := m2ApplySync(t, h.Pool, m2LoadConfig, map[string][]string{
		"public.product": {"product_id"},
		"public.price":   {"store_id", "product_id"},
		"public.probe":   {"id"},
	})
	if cfgVersion != 1 {
		t.Fatalf("config_version = %d, want 1", cfgVersion)
	}

	// Preload before the agent registers (and before capture triggers exist so
	// the preload does not flood the outbox).
	m2Exec(t, h.Pool, `INSERT INTO public.product (product_id, sku, name)
		SELECT g, 'sku-' || g, 'name-' || g FROM generate_series(1, $1::int) g`, rows)
	priceRows := 10_000
	if rows < priceRows {
		priceRows = rows
	}
	m2Exec(t, h.Pool, `INSERT INTO public.price (store_id, product_id, price)
		SELECT 'store1', g, (g % 1000)::numeric + 0.25 FROM generate_series(1, $1::int) g`, priceRows)
	m2Exec(t, h.Pool, `INSERT INTO public.price (store_id, product_id, price)
		SELECT 'store2', g, (g % 1000)::numeric + 0.50 FROM generate_series(1, $1::int) g`, priceRows)
	m2Exec(t, h.Pool, `INSERT INTO public.probe (id, ts, tick)
		VALUES (1, '1970-01-01T00:00:00Z', 0)`)

	inst := admin.NewCaptureInstaller(h.Pool)
	for _, table := range []string{"public.product", "public.price", "public.probe"} {
		if err := inst.Install(ctx, table); err != nil {
			t.Fatalf("capture install %s: %v", table, err)
		}
	}

	const nodeID = "store1"
	spokePool := m2NewSpoke(t, nodeID, m2ProductDDL, m2PriceDDL, m2ProbeDDL)
	token := m2RegisterNode(t, h.Pool, nodeID)

	// Probe poller: watches the spoke probe row and records when each writer
	// tick becomes visible.
	var samplesMu sync.Mutex
	var samples []m2ProbeSample
	pollCtx, cancelPoll := context.WithCancel(context.Background())
	var pollWG sync.WaitGroup
	pollWG.Add(1)
	go func() {
		defer pollWG.Done()
		var lastTick int64
		for {
			select {
			case <-pollCtx.Done():
				return
			default:
			}
			var tick int64
			var ts time.Time
			err := spokePool.QueryRow(pollCtx,
				`SELECT tick, ts FROM public.probe WHERE id = 1`).Scan(&tick, &ts)
			if err == nil && tick > lastTick {
				now := time.Now()
				samplesMu.Lock()
				samples = append(samples, m2ProbeSample{tick: tick, ts: ts.UTC(), observed: now})
				samplesMu.Unlock()
				lastTick = tick
			}
			select {
			case <-pollCtx.Done():
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	var stopPollOnce sync.Once
	stopPoll := func() {
		stopPollOnce.Do(func() {
			cancelPoll()
			pollWG.Wait()
		})
	}
	t.Cleanup(stopPoll)

	// Hub writer: a few writes per second through captured triggers plus the
	// probe row updated every 200 ms.
	writerCtx, cancelWriter := context.WithCancel(context.Background())
	var writerWG sync.WaitGroup
	var writerErrMu sync.Mutex
	var writerErr error
	setWriterErr := func(err error) {
		writerErrMu.Lock()
		if writerErr == nil {
			writerErr = err
		}
		writerErrMu.Unlock()
	}
	var writerTicks atomic.Int64
	updateBase := rows
	if updateBase > 1000 {
		updateBase = 1000
	}
	if updateBase < 1 {
		updateBase = 1
	}
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for i := 1; ; i++ {
			select {
			case <-writerCtx.Done():
				return
			default:
			}
			ts := time.Now().UTC()
			err := db.InTx(writerCtx, h.Pool, func(tx pgx.Tx) error {
				if _, err := tx.Exec(writerCtx,
					`UPDATE public.product SET name = $1 WHERE product_id = $2`,
					fmt.Sprintf("live-%d", i), 1+(i-1)%updateBase); err != nil {
					return err
				}
				if _, err := tx.Exec(writerCtx,
					`INSERT INTO public.product (product_id, sku, name)
					 VALUES ($1, 'live', $2)
					 ON CONFLICT (product_id) DO UPDATE SET name = EXCLUDED.name`,
					rows+1000+i, fmt.Sprintf("new-%d", i)); err != nil {
					return err
				}
				if _, err := tx.Exec(writerCtx,
					`UPDATE public.probe SET ts = $1, tick = $2 WHERE id = 1`,
					ts, int64(i)); err != nil {
					return err
				}
				return nil
			})
			if err != nil {
				if writerCtx.Err() == nil {
					setWriterErr(fmt.Errorf("hub writer: %w", err))
				}
				return
			}
			writerTicks.Add(1)
			select {
			case <-writerCtx.Done():
				return
			case <-time.After(200 * time.Millisecond):
			}
		}
	}()
	var stopWriterOnce sync.Once
	stopWriter := func() {
		stopWriterOnce.Do(func() {
			cancelWriter()
			writerWG.Wait()
			writerErrMu.Lock()
			err := writerErr
			writerErrMu.Unlock()
			if err != nil {
				t.Errorf("hub writer failed: %v", err)
			}
		})
	}
	t.Cleanup(stopWriter)

	// Wait for the first live write so writes are happening while the load runs.
	deadline := time.Now().Add(10 * time.Second)
	for writerTicks.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if writerTicks.Load() < 1 {
		t.Fatal("hub writer did not start")
	}

	a := m2NewAgent(t, h.URL, nodeID, token, spokePool, nil)
	loadStart := time.Now()
	a.start(t)

	var loadingAt, activeAt time.Time
	deadline = time.Now().Add(30 * time.Minute)
	for {
		status := m2NodeStatus(t, h.Pool, nodeID)
		now := time.Now()
		if status == "loading" && loadingAt.IsZero() {
			loadingAt = now
		}
		if status == "active" {
			activeAt = now
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("spoke load did not become active within 30m (status=%q)", status)
		}
		time.Sleep(10 * time.Millisecond)
	}
	loadDoneAt := activeAt
	if loadingAt.IsZero() {
		loadingAt = loadStart
	}
	loadedRows := m2QueryInt(t, spokePool, `
		SELECT (SELECT count(*) FROM public.product)
		     + (SELECT count(*) FROM public.price)
		     + (SELECT count(*) FROM public.probe)`)
	loadElapsed := activeAt.Sub(loadingAt)
	if loadElapsed <= 0 {
		loadElapsed = time.Millisecond
	}
	t.Logf("load throughput: %d rows in %s (%.0f rows/s)", loadedRows, loadElapsed,
		float64(loadedRows)/loadElapsed.Seconds())
	t.Logf("writer ticks at load completion: %d", writerTicks.Load())

	// Live writes continue for 20 s after the load completes.
	time.Sleep(20 * time.Second)
	stopWriter()
	if err := ctx.Err(); err != nil {
		t.Fatalf("context ended: %v", err)
	}

	m2WaitDigestEqual(t, 5*time.Minute, "spoke product == hub", spokePool, h.Pool,
		"public.product", "", "", "product_id")
	m2WaitDigestEqual(t, 5*time.Minute, "spoke price == hub store1", spokePool, h.Pool,
		"public.price", "", "WHERE store_id = 'store1'", "store_id, product_id")
	m2WaitDigestEqual(t, 5*time.Minute, "spoke probe == hub", spokePool, h.Pool,
		"public.probe", "", "", "id")

	finalTick := m2QueryInt(t, spokePool, `SELECT tick FROM public.probe WHERE id = 1`)
	m2WaitFor(t, 5*time.Second, "probe poller observed final tick", func() (bool, error) {
		samplesMu.Lock()
		defer samplesMu.Unlock()
		for i := len(samples) - 1; i >= 0; i-- {
			if samples[i].tick == finalTick {
				return true, nil
			}
		}
		return false, nil
	})
	stopPoll()

	samplesMu.Lock()
	allSamples := append([]m2ProbeSample(nil), samples...)
	samplesMu.Unlock()
	var latencies []time.Duration
	for _, s := range allSamples {
		if !s.ts.After(loadDoneAt) {
			continue
		}
		d := s.observed.Sub(s.ts)
		if d < 0 {
			d = 0
		}
		latencies = append(latencies, d)
	}
	if len(latencies) == 0 {
		t.Fatal("no live probe samples after the load completed")
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p50 := m2Percentile(latencies, 0.50)
	p95 := m2Percentile(latencies, 0.95)
	maxLat := latencies[len(latencies)-1]
	t.Logf("live latency: samples=%d p50=%s p95=%s max=%s", len(latencies), p50, p95, maxLat)
	if p95 >= 30*time.Second {
		t.Errorf("live p95 latency = %s, want < 30s", p95)
	}

	m2AssertNoDuplicateApplied(t, spokePool)

	maxCommit := m2MaxCommitNo(t, h.Pool, m2LoadChannel)
	m2WaitCursorAcked(t, h.Pool, nodeID, m2LoadChannel, maxCommit, 60*time.Second)
	if got := m2QueryInt(t, h.Pool,
		`SELECT acked_no FROM hs_cursor WHERE peer = $1 AND channel = $2`,
		nodeID, m2LoadChannel); got != maxCommit {
		t.Fatalf("hub cursor acked_no = %d, want max commit_no %d", got, maxCommit)
	}
}

type m2CutLoadTransport struct {
	base    http.RoundTripper
	entered chan struct{}
	cut     chan struct{}
	once    sync.Once
}

func (t *m2CutLoadTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if req.Method == http.MethodGet &&
		strings.HasPrefix(req.URL.Path, "/v1/load/") &&
		resp.StatusCode == http.StatusOK {
		resp.Body = &m2CutLoadBody{
			rc:      resp.Body,
			ctx:     req.Context(),
			entered: t.entered,
			cut:     t.cut,
			once:    &t.once,
		}
	}
	return resp, nil
}

type m2CutLoadBody struct {
	rc      io.ReadCloser
	ctx     context.Context
	entered chan struct{}
	cut     chan struct{}
	once    *sync.Once
	passed  int64
}

func (b *m2CutLoadBody) Read(p []byte) (int, error) {
	b.once.Do(func() { close(b.entered) })
	select {
	case <-b.cut:
		if b.passed == 0 {
			// Let a few bytes of the compressed frame through so this is a
			// mid-stream cut, not an empty stream.
			if len(p) > 8 {
				p = p[:8]
			}
			n, err := b.rc.Read(p)
			b.passed += int64(n)
			return n, err
		}
		return 0, io.ErrUnexpectedEOF
	case <-b.ctx.Done():
		return 0, b.ctx.Err()
	}
}

func (b *m2CutLoadBody) Close() error { return b.rc.Close() }

type m2BlockingLoadTransport struct {
	base    http.RoundTripper
	entered chan struct{}
	once    sync.Once
}

func (t *m2BlockingLoadTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if req.Method == http.MethodGet &&
		strings.HasPrefix(req.URL.Path, "/v1/load/") &&
		resp.StatusCode == http.StatusOK {
		resp.Body = &m2BlockingBody{
			rc:      resp.Body,
			ctx:     req.Context(),
			entered: t.entered,
			once:    &t.once,
		}
	}
	return resp, nil
}

type m2BlockingBody struct {
	rc      io.ReadCloser
	ctx     context.Context
	entered chan struct{}
	once    *sync.Once
}

func (b *m2BlockingBody) Read(_ []byte) (int, error) {
	b.once.Do(func() { close(b.entered) })
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b *m2BlockingBody) Close() error { return b.rc.Close() }

const m2RestartConfig = `version: 1
channels:
  catalog:
    priority: 10
tables:
  public.product:
    channel: catalog
    capture: row
routes:
  - tables: [public.product]
    flows: [hub->store]
`

func m2SetupRestartEnv(t testing.TB, rows int) (*testutil.Hub, *pgxpool.Pool, string) {
	t.Helper()
	ctx := context.Background()
	h := testutil.StartHub(t)
	m2Exec(t, h.Pool, m2ProductDDL)
	_, _ = m2ApplySync(t, h.Pool, m2RestartConfig, map[string][]string{"public.product": {"product_id"}})
	m2Exec(t, h.Pool, `INSERT INTO public.product (product_id, sku, name)
		SELECT g, 'sku-' || g, 'name-' || g FROM generate_series(1, $1::int) g`, rows)
	if err := admin.NewCaptureInstaller(h.Pool).Install(ctx, "public.product"); err != nil {
		t.Fatalf("capture install public.product: %v", err)
	}
	const nodeID = "store1"
	spokePool := m2NewSpoke(t, nodeID, m2ProductDDL)
	token := m2RegisterNode(t, h.Pool, nodeID)
	return h, spokePool, token
}

// T-LOAD-1 interrupt variant: kill (close) the agent during table streaming,
// start a new agent on the same database; the load restarts and the hub node
// ends active.
func TestM2_AgentRestartMidLoadResumes(t *testing.T) {
	rows := m2EnvPositiveInt(t, "HS_M2_RESTART_ROWS", 20_000)
	t.Logf("restart test row count: %d", rows)
	h, spokePool, token := m2SetupRestartEnv(t, rows)
	const nodeID = "store1"

	entered := make(chan struct{})
	cut := make(chan struct{})
	first := m2NewAgent(t, h.URL, nodeID, token, spokePool, func(o *agent.Options) {
		// Keep the first agent out of another load attempt while it is closed.
		o.PollInterval = 5 * time.Second
		o.HTTPClient.Transport = &m2CutLoadTransport{
			base:    o.HTTPClient.Transport,
			entered: entered,
			cut:     cut,
		}
	})
	first.start(t)
	select {
	case <-entered:
	case <-time.After(60 * time.Second):
		t.Fatal("first agent did not start streaming the load table")
	}
	if status := m2NodeStatus(t, h.Pool, nodeID); status != "loading" {
		t.Fatalf("hub node status during streaming = %q, want loading", status)
	}
	// Interrupt the stream mid-table, let Load fail and Run enter its retry
	// wait, then close the agent.
	close(cut)
	time.Sleep(time.Second)
	first.stop(t)
	if status := m2NodeStatus(t, h.Pool, nodeID); status != "loading" {
		t.Fatalf("hub node status after interrupted load = %q, want loading", status)
	}
	if n := m2QueryInt(t, spokePool, `SELECT count(*) FROM public.product`); n != 0 {
		t.Fatalf("spoke product rows after interrupted load = %d, want 0 (transaction rolled back)", n)
	}

	second := m2NewAgent(t, h.URL, nodeID, token, spokePool, nil)
	second.start(t)
	m2WaitNodeStatus(t, h.Pool, nodeID, "active", 120*time.Second)
	m2WaitNodeStatus(t, spokePool, nodeID, "active", 10*time.Second)
	m2WaitDigestEqual(t, 120*time.Second, "spoke product == hub after restart",
		spokePool, h.Pool, "public.product", "", "", "product_id")
	if got := m2QueryInt(t, spokePool, `SELECT count(*) FROM public.product`); got != int64(rows) {
		t.Fatalf("spoke product rows = %d, want %d", got, rows)
	}
	if status := m2NodeStatus(t, h.Pool, nodeID); status != "active" {
		t.Fatalf("hub node status = %q, want active", status)
	}
}

type m2ZeroCutTransport struct {
	base http.RoundTripper
}

func (t *m2ZeroCutTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if req.Method == http.MethodGet &&
		strings.HasPrefix(req.URL.Path, "/v1/load/") &&
		resp.StatusCode == http.StatusOK {
		resp.Body = &m2ZeroCutBody{rc: resp.Body}
	}
	return resp, nil
}

type m2ZeroCutBody struct{ rc io.ReadCloser }

func (b *m2ZeroCutBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (b *m2ZeroCutBody) Close() error             { return b.rc.Close() }

// T-LOAD-1 integrity variant: a load stream cut before the first compressed
// byte must fail the load, keep the spoke's old rows and status, and a later
// load must restart cleanly and succeed.
func TestM2_LoadCutBeforeFirstByte(t *testing.T) {
	ctx := context.Background()
	rows := 1000
	h, spokePool, token := m2SetupRestartEnv(t, rows)
	const nodeID = "store1"
	m2Exec(t, spokePool, `INSERT INTO public.product (product_id, sku, name) VALUES (999999, 'old', 'old')`)

	first := m2NewAgent(t, h.URL, nodeID, token, spokePool, func(o *agent.Options) {
		o.PollInterval = 5 * time.Second
		o.HTTPClient.Transport = &m2ZeroCutTransport{base: o.HTTPClient.Transport}
	})
	t.Cleanup(func() { first.stop(t) })

	if err := first.Agent.Load(ctx); err == nil {
		t.Fatal("Load succeeded on a load stream cut before the first compressed byte")
	} else if !errors.Is(err, wire.ErrUnavailable) {
		t.Errorf("Load error = %v, want transport-class unavailable", err)
	}
	if status := m2NodeStatus(t, h.Pool, nodeID); status == "active" {
		t.Fatalf("hub node status = active after zero-byte load stream (spoke rows=%d), want not active",
			m2QueryInt(t, spokePool, `SELECT count(*) FROM public.product`))
	}
	if status := m2NodeStatus(t, spokePool, nodeID); status != "needs_load" {
		t.Fatalf("spoke node status = %q, want needs_load", status)
	}
	if n := m2QueryInt(t, spokePool, `SELECT count(*) FROM public.product`); n != 1 {
		t.Fatalf("spoke product rows = %d, want old row preserved (1)", n)
	}
	if name := m2QueryString(t, spokePool, `SELECT name FROM public.product WHERE product_id = 999999`); name != "old" {
		t.Fatalf("spoke old row name = %q, want old", name)
	}

	second := m2NewAgent(t, h.URL, nodeID, token, spokePool, nil)
	t.Cleanup(func() { second.stop(t) })
	if err := second.Agent.Load(ctx); err != nil {
		t.Fatalf("second Load: %v", err)
	}
	m2WaitNodeStatus(t, h.Pool, nodeID, "active", 10*time.Second)
	m2WaitNodeStatus(t, spokePool, nodeID, "active", 10*time.Second)
	m2WaitDigestEqual(t, 30*time.Second, "spoke product == hub after retry",
		spokePool, h.Pool, "public.product", "", "", "product_id")
	if got := m2QueryInt(t, spokePool, `SELECT count(*) FROM public.product`); got != int64(rows) {
		t.Fatalf("spoke product rows = %d, want %d", got, rows)
	}
}

// T-LOAD-1 cancel variant: cancelling the load context while pgx CopyFrom's
// reader goroutine is reading from the zstd decoder must not race with the
// decoder Close and must not leak the reader goroutine.
func TestM2_AgentCancelMidLoadRace(t *testing.T) {
	ctx := context.Background()
	rows := 1000
	h, spokePool, token := m2SetupRestartEnv(t, rows)
	const nodeID = "store1"
	const iterations = 20
	baseline := runtime.NumGoroutine()
	for i := 0; i < iterations; i++ {
		entered := make(chan struct{})
		a := m2NewAgent(t, h.URL, nodeID, token, spokePool, func(o *agent.Options) {
			o.HTTPClient.Transport = &m2BlockingLoadTransport{
				base:    o.HTTPClient.Transport,
				entered: entered,
			}
		})
		loadCtx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- a.Agent.Load(loadCtx) }()
		select {
		case <-entered:
		case <-time.After(60 * time.Second):
			cancel()
			a.stop(t)
			t.Fatalf("iteration %d: load did not start streaming the load table", i)
		}
		cancel()
		select {
		case err := <-done:
			if err == nil {
				a.stop(t)
				t.Fatalf("iteration %d: Load succeeded after cancel", i)
			}
		case <-time.After(20 * time.Second):
			a.stop(t)
			t.Fatalf("iteration %d: Load did not return after cancel", i)
		}
		a.stop(t)
		if n := m2QueryInt(t, spokePool, `SELECT count(*) FROM public.product`); n != 0 {
			t.Fatalf("iteration %d: spoke product rows after canceled load = %d, want 0", i, n)
		}
		if status := m2NodeStatus(t, h.Pool, nodeID); status == "active" {
			t.Fatalf("iteration %d: hub node status = active after canceled load", i)
		}
	}
	// A leaked pgx CopyFrom reader goroutine per iteration would be far above
	// this small allowance.
	m2WaitFor(t, 10*time.Second, "canceled load goroutines to exit", func() (bool, error) {
		return runtime.NumGoroutine() <= baseline+4, nil
	})
}
