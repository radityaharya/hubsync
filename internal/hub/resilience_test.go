package hub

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
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/outbox"
	"hubsync/internal/wire"
)

func streamAbortedCount(t *testing.T, s *Server, direction string) float64 {
	t.Helper()
	mfs, err := s.registry.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	var total float64
	for _, mf := range mfs {
		if mf.GetName() != "hubsync_stream_aborted_total" && mf.GetName() != "hubsync_stream_aborted" {
			continue
		}
		for _, m := range mf.GetMetric() {
			dir := ""
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "direction" {
					dir = lp.GetValue()
				}
			}
			if dir == direction {
				total += m.GetCounter().GetValue()
			}
		}
	}
	return total
}

func TestPush_SlowLorisAbortedWithoutApplySlot(t *testing.T) {
	ap := &fakeBatchApplier{result: apply.Applied}
	s := newPushServer(t, ap, 0, "active")
	s.pushMaxDuration = 200 * time.Millisecond
	s.pushMinBytesPerSec = 1

	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	u, err := url.Parse(ts.URL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	conn, err := net.DialTimeout("tcp", u.Host, time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	body := validPushBody(t, pushTestNode, pushTestChan)
	headerEnd := bytes.IndexByte(body, '\n') + 1
	if headerEnd <= 0 {
		t.Fatal("no header line")
	}
	reqHead := fmt.Sprintf("POST /v1/push?channel=%s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nX-Node-Id: %s\r\nContent-Type: application/x-ndjson\r\nContent-Length: %d\r\n\r\n",
		pushTestChan, u.Host, pushTestToken, pushTestNode, len(body))
	if _, err := io.WriteString(conn, reqHead); err != nil {
		t.Fatalf("write head: %v", err)
	}
	if _, err := conn.Write(body[:headerEnd]); err != nil {
		t.Fatalf("write header line: %v", err)
	}

	time.Sleep(80 * time.Millisecond)
	if got := s.pools.inUse(classApply); got != 0 {
		t.Fatalf("apply slots held during slow upload = %d, want 0", got)
	}
	if got := s.pools.inUse(classControl); got != 0 {
		t.Fatalf("control slots held during slow upload = %d, want 0", got)
	}
	if got := ap.callCount(); got != 0 {
		t.Fatalf("applier calls during slow upload = %d, want 0", got)
	}

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err == nil {
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable && resp.StatusCode != http.StatusRequestTimeout {
			t.Fatalf("slowloris status = %d, want 503/408", resp.StatusCode)
		}
	}
	if got := streamAbortedCount(t, s, "push"); got < 1 {
		t.Fatalf("hubsync_stream_aborted_total{direction=push} = %v, want >= 1", got)
	}
	if got := ap.callCount(); got != 0 {
		t.Fatalf("applier calls after abort = %d, want 0", got)
	}

	// The hub remains usable for a normal push after the aborted stream.
	rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "", validPushBody(t, pushTestNode, pushTestChan))
	if rec.Code != http.StatusOK {
		t.Fatalf("normal push after abort status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
}

type countReadCloser struct {
	r io.Reader
	n int64
}

func (c *countReadCloser) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func (c *countReadCloser) Close() error { return nil }

func TestPush_OversizedCompressedBodyRejectedEarly(t *testing.T) {
	ap := &fakeBatchApplier{result: apply.Applied}
	s := newPushServer(t, ap, 0, "active")
	s.maxCompressedBody = 128

	// Incompressible-enough rows so the gzip body itself exceeds the cap.
	var rows []wire.Row
	for i := 0; i < 100; i++ {
		r := pushRow(pushTestNode, fmt.Sprintf("%064x-%d", i*7919, i))
		rows = append(rows, r)
	}
	plain := encodePushBatch(t, pushHeader(pushTestNode, pushTestChan, len(rows)), rows...)
	compressed := compressPushBody(t, plain, wire.EncGzip)
	if int64(len(compressed)) <= s.maxCompressedBody {
		t.Fatalf("compressed body %d bytes, need > %d", len(compressed), s.maxCompressedBody)
	}
	cr := &countReadCloser{r: bytes.NewReader(compressed)}
	rec := pushRequest(s.Handler(), pushTestNode, pushTestToken,
		"/v1/push?channel="+url.QueryEscape(pushTestChan), "gzip", cr)
	assertPushError(t, rec, http.StatusRequestEntityTooLarge, "too_large")
	if cr.n > int64(s.maxCompressedBody)*2+64 {
		t.Fatalf("read %d bytes of %d-byte compressed body, want early stop near cap %d", cr.n, len(compressed), s.maxCompressedBody)
	}
	if got := ap.callCount(); got != 0 {
		t.Fatalf("applier calls = %d, want 0", got)
	}
}

func TestPush_DecompressionRatioGuard(t *testing.T) {
	ap := &fakeBatchApplier{result: apply.Applied}
	s := newPushServer(t, ap, 0, "active")
	s.maxDecompressionRatio = 1

	// Past the 64 MiB floor the body must stay within the ratio: seventy
	// 1 MiB rows of one byte value cannot.
	bigName := strings.Repeat("a", 1<<20)
	rows := make([]wire.Row, 70)
	for i := range rows {
		rows[i] = pushRow(pushTestNode, bigName)
		rows[i].Seq = int64(i + 1)
	}
	body := encodePushBatch(t, pushHeader(pushTestNode, pushTestChan, len(rows)), rows...)
	compressed := compressPushBody(t, body, wire.EncGzip)
	rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "gzip", compressed)
	assertPushError(t, rec, http.StatusRequestEntityTooLarge, "too_large")
	if got := ap.callCount(); got != 0 {
		t.Fatalf("applier calls = %d, want 0", got)
	}
}

func TestPush_DecompressionRatioZeroDisablesGuard(t *testing.T) {
	ap := &fakeBatchApplier{result: apply.Applied}
	s := newPushServer(t, ap, 0, "active")
	s.maxDecompressionRatio = 0

	bigName := strings.Repeat("a", 1<<20)
	rows := make([]wire.Row, 70)
	for i := range rows {
		rows[i] = pushRow(pushTestNode, bigName)
		rows[i].Seq = int64(i + 1)
	}
	body := encodePushBatch(t, pushHeader(pushTestNode, pushTestChan, len(rows)), rows...)
	compressed := compressPushBody(t, body, wire.EncGzip)
	rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "gzip", compressed)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 with ratio guard disabled (body: %s)", rec.Code, rec.Body.String())
	}
	if got := ap.callCount(); got != 1 {
		t.Fatalf("applier calls = %d, want 1", got)
	}
}

// TestPush_DecompressionRatioAllowsMaxRows pushes twenty captured rows just
// under 1 MiB of repetitive text with zstd (over 1000:1) at the default ratio:
// it is a legitimate batch and must reach the applier.
func TestPush_DecompressionRatioAllowsMaxRows(t *testing.T) {
	ap := &fakeBatchApplier{result: apply.Applied}
	s := newPushServer(t, ap, 0, "active")
	long := strings.Repeat("0123456789abcdef", 64*1024-256)
	rows := make([]wire.Row, 20)
	for i := range rows {
		rows[i] = pushRow(pushTestNode, long)
		rows[i].Seq = int64(i + 1)
	}
	body := encodePushBatch(t, pushHeader(pushTestNode, pushTestChan, len(rows)), rows...)
	compressed := compressPushBody(t, body, wire.EncZstd)
	if ratio := len(body) / len(compressed); ratio <= defaultMaxDecompressionRatio {
		t.Fatalf("test body ratio %d:1 does not exceed the default %d:1", ratio, defaultMaxDecompressionRatio)
	}
	rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "zstd", compressed)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body = %s, want 200", rec.Code, rec.Body.String())
	}
	if got := ap.callCount(); got != 1 {
		t.Fatalf("applier calls = %d, want 1", got)
	}
}

func TestHello_OverCapacity429(t *testing.T) {
	s, err := New(Options{
		NodeID:        "hub",
		Pool:          &pgxpool.Pool{},
		Clock:         &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)},
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		Registry:      prometheus.NewRegistry(),
		HelloPoolSize: 1,
	})
	if err != nil {
		t.Fatalf("hub.New: %v", err)
	}
	rel, ok := s.pools.tryAcquire(classControl)
	if !ok {
		t.Fatal("could not occupy control slot")
	}
	defer rel()

	body, err := json.Marshal(wire.HelloRequest{
		NodeID:        "store1",
		SchemaVersion: 1,
		Clock:         time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("marshal hello: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/hello", bytes.NewReader(body))
	ctx := context.WithValue(req.Context(), nodeContextKey{}, "store1")
	ctx = context.WithValue(ctx, nodeStatusContextKey{}, "active")
	req = req.WithContext(ctx)
	rec := httptest.NewRecorder()
	s.handleHello(rec, req)

	assertPushError(t, rec, http.StatusTooManyRequests, "channel_busy")
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After = %q, want 1", got)
	}
	if got := hubMetricValue(t, s.registry, "hubsync_db_pool_saturated_total", map[string]string{"class": "control"}); got < 1 {
		t.Fatalf("saturated control counter = %v, want >= 1", got)
	}
}

func TestAuth_NegativeCacheAndRateLimit(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: t0}
	lookup := &countingLookup{}
	h := AuthWithClock(lookup, slog.New(slog.NewTextHandler(io.Discard, nil)), clk)(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }),
	)
	send := func(node, tok string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
		req.RemoteAddr = "203.0.113.9:12345"
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("X-Node-Id", node)
		h.ServeHTTP(rec, req)
		return rec
	}

	if rec := send("ghost", "tok"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("first unknown node status = %d, want 401", rec.Code)
	}
	if lookup.calls != 1 {
		t.Fatalf("lookup calls = %d, want 1", lookup.calls)
	}
	if rec := send("ghost", "tok"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("cached unknown node status = %d, want 401", rec.Code)
	}
	if lookup.calls != 1 {
		t.Fatalf("lookup calls after negative cache hit = %d, want 1", lookup.calls)
	}

	// The per-node bucket (capacity 30) fills while the per-IP bucket (60)
	// has not; the next request is rejected before the DB lookup.
	rateLimited := false
	for i := 0; i < 40; i++ {
		rec := send("ghost", "tok")
		if rec.Code == http.StatusTooManyRequests {
			if rec.Header().Get("Retry-After") == "" {
				t.Fatal("429 missing Retry-After")
			}
			rateLimited = true
			break
		}
	}
	if !rateLimited {
		t.Fatal("expected rate limit 429 after repeated failures")
	}
	if lookup.calls != 1 {
		t.Fatalf("lookup calls after rate limiting = %d, want 1", lookup.calls)
	}

	// Refill one token on the fake clock and the same request proceeds again.
	clk.Advance(2 * time.Second)
	rec := send("ghost", "tok")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status after refill = %d, want 401", rec.Code)
	}
}

func TestAuth_RateLimitPerIP(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: t0}
	lookup := &countingLookup{}
	h := AuthWithClock(lookup, slog.New(slog.NewTextHandler(io.Discard, nil)), clk)(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }),
	)
	for i := 0; i < defaultAuthIPCapacity; i++ {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
		req.RemoteAddr = "198.51.100.7:4444"
		req.Header.Set("Authorization", "Bearer tok")
		req.Header.Set("X-Node-Id", fmt.Sprintf("ghost%d", i))
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("request %d status = %d, want 401", i, rec.Code)
		}
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
	req.RemoteAddr = "198.51.100.7:4444"
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("X-Node-Id", "ghost-final")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("per-IP limited status = %d, want 429", rec.Code)
	}
	if lookup.calls != defaultAuthIPCapacity+1 {
		t.Fatalf("lookup calls = %d, want %d", lookup.calls, defaultAuthIPCapacity+1)
	}
}

func TestAuth_AttackerCannotLockOutNode(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: t0}
	const (
		current  = "current-token-aaaa"
		previous = "previous-token-bbbb"
	)
	lookup := fakeLookup{
		nodes: map[string]fakeNode{"store1": {hash: HashToken(current), status: "active"}},
		prev:  map[string]previousEntry{"store1": {hash: HashToken(previous), expires: t0.Add(24 * time.Hour)}},
	}
	h := AuthWithClock(lookup, slog.New(slog.NewTextHandler(io.Discard, nil)), clk)(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }),
	)
	send := func(addr, tok string) int {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
		req.RemoteAddr = addr
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("X-Node-Id", "store1")
		h.ServeHTTP(rec, req)
		return rec.Code
	}

	const attackerIP = "203.0.113.5:4444"
	rateLimited := false
	for i := 0; i < 40; i++ {
		code := send(attackerIP, "wrong-token")
		if code == http.StatusTooManyRequests {
			rateLimited = true
			break
		}
		if code != http.StatusUnauthorized {
			t.Fatalf("attacker request %d status = %d, want 401", i, code)
		}
	}
	if !rateLimited {
		t.Fatal("attacker was not rate limited")
	}

	// A legitimate node from another IP still authenticates with its current
	// or grace token, and the valid token also bypasses the drained attacker
	// bucket on the same IP.
	for _, tc := range []struct {
		name, addr, token string
	}{
		{"other IP current", "198.51.100.7:5555", current},
		{"other IP grace", "198.51.100.8:5556", previous},
		{"same IP current", attackerIP, current},
	} {
		if code := send(tc.addr, tc.token); code != http.StatusOK {
			t.Fatalf("%s: status = %d, want 200", tc.name, code)
		}
	}
}

func TestAuth_PerIPLimitNeverRejectsValidToken(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: t0}
	const (
		current  = "current-token-aaaa"
		previous = "previous-token-bbbb"
		addr     = "198.51.100.20:3333"
	)
	lookup := fakeLookup{
		nodes: map[string]fakeNode{"store1": {hash: HashToken(current), status: "active"}},
		prev:  map[string]previousEntry{"store1": {hash: HashToken(previous), expires: t0.Add(24 * time.Hour)}},
	}
	h := AuthWithClock(lookup, slog.New(slog.NewTextHandler(io.Discard, nil)), clk)(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }),
	)
	send := func(node, tok string) int {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
		req.RemoteAddr = addr
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("X-Node-Id", node)
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	for i := 0; i < defaultAuthIPCapacity; i++ {
		if code := send(fmt.Sprintf("ghost%d", i), "wrong"); code != http.StatusUnauthorized {
			t.Fatalf("failure %d status = %d, want 401", i, code)
		}
	}
	if code := send("ghost-final", "wrong"); code != http.StatusTooManyRequests {
		t.Fatalf("drained IP status = %d, want 429", code)
	}
	if code := send("store1", current); code != http.StatusOK {
		t.Fatalf("valid current token with drained IP status = %d, want 200", code)
	}
	if code := send("store1", previous); code != http.StatusOK {
		t.Fatalf("valid grace token with drained IP status = %d, want 200", code)
	}
}

func TestAuth_RotationGraceWorksAfterFailedAttempts(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	clk := &clock.Fake{T: t0}
	const current = "current-token-aaaa"
	const previous = "previous-token-bbbb"
	lookup := fakeLookup{
		nodes: map[string]fakeNode{"store1": {hash: HashToken(current), status: "active"}},
		prev:  map[string]previousEntry{"store1": {hash: HashToken(previous), expires: t0.Add(24 * time.Hour)}},
	}
	h := AuthWithClock(lookup, slog.New(slog.NewTextHandler(io.Discard, nil)), clk)(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }),
	)
	send := func(tok string) int {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/hello", nil)
		req.RemoteAddr = "192.0.2.5:9999"
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("X-Node-Id", "store1")
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	for i := 0; i < 5; i++ {
		if code := send("wrong-token"); code != http.StatusUnauthorized {
			t.Fatalf("wrong token status = %d, want 401", code)
		}
	}
	// Neither token mismatch nor failed attempts break the previous-token grace
	// window or the current token.
	if code := send(previous); code != http.StatusOK {
		t.Fatalf("previous token within grace status = %d, want 200", code)
	}
	if code := send(current); code != http.StatusOK {
		t.Fatalf("current token status = %d, want 200", code)
	}
}

func TestPool_AuthNotStarvedWhileApplyWorkersBusy(t *testing.T) {
	block := newBlockingApplier()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(block.release) }) }
	defer release()

	router := &fakePullRouter{}
	cutter := newFakePullOutbox()
	ap := &fakeBatchApplier{hook: block.hook}
	s, err := New(Options{
		NodeID:        "hub",
		Pool:          &pgxpool.Pool{},
		Clock:         &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)},
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		Registry:      prometheus.NewRegistry(),
		ApplyWorkers:  1,
		PullPoolSize:  1,
		HelloPoolSize: 1,
		AdminPoolSize: 1,
		Router:        router,
		Outbox:        cutter,
	})
	if err != nil {
		t.Fatalf("hub.New: %v", err)
	}
	s.lookup = fakeLookup{nodes: map[string]fakeNode{
		pushTestNode: {hash: HashToken(pushTestToken), status: "active"},
	}}
	s.applier = ap
	s.channelBacklog = func(context.Context, string, string) (int64, error) { return 0, nil }
	s.schemaVersionFunc = func(context.Context) (int64, error) { return 1, nil }
	s.handler = s.buildHandler()

	pushDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		pushDone <- doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "", validPushBody(t, pushTestNode, pushTestChan))
	}()
	block.waitEntered(t)
	if got := s.pools.inUse(classApply); got != 1 {
		t.Fatalf("apply slots in use = %d, want 1", got)
	}

	// The only apply worker is blocked, yet auth (control class) and pull
	// (pull class) have independent slots and answer.
	rec := doPull(s.Handler(), pushTestNode, pushTestToken, "?channel="+pushTestChan, "")
	if rec.Code != http.StatusNoContent {
		t.Fatalf("pull while apply busy status = %d, want 204: %s", rec.Code, rec.Body.String())
	}
	release()
	select {
	case rec := <-pushDone:
		if rec.Code != http.StatusOK {
			t.Fatalf("blocked push status = %d, want 200: %s", rec.Code, rec.Body.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("push did not finish")
	}
}

func TestPush_BusyChannelRejectedBeforeBodyRead(t *testing.T) {
	block := newBlockingApplier()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(block.release) }) }
	defer release()

	ap := &fakeBatchApplier{hook: block.hook}
	s := newPushServer(t, ap, 2, "active")
	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		firstDone <- doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "", validPushBody(t, pushTestNode, pushTestChan))
	}()
	block.waitEntered(t)

	body := validPushBody(t, pushTestNode, pushTestChan)
	cr := &countReadCloser{r: bytes.NewReader(body)}
	rec := pushRequest(s.Handler(), pushTestNode, pushTestToken,
		"/v1/push?channel="+url.QueryEscape(pushTestChan), "", cr)
	assertPushError(t, rec, http.StatusTooManyRequests, "channel_busy")
	if cr.n != 0 {
		t.Fatalf("busy channel read %d body bytes before 429, want 0", cr.n)
	}
	release()
	select {
	case first := <-firstDone:
		if first.Code != http.StatusOK {
			t.Fatalf("first push status = %d, want 200: %s", first.Code, first.Body.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first push did not finish")
	}
}

func TestCompressionRatio_WorstCaseLegitimateBatch(t *testing.T) {
	const rows = 10000
	var plain bytes.Buffer
	enc := wire.NewEncoder(&plain)
	if err := enc.WriteHeader(&wire.Header{
		BatchID: pushTestBatchID, Node: pushTestNode, Channel: pushTestChan,
		SchemaVersion: 1, FromNo: 0, ToNo: 1, TxnCount: 1, RowCount: rows,
	}); err != nil {
		t.Fatalf("write header: %v", err)
	}
	val := strings.Repeat("x", 200)
	for i := 1; i <= rows; i++ {
		row := fmt.Sprintf(`{"id":%d,"c0":"%s","c1":"%s","c2":"%s","c3":"%s","c4":"%s","c5":"%s","c6":"%s","c7":"%s","c8":"%s","c9":"%s"}`,
			i, val, val, val, val, val, val, val, val, val, val)
		if err := enc.WriteRow(&wire.Row{
			C: 1, Seq: int64(i), Origin: pushTestNode, T: "public.items", Op: "I",
			PK: json.RawMessage(fmt.Sprintf(`{"id":%d}`, i)), Row: json.RawMessage(row),
		}); err != nil {
			t.Fatalf("write row %d: %v", i, err)
		}
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	compressed := compressPushBody(t, plain.Bytes(), wire.EncGzip)
	ratio := float64(plain.Len()) / float64(len(compressed))
	t.Logf("10k-row repeated-value legitimate batch: plain=%d gzip=%d ratio=%.2f", plain.Len(), len(compressed), ratio)
	if ratio < 50 {
		t.Fatalf("measured ratio %.2f is below the intended worst-case example", ratio)
	}
	if ratio >= float64(defaultMaxDecompressionRatio) {
		t.Fatalf("default max_decompression_ratio %d rejects a legitimate batch with measured ratio %.2f", defaultMaxDecompressionRatio, ratio)
	}
	if ratio > float64(defaultMaxDecompressionRatio)/2 {
		t.Fatalf("default max_decompression_ratio %d is too close to measured legitimate ratio %.2f", defaultMaxDecompressionRatio, ratio)
	}
}

func TestPull_SlowReaderAborted(t *testing.T) {
	cutter := newFakePullOutbox()
	cutter.add(&fakePullBatch{
		batch: &outbox.Batch{
			ID: uuid.New(), Peer: pullTestNode, Channel: pullTestChan,
			FromNo: 0, ToNo: 1, TxnCount: 1, RowCount: 500, Status: "ready",
		},
		count: 500, countSet: true,
		streamHook: func(ctx context.Context, _ *outbox.Batch, w wire.RowWriter) (int, error) {
			big := strings.Repeat("x", 256<<10)
			for i := 0; i < 500; i++ {
				r := pullTestRow(i + 1)
				r.Seq = int64(i + 1)
				r.Row = json.RawMessage(`{"id":1,"blob":"` + big + `"}`)
				if err := w.WriteRow(&r); err != nil {
					return i, err
				}
			}
			return 500, nil
		},
	})
	s, _ := newPullTestServer(t, cutter, "active")
	s.pullMaxDuration = 300 * time.Millisecond
	s.pullMinBytesPerSec = 1 << 20

	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	u, err := url.Parse(ts.URL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	conn, err := net.DialTimeout("tcp", u.Host, time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	reqHead := fmt.Sprintf("GET /v1/pull?channel=%s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nX-Node-Id: %s\r\n\r\n",
		pullTestChan, u.Host, pullTestToken, pullTestNode)
	if _, err := io.WriteString(conn, reqHead); err != nil {
		t.Fatalf("write request: %v", err)
	}
	// Do not read: the client stalls and the write deadline must abort the
	// stream and release the repeatable-read transaction.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if streamAbortedCount(t, s, "pull") >= 1 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("pull slow reader was not aborted; aborted=%v", streamAbortedCount(t, s, "pull"))
}
