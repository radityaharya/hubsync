package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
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

	"hubsync/internal/clock"
	"hubsync/internal/outbox"
	"hubsync/internal/wire"
)

const (
	pullTestNode   = "store1"
	pullTestToken  = "pull-test-token-0123456789abcdef"
	pullTestChan   = "catalog"
	pullOtherToken = "other-test-token-0123456789abcdef"
)

type fakePullRouter struct {
	mu           sync.Mutex
	refreshErr   error
	refreshCalls int
	predErr      error
}

func (f *fakePullRouter) Refresh(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refreshCalls++
	return f.refreshErr
}

func (f *fakePullRouter) Predicate(peer, channel string) (string, []any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.predErr != nil {
		return "", nil, f.predErr
	}
	return "AND true", nil, nil
}

func (f *fakePullRouter) refreshCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.refreshCalls
}

type fakePullBatch struct {
	batch       *outbox.Batch
	rows        []wire.Row
	count       int
	countSet    bool
	countErr    error
	streamErr   error
	streamAfter int
	streamHook  func(context.Context, *outbox.Batch, wire.RowWriter) (int, error)
}

type fakePullOutbox struct {
	mu          sync.Mutex
	queues      map[string][]*fakePullBatch
	open        map[string]*fakePullBatch
	byID        map[uuid.UUID]*fakePullBatch
	nextCalls   int
	acked       []uuid.UUID
	markSentIDs []uuid.UUID
	nextErr     error
	markSentErr error
	ackErr      error
	failCalls   int
	failIDs     []uuid.UUID
	failCauses  []string
	failErr     error
	maxAttempts int
}

func newFakePullOutbox() *fakePullOutbox {
	return &fakePullOutbox{
		queues: make(map[string][]*fakePullBatch),
		open:   make(map[string]*fakePullBatch),
		byID:   make(map[uuid.UUID]*fakePullBatch),
	}
}

func pullKeyOf(peer, channel string) string { return peer + "\x00" + channel }

func (f *fakePullOutbox) add(fb *fakePullBatch) *outbox.Batch {
	f.mu.Lock()
	defer f.mu.Unlock()
	if fb.batch == nil {
		fb.batch = &outbox.Batch{
			ID:       uuid.New(),
			Peer:     pullTestNode,
			Channel:  pullTestChan,
			FromNo:   0,
			ToNo:     1,
			TxnCount: 1,
			RowCount: len(fb.rows),
			Status:   "ready",
		}
	}
	if fb.batch.Status == "" {
		fb.batch.Status = "ready"
	}
	if !fb.countSet {
		fb.count = len(fb.rows)
	}
	f.byID[fb.batch.ID] = fb
	key := pullKeyOf(fb.batch.Peer, fb.batch.Channel)
	f.queues[key] = append(f.queues[key], fb)
	return fb.batch
}

func (f *fakePullOutbox) Next(ctx context.Context, peer, channel string) (*outbox.Batch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextCalls++
	if f.nextErr != nil {
		return nil, f.nextErr
	}
	key := pullKeyOf(peer, channel)
	if fb := f.open[key]; fb != nil {
		return fb.batch, nil
	}
	q := f.queues[key]
	if len(q) == 0 {
		return nil, nil
	}
	fb := q[0]
	f.queues[key] = q[1:]
	f.open[key] = fb
	return fb.batch, nil
}

func (f *fakePullOutbox) Stream(ctx context.Context, b *outbox.Batch, w wire.RowWriter) (int, error) {
	f.mu.Lock()
	fb := f.byID[b.ID]
	f.mu.Unlock()
	if fb == nil {
		return 0, fmt.Errorf("%w: %s", outbox.ErrBatchNotFound, b.ID)
	}
	if fb.streamHook != nil {
		return fb.streamHook(ctx, b, w)
	}
	limit := len(fb.rows)
	if fb.streamErr != nil && fb.streamAfter < limit {
		limit = fb.streamAfter
	}
	n := 0
	for i := 0; i < limit; i++ {
		r := fb.rows[i]
		if err := w.WriteRow(&r); err != nil {
			return n, err
		}
		n++
	}
	if fb.streamErr != nil {
		return n, fb.streamErr
	}
	return n, nil
}

func (f *fakePullOutbox) CountRows(ctx context.Context, b *outbox.Batch) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fb := f.byID[b.ID]
	if fb == nil {
		return 0, fmt.Errorf("%w: %s", outbox.ErrBatchNotFound, b.ID)
	}
	if fb.countErr != nil {
		return 0, fb.countErr
	}
	return fb.count, nil
}

func (f *fakePullOutbox) MarkSent(ctx context.Context, id uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.markSentIDs = append(f.markSentIDs, id)
	return f.markSentErr
}

func (f *fakePullOutbox) Ack(ctx context.Context, id uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ackErr != nil {
		return f.ackErr
	}
	fb := f.byID[id]
	if fb == nil {
		return fmt.Errorf("%w: %s", outbox.ErrBatchNotFound, id)
	}
	fb.batch.Status = "acked"
	f.acked = append(f.acked, id)
	key := pullKeyOf(fb.batch.Peer, fb.batch.Channel)
	if open := f.open[key]; open != nil && open.batch.ID == id {
		delete(f.open, key)
	}
	return nil
}

func (f *fakePullOutbox) Fail(ctx context.Context, id uuid.UUID, cause error) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failCalls++
	f.failIDs = append(f.failIDs, id)
	if cause != nil {
		f.failCauses = append(f.failCauses, cause.Error())
	} else {
		f.failCauses = append(f.failCauses, "")
	}
	if f.failErr != nil {
		if fb := f.byID[id]; fb != nil && errors.Is(f.failErr, outbox.ErrBatchBlocked) {
			fb.batch.Attempts++
			fb.batch.Status = "failed"
		}
		return f.failErr
	}
	fb := f.byID[id]
	if fb == nil {
		return fmt.Errorf("%w: %s", outbox.ErrBatchNotFound, id)
	}
	fb.batch.Attempts++
	fb.batch.Status = "failed"
	if f.maxAttempts > 0 && fb.batch.Attempts > f.maxAttempts {
		return fmt.Errorf("fake: blocked: %w", outbox.ErrBatchBlocked)
	}
	return nil
}

// BatchInfo implements ackOwnerLookup for unit tests.
func (f *fakePullOutbox) BatchInfo(ctx context.Context, id uuid.UUID) (ackBatchInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fb := f.byID[id]
	if fb == nil {
		return ackBatchInfo{}, fmt.Errorf("%w: %s", outbox.ErrBatchNotFound, id)
	}
	return ackBatchInfo{
		Peer:     fb.batch.Peer,
		Channel:  fb.batch.Channel,
		Status:   fb.batch.Status,
		Attempts: fb.batch.Attempts,
	}, nil
}

func (f *fakePullOutbox) ackedIDs() []uuid.UUID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uuid.UUID(nil), f.acked...)
}

func (f *fakePullOutbox) markSentIDsCopy() []uuid.UUID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uuid.UUID(nil), f.markSentIDs...)
}

func (f *fakePullOutbox) totalNextCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nextCalls
}

func newPullTestServer(t *testing.T, cutter *fakePullOutbox, status string) (*Server, *fakePullRouter) {
	t.Helper()
	return newPullTestServerWithOptions(t, cutter, status, nil)
}

func newPullTestServerWithOptions(t *testing.T, cutter *fakePullOutbox, status string, mutate func(*Options)) (*Server, *fakePullRouter) {
	t.Helper()
	if status == "" {
		status = "active"
	}
	if cutter == nil {
		cutter = newFakePullOutbox()
	}
	router := &fakePullRouter{}
	o := Options{
		NodeID:   "hub",
		Pool:     &pgxpool.Pool{},
		Clock:    &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)},
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Registry: prometheus.NewRegistry(),
		Router:   router,
		Outbox:   cutter,
	}
	if mutate != nil {
		mutate(&o)
	}
	s, err := New(o)
	if err != nil {
		t.Fatalf("hub.New: %v", err)
	}
	s.lookup = fakeLookup{nodes: map[string]fakeNode{
		pullTestNode: {hash: HashToken(pullTestToken), status: status},
		"store2":     {hash: HashToken(pullOtherToken), status: status},
	}}
	s.ackOwner = cutter
	s.schemaVersionFunc = func(context.Context) (int64, error) { return 7, nil }
	s.handler = s.buildHandler()
	s.admin = s.buildAdminHandler()
	return s, router
}

func doPull(handler http.Handler, node, token, query, acceptEncoding string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/v1/pull"+query, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", node)
	if acceptEncoding != "" {
		req.Header.Set("Accept-Encoding", acceptEncoding)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func doAck(handler http.Handler, node, token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/ack", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", node)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func pullTestRow(id int) wire.Row {
	return wire.Row{
		C:      1,
		Seq:    int64(id),
		Origin: "hub",
		T:      "public.product",
		Op:     "I",
		PK:     json.RawMessage(fmt.Sprintf(`{"id":%d}`, id)),
		Row:    json.RawMessage(fmt.Sprintf(`{"id":%d,"name":"p%d"}`, id, id)),
	}
}

func decodePullResponse(t *testing.T, rec *httptest.ResponseRecorder) (*wire.Header, []wire.Row) {
	t.Helper()
	body := rec.Body.Bytes()
	enc, err := wire.ParseEncoding(rec.Header().Get("Content-Encoding"))
	if err != nil {
		t.Fatalf("Content-Encoding %q: %v", rec.Header().Get("Content-Encoding"), err)
	}
	dr, err := wire.NewDecompressReader(bytes.NewReader(body), enc)
	if err != nil {
		t.Fatalf("decompress response: %v", err)
	}
	defer func() { _ = dr.Close() }()
	dec := wire.NewDecoder(dr)
	hdr, err := dec.Header()
	if err != nil {
		t.Fatalf("decode header: %v", err)
	}
	var rows []wire.Row
	for {
		r, err := dec.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode row: %v", err)
		}
		rows = append(rows, *r)
	}
	return hdr, rows
}

func pullEnvelope(t *testing.T, rec *httptest.ResponseRecorder) wire.Envelope {
	t.Helper()
	var env wire.Envelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode error envelope %q: %v", rec.Body.String(), err)
	}
	return env
}

func assertPullError(t *testing.T, rec *httptest.ResponseRecorder, wantStatus int, wantCode string) wire.Envelope {
	t.Helper()
	if rec.Code != wantStatus {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, wantStatus, rec.Body.String())
	}
	env := pullEnvelope(t, rec)
	if env.Error.Code != wantCode {
		t.Fatalf("error code = %q, want %q (body: %s)", env.Error.Code, wantCode, rec.Body.String())
	}
	return env
}

func TestPull_NoBatchReturns204(t *testing.T) {
	s, router := newPullTestServer(t, nil, "active")
	rec := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "zstd, gzip")
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204 (body: %s)", rec.Code, rec.Body.String())
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("204 body = %q, want empty", rec.Body.String())
	}
	if got := router.refreshCount(); got != 1 {
		t.Fatalf("Refresh calls = %d, want 1", got)
	}
}

func TestPull_InvalidChannel400(t *testing.T) {
	cases := []struct {
		name  string
		query string
	}{
		{name: "missing", query: ""},
		{name: "empty", query: "?channel="},
		{name: "uppercase", query: "?channel=Catalog"},
		{name: "starts digit", query: "?channel=1catalog"},
		{name: "hyphen", query: "?channel=cat-alog"},
		{name: "too long", query: "?channel=" + strings.Repeat("a", 32)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cutter := newFakePullOutbox()
			s, _ := newPullTestServer(t, cutter, "active")
			rec := doPull(s.Handler(), pullTestNode, pullTestToken, tc.query, "")
			assertPullError(t, rec, http.StatusBadRequest, "bad_batch")
			if got := cutter.totalNextCalls(); got != 0 {
				t.Fatalf("Next calls = %d, want 0", got)
			}
		})
	}
}

func TestPull_NodeStatusGate(t *testing.T) {
	cases := []struct {
		name       string
		status     string
		wantStatus int
		wantCode   string
	}{
		{name: "needs_load", status: "needs_load", wantStatus: http.StatusConflict, wantCode: "reload_required"},
		{name: "loading", status: "loading", wantStatus: http.StatusConflict, wantCode: "reload_required"},
		{name: "blocked", status: "blocked", wantStatus: http.StatusForbidden, wantCode: "node_blocked"},
		{name: "disabled", status: "disabled", wantStatus: http.StatusForbidden, wantCode: "node_blocked"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cutter := newFakePullOutbox()
			cutter.add(&fakePullBatch{rows: []wire.Row{pullTestRow(1)}})
			s, router := newPullTestServer(t, cutter, tc.status)
			rec := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "")
			assertPullError(t, rec, tc.wantStatus, tc.wantCode)
			if got := router.refreshCount(); got != 0 {
				t.Fatalf("Refresh calls = %d, want 0", got)
			}
			if got := cutter.totalNextCalls(); got != 0 {
				t.Fatalf("Next calls = %d, want 0", got)
			}
		})
	}
}

func TestPull_Streams200WithNegotiatedEncoding(t *testing.T) {
	cases := []struct {
		name   string
		accept string
		want   wire.Encoding
	}{
		{name: "prefers zstd", accept: "gzip, zstd", want: wire.EncZstd},
		{name: "gzip fallback", accept: "gzip", want: wire.EncGzip},
		{name: "identity", accept: "", want: wire.EncIdentity},
		{name: "refuses unknown", accept: "br", want: wire.EncIdentity},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cutter := newFakePullOutbox()
			b := &outbox.Batch{
				ID:       uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f"),
				Peer:     pullTestNode,
				Channel:  pullTestChan,
				FromNo:   10,
				ToNo:     12,
				TxnCount: 2,
				RowCount: 2,
			}
			rows := []wire.Row{
				{C: 11, Seq: 1, Origin: "hub", T: "public.product", Op: "I",
					PK: json.RawMessage(`{"id":1}`), Row: json.RawMessage(`{"id":1,"name":"p1"}`)},
				{C: 12, Seq: 2, Origin: "hub", T: "public.product", Op: "U",
					PK: json.RawMessage(`{"id":2}`), Row: json.RawMessage(`{"id":2,"name":"p2"}`)},
			}
			cutter.add(&fakePullBatch{batch: b, rows: rows})
			s, _ := newPullTestServer(t, cutter, "active")
			rec := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, tc.accept)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
			}
			if ct := rec.Header().Get("Content-Type"); ct != "application/x-ndjson" {
				t.Errorf("Content-Type = %q, want application/x-ndjson", ct)
			}
			if ce := rec.Header().Get("Content-Encoding"); ce != string(tc.want) {
				t.Errorf("Content-Encoding = %q, want %q", ce, tc.want)
			}
			hdr, gotRows := decodePullResponse(t, rec)
			if hdr.BatchID != b.ID {
				t.Errorf("header batch_id = %s, want %s", hdr.BatchID, b.ID)
			}
			if hdr.Node != "hub" {
				t.Errorf("header node = %q, want hub", hdr.Node)
			}
			if hdr.Channel != pullTestChan {
				t.Errorf("header channel = %q, want %q", hdr.Channel, pullTestChan)
			}
			if hdr.SchemaVersion != 7 {
				t.Errorf("header schema_version = %d, want 7", hdr.SchemaVersion)
			}
			if hdr.FromNo != 10 || hdr.ToNo != 12 || hdr.TxnCount != 2 || hdr.RowCount != 2 {
				t.Errorf("header = %+v, want from=10 to=12 txn=2 row=2", hdr)
			}
			if len(gotRows) != 2 || gotRows[0].C != 11 || gotRows[1].C != 12 {
				t.Fatalf("rows = %+v, want c=11,12", gotRows)
			}
			sent := cutter.markSentIDsCopy()
			if len(sent) != 1 || sent[0] != b.ID {
				t.Errorf("MarkSent ids = %v, want [%s]", sent, b.ID)
			}
		})
	}
}

func TestPull_EmptyAfterRoutingAckedAndSkipped(t *testing.T) {
	cutter := newFakePullOutbox()
	empty := cutter.add(&fakePullBatch{count: 0, countSet: true})
	full := cutter.add(&fakePullBatch{rows: []wire.Row{pullTestRow(1)}})
	s, _ := newPullTestServer(t, cutter, "active")
	rec := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}
	hdr, rows := decodePullResponse(t, rec)
	if hdr.BatchID != full.ID {
		t.Fatalf("batch id = %s, want second batch %s", hdr.BatchID, full.ID)
	}
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}
	acked := cutter.ackedIDs()
	if len(acked) != 1 || acked[0] != empty.ID {
		t.Fatalf("acked = %v, want [%s]", acked, empty.ID)
	}
	if strings.Contains(fmt.Sprint(cutter.markSentIDsCopy()), empty.ID.String()) {
		t.Fatalf("empty batch was marked sent: %v", cutter.markSentIDsCopy())
	}
}

func TestPull_EmptyLoopCappedAt100Then204(t *testing.T) {
	cutter := newFakePullOutbox()
	for i := 0; i < 101; i++ {
		cutter.add(&fakePullBatch{count: 0, countSet: true})
	}
	s, _ := newPullTestServer(t, cutter, "active")
	rec := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "")
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204 (body: %s)", rec.Code, rec.Body.String())
	}
	if got := len(cutter.ackedIDs()); got != 100 {
		t.Fatalf("acked empty batches = %d, want 100", got)
	}
}

func TestPull_RepeatGETReturnsSameBatch(t *testing.T) {
	cutter := newFakePullOutbox()
	b := cutter.add(&fakePullBatch{rows: []wire.Row{pullTestRow(1)}})
	s, _ := newPullTestServer(t, cutter, "active")

	rec1 := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "")
	rec2 := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "")
	if rec1.Code != http.StatusOK || rec2.Code != http.StatusOK {
		t.Fatalf("statuses = %d,%d, want 200,200", rec1.Code, rec2.Code)
	}
	hdr1, rows1 := decodePullResponse(t, rec1)
	hdr2, rows2 := decodePullResponse(t, rec2)
	if hdr1.BatchID != b.ID || hdr2.BatchID != b.ID {
		t.Fatalf("batch ids = %s,%s, want %s", hdr1.BatchID, hdr2.BatchID, b.ID)
	}
	if len(rows1) != len(rows2) || len(rows1) != 1 {
		t.Fatalf("rows = %d,%d, want 1,1", len(rows1), len(rows2))
	}

	ackBody := fmt.Sprintf(`{"batch_id":%q,"result":"applied"}`, b.ID)
	rec := doAck(s.Handler(), pullTestNode, pullTestToken, ackBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("ack status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	next := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "")
	if next.Code != http.StatusNoContent {
		t.Fatalf("pull after ack status = %d, want 204", next.Code)
	}
}

func TestPull_ConcurrentSameNodeChannel429(t *testing.T) {
	cutter := newFakePullOutbox()
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	cutter.add(&fakePullBatch{
		rows: []wire.Row{pullTestRow(1)},
		streamHook: func(ctx context.Context, _ *outbox.Batch, w wire.RowWriter) (int, error) {
			once.Do(func() { close(entered) })
			select {
			case <-release:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
			r := pullTestRow(1)
			if err := w.WriteRow(&r); err != nil {
				return 0, err
			}
			return 1, nil
		},
	})
	s, _ := newPullTestServer(t, cutter, "active")

	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		firstDone <- doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "")
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first pull did not reach stream")
	}

	rec := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "")
	env := assertPullError(t, rec, http.StatusTooManyRequests, "channel_busy")
	if env.Error.RetryAfterS != 1 {
		t.Fatalf("retry_after_s = %d, want 1", env.Error.RetryAfterS)
	}
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After = %q, want 1", got)
	}
	close(release)
	select {
	case first := <-firstDone:
		if first.Code != http.StatusOK {
			t.Fatalf("first pull status = %d, want 200: %s", first.Code, first.Body.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first pull did not finish")
	}
}

func TestPull_AckEndpoints(t *testing.T) {
	cutter := newFakePullOutbox()
	own := cutter.add(&fakePullBatch{batch: &outbox.Batch{
		ID: uuid.New(), Peer: pullTestNode, Channel: pullTestChan, FromNo: 0, ToNo: 1, TxnCount: 1, RowCount: 1,
	}, rows: []wire.Row{pullTestRow(1)}})
	other := cutter.add(&fakePullBatch{batch: &outbox.Batch{
		ID: uuid.New(), Peer: "store2", Channel: pullTestChan, FromNo: 0, ToNo: 1, TxnCount: 1, RowCount: 1,
	}, rows: []wire.Row{pullTestRow(2)}})
	s, _ := newPullTestServer(t, cutter, "active")

	rec := doAck(s.Handler(), pullTestNode, pullTestToken,
		fmt.Sprintf(`{"batch_id":%q,"result":"applied"}`, own.ID))
	if rec.Code != http.StatusOK {
		t.Fatalf("ack status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("ack Content-Type = %q, want application/json", ct)
	}
	var resp struct {
		Result string `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode ack response %q: %v", rec.Body.String(), err)
	}
	if resp.Result != "ok" {
		t.Errorf("ack result = %q, want ok", resp.Result)
	}
	if acked := cutter.ackedIDs(); len(acked) != 1 || acked[0] != own.ID {
		t.Fatalf("acked = %v, want [%s]", acked, own.ID)
	}

	// Already acked is idempotent.
	rec = doAck(s.Handler(), pullTestNode, pullTestToken,
		fmt.Sprintf(`{"batch_id":%q,"result":"duplicate"}`, own.ID))
	if rec.Code != http.StatusOK {
		t.Fatalf("idempotent ack status = %d, want 200: %s", rec.Code, rec.Body.String())
	}

	// Unknown id is 404.
	unknown := uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f")
	rec = doAck(s.Handler(), pullTestNode, pullTestToken,
		fmt.Sprintf(`{"batch_id":%q,"result":"applied"}`, unknown))
	assertPullError(t, rec, http.StatusNotFound, "not_found")

	// Another node's batch is 404 and not acked by this node.
	rec = doAck(s.Handler(), pullTestNode, pullTestToken,
		fmt.Sprintf(`{"batch_id":%q,"result":"applied"}`, other.ID))
	assertPullError(t, rec, http.StatusNotFound, "not_found")
	for _, id := range cutter.ackedIDs() {
		if id == other.ID {
			t.Fatal("other node's batch was acked")
		}
	}
	// The owner can ack it.
	rec = doAck(s.Handler(), "store2", pullOtherToken,
		fmt.Sprintf(`{"batch_id":%q,"result":"applied"}`, other.ID))
	if rec.Code != http.StatusOK {
		t.Fatalf("owner ack status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
}

func TestPull_AckStrictJSONAndSize(t *testing.T) {
	validID := uuid.New()
	cases := []struct {
		name       string
		body       string
		wantStatus int
		wantCode   string
	}{
		{name: "unknown field", body: fmt.Sprintf(`{"batch_id":%q,"result":"applied","extra":1}`, validID),
			wantStatus: http.StatusBadRequest, wantCode: "bad_batch"},
		{name: "missing batch_id", body: `{"result":"applied"}`,
			wantStatus: http.StatusBadRequest, wantCode: "bad_batch"},
		{name: "missing result", body: fmt.Sprintf(`{"batch_id":%q}`, validID),
			wantStatus: http.StatusBadRequest, wantCode: "bad_batch"},
		{name: "invalid uuid", body: `{"batch_id":"not-a-uuid","result":"applied"}`,
			wantStatus: http.StatusBadRequest, wantCode: "bad_batch"},
		{name: "invalid result", body: fmt.Sprintf(`{"batch_id":%q,"result":"ok"}`, validID),
			wantStatus: http.StatusBadRequest, wantCode: "bad_batch"},
		{name: "trailing data", body: fmt.Sprintf(`{"batch_id":%q,"result":"applied"} {}`, validID),
			wantStatus: http.StatusBadRequest, wantCode: "bad_batch"},
		{name: "malformed", body: `{"batch_id":`,
			wantStatus: http.StatusBadRequest, wantCode: "bad_batch"},
		{name: "wrong type", body: `{"batch_id":123,"result":"applied"}`,
			wantStatus: http.StatusBadRequest, wantCode: "bad_batch"},
		{name: "too large", body: `{"batch_id":"` + strings.Repeat("a", 70<<10) + `","result":"applied"}`,
			wantStatus: http.StatusRequestEntityTooLarge, wantCode: "too_large"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cutter := newFakePullOutbox()
			s, _ := newPullTestServer(t, cutter, "active")
			rec := doAck(s.Handler(), pullTestNode, pullTestToken, tc.body)
			assertPullError(t, rec, tc.wantStatus, tc.wantCode)
			if len(cutter.ackedIDs()) != 0 {
				t.Fatalf("acked %v, want none", cutter.ackedIDs())
			}
		})
	}
}

func TestPull_StreamErrorAbortsConnection(t *testing.T) {
	cutter := newFakePullOutbox()
	cutter.add(&fakePullBatch{
		rows:        []wire.Row{pullTestRow(1), pullTestRow(2)},
		streamErr:   errors.New("db connection lost"),
		streamAfter: 1,
	})
	s, _ := newPullTestServer(t, cutter, "active")
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()

	req, err := http.NewRequest(http.MethodGet, srv.URL+"/v1/pull?channel="+url.QueryEscape(pullTestChan), nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+pullTestToken)
	req.Header.Set("X-Node-Id", pullTestNode)
	req.Header.Set("Accept-Encoding", "identity")
	client := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET pull: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	_, readErr := io.ReadAll(resp.Body)
	if readErr == nil {
		t.Fatal("body read error = nil; want transport error on stream failure (D-018)")
	}
	if errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
		t.Fatalf("body read error = %v; want unexpected EOF/transport error (D-018)", readErr)
	}
}

func TestPull_DBErrorBeforeHeadersIsEnvelope(t *testing.T) {
	cases := []struct {
		name       string
		setup      func(*fakePullOutbox)
		wantStatus int
		wantCode   string
	}{
		{
			name:       "refresh error",
			setup:      func(*fakePullOutbox) {},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "internal",
		},
		{
			name: "next unavailable",
			setup: func(c *fakePullOutbox) {
				c.nextErr = fmt.Errorf("db: %w", io.ErrUnexpectedEOF)
			},
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "unavailable",
		},
		{
			name: "count unavailable",
			setup: func(c *fakePullOutbox) {
				b := c.add(&fakePullBatch{rows: []wire.Row{pullTestRow(1)}})
				_ = b
				c.mu.Lock()
				for _, fb := range c.byID {
					fb.countErr = context.Canceled
				}
				c.mu.Unlock()
			},
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "unavailable",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cutter := newFakePullOutbox()
			tc.setup(cutter)
			s, router := newPullTestServer(t, cutter, "active")
			if tc.name == "refresh error" {
				router.refreshErr = errors.New("db down")
			}
			rec := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "")
			assertPullError(t, rec, tc.wantStatus, tc.wantCode)
		})
	}
}

func hubMetricValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			match := true
			for k, v := range labels {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == v {
						found = true
						break
					}
				}
				if !found {
					match = false
					break
				}
			}
			if match {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func ackResponseResult(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var resp struct {
		Result string `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode ack response %q: %v", rec.Body.String(), err)
	}
	return resp.Result
}

// D-023: a failed ack calls outbox.Fail and reports failed, or blocked once
// attempts exceed max_attempts; an already acked batch is not resurrected.
func TestTAPPLY5_HubAckFailedResult(t *testing.T) {
	cases := []struct {
		name       string
		batch      *outbox.Batch
		node       string
		token      string
		failErr    error
		setup      func(*fakePullOutbox)
		wantStatus int
		wantResult string
		wantFail   int
		wantMetric string
	}{
		{
			name: "failed result calls Fail",
			batch: &outbox.Batch{
				ID: uuid.New(), Peer: pullTestNode, Channel: pullTestChan, FromNo: 0, ToNo: 1,
				TxnCount: 1, RowCount: 1, Status: "sent",
			},
			node: pullTestNode, token: pullTestToken,
			wantStatus: http.StatusOK, wantResult: "failed", wantFail: 1, wantMetric: "failed",
		},
		{
			name: "typed failed result without error",
			batch: &outbox.Batch{
				ID: uuid.New(), Peer: pullTestNode, Channel: pullTestChan, FromNo: 0, ToNo: 1,
				TxnCount: 1, RowCount: 1, Status: "sent",
			},
			node: pullTestNode, token: pullTestToken,
			wantStatus: http.StatusOK, wantResult: "failed", wantFail: 1, wantMetric: "failed",
		},
		{
			name: "blocked once attempts exceed max",
			batch: &outbox.Batch{
				ID: uuid.New(), Peer: pullTestNode, Channel: pullTestChan, FromNo: 0, ToNo: 1,
				TxnCount: 1, RowCount: 1, Status: "failed", Attempts: 3,
			},
			node: pullTestNode, token: pullTestToken,
			failErr:    fmt.Errorf("attempts limit: %w", outbox.ErrBatchBlocked),
			wantStatus: http.StatusOK, wantResult: "blocked", wantFail: 1, wantMetric: "blocked",
		},
		{
			name: "already acked is idempotent ok",
			batch: &outbox.Batch{
				ID: uuid.New(), Peer: pullTestNode, Channel: pullTestChan, FromNo: 0, ToNo: 1,
				TxnCount: 1, RowCount: 1, Status: "acked",
			},
			node: pullTestNode, token: pullTestToken,
			wantStatus: http.StatusOK, wantResult: "ok", wantFail: 0, wantMetric: "ok",
		},
		{
			name: "other node gets 404",
			batch: &outbox.Batch{
				ID: uuid.New(), Peer: "store2", Channel: pullTestChan, FromNo: 0, ToNo: 1,
				TxnCount: 1, RowCount: 1, Status: "sent",
			},
			node: pullTestNode, token: pullTestToken,
			wantStatus: http.StatusNotFound, wantFail: 0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cutter := newFakePullOutbox()
			cutter.failErr = tc.failErr
			b := cutter.add(&fakePullBatch{batch: tc.batch, rows: []wire.Row{pullTestRow(1)}})
			s, _ := newPullTestServer(t, cutter, "active")
			rec := doAck(s.Handler(), tc.node, tc.token,
				fmt.Sprintf(`{"batch_id":%q,"result":"failed","error":"apply failed on public.sale"}`, b.ID))
			if tc.wantStatus != http.StatusOK {
				assertPullError(t, rec, tc.wantStatus, "not_found")
			} else if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
			}
			if tc.wantStatus == http.StatusOK {
				if got := ackResponseResult(t, rec); got != tc.wantResult {
					t.Errorf("result = %q, want %q", got, tc.wantResult)
				}
			}
			cutter.mu.Lock()
			failCalls := cutter.failCalls
			failCause := ""
			if len(cutter.failCauses) > 0 {
				failCause = cutter.failCauses[0]
			}
			cutter.mu.Unlock()
			if failCalls != tc.wantFail {
				t.Errorf("Fail calls = %d, want %d", failCalls, tc.wantFail)
			}
			if tc.wantFail > 0 && !strings.Contains(failCause, "apply failed on public.sale") {
				t.Errorf("Fail cause = %q, want error text passed", failCause)
			}
			if tc.wantMetric != "" {
				got := hubMetricValue(t, s.registry, "hubsync_pull_batches_total",
					map[string]string{"channel": pullTestChan, "result": tc.wantMetric})
				if got != 1 {
					t.Errorf("metric %s = %v, want 1", tc.wantMetric, got)
				}
			}
		})
	}
}

func TestTAPPLY5_HubAckAlreadyBlockedIsIdempotent(t *testing.T) {
	cases := []struct {
		name            string
		maxAttempts     int
		attempts        int
		failErr         error
		wantFailCalls   int
		wantPullBlocked float64
		wantSentFailed  float64
	}{
		{
			name:          "default max attempts already blocked",
			attempts:      defaultMaxAttempts + 1,
			wantFailCalls: 0,
		},
		{
			name:          "custom max attempts already blocked",
			maxAttempts:   2,
			attempts:      3,
			wantFailCalls: 0,
		},
		{
			name:            "custom max attempts at limit still calls Fail",
			maxAttempts:     2,
			attempts:        2,
			failErr:         fmt.Errorf("attempts limit: %w", outbox.ErrBatchBlocked),
			wantFailCalls:   1,
			wantPullBlocked: 1,
			wantSentFailed:  1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cutter := newFakePullOutbox()
			cutter.failErr = tc.failErr
			b := cutter.add(&fakePullBatch{
				batch: &outbox.Batch{
					ID: uuid.New(), Peer: pullTestNode, Channel: pullTestChan, FromNo: 0, ToNo: 1,
					TxnCount: 1, RowCount: 1, Status: "failed", Attempts: tc.attempts,
				},
				rows: []wire.Row{pullTestRow(1)},
			})
			var mutate func(*Options)
			if tc.maxAttempts > 0 {
				maxAttempts := tc.maxAttempts
				mutate = func(o *Options) { o.MaxAttempts = maxAttempts }
			}
			s, _ := newPullTestServerWithOptions(t, cutter, "active", mutate)
			rec := doAck(s.Handler(), pullTestNode, pullTestToken,
				fmt.Sprintf(`{"batch_id":%q,"result":"failed","error":"still failing"}`, b.ID))
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
			}
			if got := ackResponseResult(t, rec); got != "blocked" {
				t.Errorf("result = %q, want blocked", got)
			}
			cutter.mu.Lock()
			failCalls := cutter.failCalls
			cutter.mu.Unlock()
			if failCalls != tc.wantFailCalls {
				t.Errorf("Fail calls = %d, want %d", failCalls, tc.wantFailCalls)
			}
			if got := hubMetricValue(t, s.registry, "hubsync_pull_batches_total",
				map[string]string{"channel": pullTestChan, "result": "blocked"}); got != tc.wantPullBlocked {
				t.Errorf("hubsync_pull_batches_total{result=blocked} = %v, want %v", got, tc.wantPullBlocked)
			}
			if got := hubMetricValue(t, s.registry, "hubsync_batches_total",
				map[string]string{"channel": pullTestChan, "direction": "sent", "result": "failed"}); got != tc.wantSentFailed {
				t.Errorf("hubsync_batches_total{direction=sent,result=failed} = %v, want %v", got, tc.wantSentFailed)
			}
		})
	}
}

func TestTAPPLY5_HubAckErrorFieldValidationAndSanitising(t *testing.T) {
	long := strings.Repeat("é", 600)
	cases := []struct {
		name        string
		body        func(id uuid.UUID) string
		wantStatus  int
		wantResult  string
		wantFail    int
		wantCause   string
		wantNoCause bool
	}{
		{
			name: "error with applied is 400",
			body: func(id uuid.UUID) string {
				return fmt.Sprintf(`{"batch_id":%q,"result":"applied","error":"boom"}`, id)
			},
			wantStatus: http.StatusBadRequest,
		},
		{
			name: "error with duplicate is 400",
			body: func(id uuid.UUID) string {
				return fmt.Sprintf(`{"batch_id":%q,"result":"duplicate","error":"boom"}`, id)
			},
			wantStatus: http.StatusBadRequest,
		},
		{
			name: "failed without error is allowed",
			body: func(id uuid.UUID) string {
				return fmt.Sprintf(`{"batch_id":%q,"result":"failed"}`, id)
			},
			wantStatus: http.StatusOK, wantResult: "failed", wantFail: 1, wantCause: "",
		},
		{
			name: "failed strips control chars and truncates to 500 runes",
			body: func(id uuid.UUID) string {
				msg := "bad\x00\x01\n\t\r\x7f " + long
				b, _ := json.Marshal(msg)
				return fmt.Sprintf(`{"batch_id":%q,"result":"failed","error":%s}`, id, b)
			},
			wantStatus: http.StatusOK, wantResult: "failed", wantFail: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cutter := newFakePullOutbox()
			b := cutter.add(&fakePullBatch{
				batch: &outbox.Batch{
					ID: uuid.New(), Peer: pullTestNode, Channel: pullTestChan, FromNo: 0, ToNo: 1,
					TxnCount: 1, RowCount: 1, Status: "sent",
				},
				rows: []wire.Row{pullTestRow(1)},
			})
			s, _ := newPullTestServer(t, cutter, "active")
			rec := doAck(s.Handler(), pullTestNode, pullTestToken, tc.body(b.ID))
			if tc.wantStatus == http.StatusBadRequest {
				assertPullError(t, rec, tc.wantStatus, "bad_batch")
			} else if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
			}
			cutter.mu.Lock()
			failCalls := cutter.failCalls
			var causes []string
			causes = append(causes, cutter.failCauses...)
			cutter.mu.Unlock()
			if failCalls != tc.wantFail {
				t.Fatalf("Fail calls = %d, want %d", failCalls, tc.wantFail)
			}
			if tc.wantFail == 0 {
				return
			}
			cause := causes[0]
			for _, r := range cause {
				if r == '\n' || r == '\r' || r == '\t' || r == 0 || r == 1 || r == 0x7f {
					t.Errorf("cause contains control rune %U: %q", r, cause)
				}
			}
			if n := len([]rune(cause)); n > 500 {
				t.Errorf("cause runes = %d, want <= 500", n)
			}
			if tc.wantCause != "" && cause != tc.wantCause {
				t.Errorf("cause = %q, want %q", cause, tc.wantCause)
			}
			if strings.Contains(cause, "é") && len([]rune(cause)) != 500 {
				t.Errorf("truncated cause runes = %d, want 500", len([]rune(cause)))
			}
		})
	}
}

func TestTAPPLY5_HubPullBlockedBatchReturns204AndWarnsOncePerMinute(t *testing.T) {
	batchWith := func(status string, attempts int) *fakePullBatch {
		return &fakePullBatch{
			batch: &outbox.Batch{
				ID: uuid.New(), Peer: pullTestNode, Channel: pullTestChan, FromNo: 0, ToNo: 1,
				TxnCount: 1, RowCount: 1, Status: status, Attempts: attempts,
			},
			rows: []wire.Row{pullTestRow(1)},
		}
	}

	t.Run("attempts over max returns 204 and warns at most once per minute", func(t *testing.T) {
		cutter := newFakePullOutbox()
		cutter.add(batchWith("failed", 11))
		s, _ := newPullTestServer(t, cutter, "active")
		// maxAttempts defaults to 10 on a Hub built with New.
		if s.maxAttempts != 10 {
			t.Fatalf("default maxAttempts = %d, want 10", s.maxAttempts)
		}
		var logBuf bytes.Buffer
		s.log = slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		fakeClock := s.clock.(*clock.Fake)

		for i := 0; i < 2; i++ {
			rec := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "")
			if rec.Code != http.StatusNoContent {
				t.Fatalf("pull %d status = %d, want 204 (body: %s)", i, rec.Code, rec.Body.String())
			}
			if rec.Body.Len() != 0 {
				t.Fatalf("pull %d 204 body = %q, want empty", i, rec.Body.String())
			}
		}
		if got := len(cutter.markSentIDsCopy()); got != 0 {
			t.Fatalf("MarkSent called %d times for blocked batch", got)
		}
		if got := strings.Count(logBuf.String(), `"level":"WARN"`); got != 1 {
			t.Fatalf("WARN logs = %d, want 1: %s", got, logBuf.String())
		}
		if !strings.Contains(logBuf.String(), "batch_id") || !strings.Contains(logBuf.String(), "channel") {
			t.Fatalf("WARN log lacks batch_id/channel: %s", logBuf.String())
		}
		fakeClock.Advance(61 * time.Second)
		rec := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "")
		if rec.Code != http.StatusNoContent {
			t.Fatalf("pull after minute status = %d, want 204", rec.Code)
		}
		if got := strings.Count(logBuf.String(), `"level":"WARN"`); got != 2 {
			t.Fatalf("WARN logs after a minute = %d, want 2: %s", got, logBuf.String())
		}
	})

	t.Run("failed batch within max attempts is re-served", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			attempts int
		}{
			{name: "attempts below max", attempts: 2},
			{name: "attempts equal max", attempts: 10},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cutter := newFakePullOutbox()
				b := cutter.add(batchWith("failed", tc.attempts))
				s, _ := newPullTestServer(t, cutter, "active")
				rec := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "")
				if rec.Code != http.StatusOK {
					t.Fatalf("status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
				}
				hdr, rows := decodePullResponse(t, rec)
				if hdr.BatchID != b.ID || len(rows) != 1 {
					t.Fatalf("batch/rows = %s/%d, want %s/1", hdr.BatchID, len(rows), b.ID)
				}
				if got := cutter.markSentIDsCopy(); len(got) != 1 || got[0] != b.ID {
					t.Fatalf("MarkSent = %v, want [%s]", got, b.ID)
				}
			})
		}
	})

	t.Run("custom maxAttempts threshold", func(t *testing.T) {
		cutter := newFakePullOutbox()
		cutter.add(batchWith("failed", 4))
		s, _ := newPullTestServer(t, cutter, "active")
		s.maxAttempts = 3
		rec := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "")
		if rec.Code != http.StatusNoContent {
			t.Fatalf("status = %d, want 204", rec.Code)
		}
	})
}

func TestPull_ConfiguredCompressionPreferred(t *testing.T) {
	cutter := newFakePullOutbox()
	cutter.add(&fakePullBatch{
		batch: &outbox.Batch{
			ID:   uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f"),
			Peer: pullTestNode, Channel: pullTestChan,
			FromNo: 0, ToNo: 1, TxnCount: 1, RowCount: 1,
		},
		rows: []wire.Row{pullTestRow(1)},
	})
	s, _ := newPullTestServerWithOptions(t, cutter, "active", func(o *Options) {
		o.Compression = "gzip"
	})
	rec := doPull(s.Handler(), pullTestNode, pullTestToken, "?channel="+pullTestChan, "zstd, gzip")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}
	if ce := rec.Header().Get("Content-Encoding"); ce != "gzip" {
		t.Fatalf("Content-Encoding = %q, want gzip", ce)
	}
	if _, rows := decodePullResponse(t, rec); len(rows) != 1 {
		t.Fatalf("decoded rows = %d, want 1", len(rows))
	}
}

func TestNew_InvalidCompressionRejected(t *testing.T) {
	_, err := New(Options{
		NodeID:      "hub",
		Pool:        &pgxpool.Pool{},
		Registry:    prometheus.NewRegistry(),
		Compression: "lz4",
	})
	if err == nil || !strings.Contains(err.Error(), "compression") {
		t.Fatalf("New invalid compression err = %v, want compression error", err)
	}
}
