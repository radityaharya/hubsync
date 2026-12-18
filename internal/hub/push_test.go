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

	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/wire"
)

const (
	pushTestNode   = "store1"
	pushTestToken  = "push-test-token-0123456789abcdef"
	pushTestChan   = "trading"
	pushTestSecret = "row-secret-value-should-not-leak"
)

var pushTestBatchID = uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f")

type fakeBatchApplier struct {
	mu     sync.Mutex
	calls  int
	peer   string
	rows   int
	result apply.Result
	err    error
	hook   func(ctx context.Context, peer string, dec *wire.Decoder) (apply.Result, error)
}

func (f *fakeBatchApplier) Apply(ctx context.Context, peer string, dec *wire.Decoder) (apply.Result, error) {
	f.mu.Lock()
	f.calls++
	hook := f.hook
	f.mu.Unlock()
	if hook != nil {
		return hook(ctx, peer, dec)
	}
	if _, err := dec.Header(); err != nil {
		return "", err
	}
	n := 0
	for {
		_, err := dec.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", err
		}
		n++
	}
	f.mu.Lock()
	f.peer = peer
	f.rows = n
	err := f.err
	result := f.result
	f.mu.Unlock()
	if err != nil {
		return "", err
	}
	if result == "" {
		result = apply.Applied
	}
	return result, nil
}

func (f *fakeBatchApplier) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeBatchApplier) seen() (peer string, rows int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.peer, f.rows
}

func newPushServer(t *testing.T, ap batchApplier, workers int, status string) *Server {
	t.Helper()
	if status == "" {
		status = "active"
	}
	s, err := New(Options{
		NodeID:       "hub",
		Pool:         &pgxpool.Pool{},
		Clock:        &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)},
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		Registry:     prometheus.NewRegistry(),
		ApplyWorkers: workers,
	})
	if err != nil {
		t.Fatalf("hub.New: %v", err)
	}
	s.lookup = fakeLookup{nodes: map[string]fakeNode{
		pushTestNode: {hash: HashToken(pushTestToken), status: status},
	}}
	s.applier = ap
	s.channelBacklog = func(context.Context, string, string) (int64, error) { return 0, nil }
	s.handler = s.buildHandler()
	s.admin = s.buildAdminHandler()
	return s
}

func encodePushBatch(t *testing.T, h wire.Header, rows ...wire.Row) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	if err := enc.WriteHeader(&h); err != nil {
		t.Fatalf("write header: %v", err)
	}
	for i := range rows {
		if err := enc.WriteRow(&rows[i]); err != nil {
			t.Fatalf("write row %d: %v", i, err)
		}
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	return buf.Bytes()
}

func pushHeader(node, channel string, rowCount int) wire.Header {
	return wire.Header{
		BatchID:       pushTestBatchID,
		Node:          node,
		Channel:       channel,
		SchemaVersion: 1,
		FromNo:        0,
		ToNo:          1,
		TxnCount:      1,
		RowCount:      rowCount,
	}
}

func pushRow(node, name string) wire.Row {
	return wire.Row{
		C:      1,
		Seq:    1,
		Origin: node,
		T:      "public.items",
		Op:     "I",
		PK:     json.RawMessage(`{"id":1}`),
		Row:    json.RawMessage(`{"id":1,"name":"` + name + `"}`),
	}
}

func validPushBody(t *testing.T, node, channel string) []byte {
	t.Helper()
	return encodePushBatch(t, pushHeader(node, channel, 1), pushRow(node, pushTestSecret))
}

func compressPushBody(t *testing.T, body []byte, enc wire.Encoding) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := wire.NewCompressWriter(&buf, enc)
	if err != nil {
		t.Fatalf("NewCompressWriter(%s): %v", enc, err)
	}
	if _, err := w.Write(body); err != nil {
		t.Fatalf("compress write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("compress close: %v", err)
	}
	return buf.Bytes()
}

func pushRequest(h http.Handler, node, token, path, encoding string, body io.Reader) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, body)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", node)
	if encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func doPush(t *testing.T, h http.Handler, node, token, channel, encoding string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	path := "/v1/push?channel=" + url.QueryEscape(channel)
	return pushRequest(h, node, token, path, encoding, bytes.NewReader(body))
}

func decodePushEnvelope(t *testing.T, rec *httptest.ResponseRecorder) wire.Envelope {
	t.Helper()
	var env wire.Envelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode error envelope %q: %v", rec.Body.String(), err)
	}
	return env
}

func assertPushError(t *testing.T, rec *httptest.ResponseRecorder, wantStatus int, wantCode string) wire.Envelope {
	t.Helper()
	if rec.Code != wantStatus {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, wantStatus, rec.Body.String())
	}
	env := decodePushEnvelope(t, rec)
	if env.Error.Code != wantCode {
		t.Fatalf("error code = %q, want %q (body: %s)", env.Error.Code, wantCode, rec.Body.String())
	}
	return env
}

func TestPush_MissingOrInvalidChannel400(t *testing.T) {
	ap := &fakeBatchApplier{}
	s := newPushServer(t, ap, 0, "active")
	body := validPushBody(t, pushTestNode, pushTestChan)
	cases := []struct {
		name string
		path string
	}{
		{name: "missing", path: "/v1/push"},
		{name: "empty", path: "/v1/push?channel="},
		{name: "uppercase", path: "/v1/push?channel=Trading"},
		{name: "starts with digit", path: "/v1/push?channel=1trading"},
		{name: "hyphen", path: "/v1/push?channel=stock-take"},
		{name: "too long", path: "/v1/push?channel=" + strings.Repeat("a", 32)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := pushRequest(s.Handler(), pushTestNode, pushTestToken, tc.path, "", bytes.NewReader(body))
			assertPushError(t, rec, http.StatusBadRequest, "bad_batch")
		})
	}
	if got := ap.callCount(); got != 0 {
		t.Fatalf("applier calls = %d, want 0", got)
	}
}

func TestPush_StatusGate(t *testing.T) {
	cases := []struct {
		name       string
		status     string
		wantStatus int
		wantCode   string
	}{
		{name: "active", status: "active", wantStatus: http.StatusOK},
		{name: "needs_load", status: "needs_load", wantStatus: http.StatusConflict, wantCode: "reload_required"},
		{name: "loading", status: "loading", wantStatus: http.StatusConflict, wantCode: "reload_required"},
		{name: "blocked", status: "blocked", wantStatus: http.StatusForbidden, wantCode: "node_blocked"},
		{name: "disabled", status: "disabled", wantStatus: http.StatusForbidden, wantCode: "node_blocked"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ap := &fakeBatchApplier{}
			s := newPushServer(t, ap, 0, tc.status)
			body := validPushBody(t, pushTestNode, pushTestChan)
			rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "", body)
			if tc.wantCode == "" {
				if rec.Code != tc.wantStatus {
					t.Fatalf("status = %d, want %d (body: %s)", rec.Code, tc.wantStatus, rec.Body.String())
				}
				if ap.callCount() != 1 {
					t.Fatalf("applier calls = %d, want 1", ap.callCount())
				}
				return
			}
			assertPushError(t, rec, tc.wantStatus, tc.wantCode)
			if ap.callCount() != 0 {
				t.Fatalf("applier calls = %d, want 0", ap.callCount())
			}
		})
	}
}

func TestPush_HeaderMismatch400(t *testing.T) {
	cases := []struct {
		name       string
		headerNode string
		headerChan string
	}{
		{name: "node mismatch", headerNode: "store2", headerChan: pushTestChan},
		{name: "channel mismatch", headerNode: pushTestNode, headerChan: "stocktake"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ap := &fakeBatchApplier{}
			s := newPushServer(t, ap, 0, "active")
			body := encodePushBatch(t, pushHeader(tc.headerNode, tc.headerChan, 1), pushRow(pushTestNode, "widget"))
			rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "", body)
			assertPushError(t, rec, http.StatusBadRequest, "bad_batch")
			if ap.callCount() != 0 {
				t.Fatalf("applier calls = %d, want 0", ap.callCount())
			}
		})
	}
}

func TestPush_CompressionAccepted(t *testing.T) {
	cases := []struct {
		name string
		enc  wire.Encoding
		hdr  string
	}{
		{name: "identity", enc: wire.EncIdentity, hdr: ""},
		{name: "gzip", enc: wire.EncGzip, hdr: "gzip"},
		{name: "zstd", enc: wire.EncZstd, hdr: "zstd"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ap := &fakeBatchApplier{}
			s := newPushServer(t, ap, 0, "active")
			body := validPushBody(t, pushTestNode, pushTestChan)
			if tc.enc != wire.EncIdentity {
				body = compressPushBody(t, body, tc.enc)
			}
			rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, tc.hdr, body)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
			}
			peer, rows := ap.seen()
			if peer != pushTestNode || rows != 1 {
				t.Fatalf("applier saw peer=%q rows=%d, want %q 1", peer, rows, pushTestNode)
			}
		})
	}
}

func TestPush_UnsupportedEncoding415(t *testing.T) {
	for _, encoding := range []string{"br", "deflate", "zstd, gzip"} {
		t.Run(encoding, func(t *testing.T) {
			ap := &fakeBatchApplier{}
			s := newPushServer(t, ap, 0, "active")
			body := validPushBody(t, pushTestNode, pushTestChan)
			rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, encoding, body)
			assertPushError(t, rec, http.StatusUnsupportedMediaType, "bad_batch")
			if ap.callCount() != 0 {
				t.Fatalf("applier calls = %d, want 0", ap.callCount())
			}
		})
	}
}

func TestPush_CorruptContent400(t *testing.T) {
	cases := []struct {
		name string
		enc  string
		body []byte
	}{
		{name: "identity malformed json", enc: "", body: []byte("not json\n")},
		{name: "gzip garbage", enc: "gzip", body: []byte("this is definitely not a gzip stream")},
		{name: "zstd garbage", enc: "zstd", body: []byte("this is definitely not a zstd frame")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ap := &fakeBatchApplier{}
			s := newPushServer(t, ap, 0, "active")
			rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, tc.enc, tc.body)
			assertPushError(t, rec, http.StatusBadRequest, "bad_batch")
		})
	}
}

type errAfterReader struct {
	data []byte
	off  int
	err  error
}

func (r *errAfterReader) Read(p []byte) (int, error) {
	if r.off >= len(r.data) {
		return 0, r.err
	}
	n := copy(p, r.data[r.off:])
	r.off += n
	return n, nil
}

func TestPush_CutBody503(t *testing.T) {
	full := validPushBody(t, pushTestNode, pushTestChan)
	headerEnd := bytes.IndexByte(full, '\n') + 1
	if headerEnd <= 0 || headerEnd+10 >= len(full) {
		t.Fatalf("unexpected body shape: %d bytes", len(full))
	}
	prefix := full[:headerEnd+10]
	gz := compressPushBody(t, full, wire.EncGzip)

	cases := []struct {
		name string
		enc  string
		r    io.Reader
	}{
		{
			name: "identity cut mid-row",
			enc:  "",
			r:    &errAfterReader{data: prefix, err: io.ErrUnexpectedEOF},
		},
		{
			name: "gzip truncated stream",
			enc:  "gzip",
			r:    bytes.NewReader(gz[:len(gz)/2]),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ap := &fakeBatchApplier{}
			s := newPushServer(t, ap, 0, "active")
			rec := pushRequest(s.Handler(), pushTestNode, pushTestToken,
				"/v1/push?channel="+url.QueryEscape(pushTestChan), tc.enc, tc.r)
			assertPushError(t, rec, http.StatusServiceUnavailable, "unavailable")
		})
	}
}

func TestPush_Oversize413(t *testing.T) {
	bigName := strings.Repeat("x", 4096)
	for _, enc := range []wire.Encoding{wire.EncIdentity, wire.EncGzip} {
		t.Run(string(enc), func(t *testing.T) {
			ap := &fakeBatchApplier{}
			s := newPushServer(t, ap, 0, "active")
			s.maxPushBody = 1024
			body := encodePushBatch(t, pushHeader(pushTestNode, pushTestChan, 1), pushRow(pushTestNode, bigName))
			hdr := ""
			if enc != wire.EncIdentity {
				hdr = string(enc)
				body = compressPushBody(t, body, enc)
				if len(body) >= 1024 {
					t.Fatalf("compressed body is %d bytes, test needs it under the limit", len(body))
				}
			}
			rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, hdr, body)
			assertPushError(t, rec, http.StatusRequestEntityTooLarge, "too_large")
		})
	}
}

func TestPush_AppliedAndDuplicateResults(t *testing.T) {
	cases := []struct {
		name   string
		result apply.Result
		want   string
	}{
		{name: "applied", result: apply.Applied, want: "applied"},
		{name: "duplicate", result: apply.Duplicate, want: "duplicate"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ap := &fakeBatchApplier{result: tc.result}
			s := newPushServer(t, ap, 0, "active")
			body := validPushBody(t, pushTestNode, pushTestChan)
			rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "", body)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
			}
			if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
				t.Fatalf("Content-Type = %q, want application/json", ct)
			}
			var resp struct {
				Result string `json:"result"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode response %q: %v", rec.Body.String(), err)
			}
			if resp.Result != tc.want {
				t.Fatalf("result = %q, want %q", resp.Result, tc.want)
			}
		})
	}
}

type blockingApplier struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBlockingApplier() *blockingApplier {
	return &blockingApplier{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (b *blockingApplier) hook(ctx context.Context, _ string, _ *wire.Decoder) (apply.Result, error) {
	b.once.Do(func() { close(b.entered) })
	select {
	case <-b.release:
		return apply.Applied, nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (b *blockingApplier) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-b.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("blocking applier was not entered")
	}
}

func TestPush_ConcurrentSameKey429(t *testing.T) {
	block := newBlockingApplier()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(block.release) }) }
	defer release()

	ap := &fakeBatchApplier{hook: block.hook}
	s := newPushServer(t, ap, 2, "active")
	body := validPushBody(t, pushTestNode, pushTestChan)

	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		firstDone <- doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "", body)
	}()
	block.waitEntered(t)

	rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "", body)
	env := assertPushError(t, rec, http.StatusTooManyRequests, "channel_busy")
	if env.Error.RetryAfterS != 1 {
		t.Fatalf("retry_after_s = %d, want 1", env.Error.RetryAfterS)
	}
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After = %q, want 1", got)
	}

	release()
	select {
	case first := <-firstDone:
		if first.Code != http.StatusOK {
			t.Fatalf("first push status = %d, want 200 (body: %s)", first.Code, first.Body.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first push did not finish")
	}
}

func TestPush_WorkerSemaphore429(t *testing.T) {
	block := newBlockingApplier()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(block.release) }) }
	defer release()

	ap := &fakeBatchApplier{hook: block.hook}
	s := newPushServer(t, ap, 1, "active")

	firstBody := validPushBody(t, pushTestNode, pushTestChan)
	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		firstDone <- doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "", firstBody)
	}()
	block.waitEntered(t)

	otherBody := validPushBody(t, pushTestNode, "stocktake")
	rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, "stocktake", "", otherBody)
	env := assertPushError(t, rec, http.StatusTooManyRequests, "channel_busy")
	if env.Error.RetryAfterS != 2 {
		t.Fatalf("retry_after_s = %d, want 2", env.Error.RetryAfterS)
	}
	if got := rec.Header().Get("Retry-After"); got != "2" {
		t.Fatalf("Retry-After = %q, want 2", got)
	}

	release()
	select {
	case first := <-firstDone:
		if first.Code != http.StatusOK {
			t.Fatalf("first push status = %d, want 200 (body: %s)", first.Code, first.Body.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first push did not finish")
	}
}

func TestPush_WireErrorMapping(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
		wantRetry  int
	}{
		{name: "bad batch", err: wire.Errorf(wire.ErrBadBatch, 0, "bad"), wantStatus: 400, wantCode: "bad_batch"},
		{name: "unsupported encoding", err: wire.Errorf(wire.ErrUnsupportedEncoding, 0, "enc"), wantStatus: 415, wantCode: "bad_batch"},
		{name: "unauthorized", err: wire.Errorf(wire.ErrUnauthorized, 0, "unauth"), wantStatus: 401, wantCode: "unauthorized"},
		{name: "node blocked", err: wire.Errorf(wire.ErrNodeBlocked, 0, "blocked"), wantStatus: 403, wantCode: "node_blocked"},
		{name: "not found", err: wire.Errorf(wire.ErrNotFound, 0, "nf"), wantStatus: 404, wantCode: "not_found"},
		{name: "schema mismatch", err: wire.Errorf(wire.ErrSchemaMismatch, 0, "schema"), wantStatus: 409, wantCode: "schema_mismatch"},
		{name: "reload required", err: wire.Errorf(wire.ErrReloadRequired, 0, "reload"), wantStatus: 409, wantCode: "reload_required"},
		{name: "too large", err: wire.Errorf(wire.ErrTooLarge, 0, "large"), wantStatus: 413, wantCode: "too_large"},
		{name: "apply failed", err: wire.Errorf(wire.ErrApplyFailed, 0, "apply"), wantStatus: 422, wantCode: "apply_failed"},
		{name: "channel busy", err: wire.Errorf(wire.ErrChannelBusy, 2*time.Second, "busy"), wantStatus: 429, wantCode: "channel_busy", wantRetry: 2},
		{name: "unavailable", err: wire.Errorf(wire.ErrUnavailable, 0, "down"), wantStatus: 503, wantCode: "unavailable"},
		{name: "context canceled", err: context.Canceled, wantStatus: 503, wantCode: "unavailable"},
		{name: "context deadline", err: context.DeadlineExceeded, wantStatus: 503, wantCode: "unavailable"},
		{name: "unexpected eof", err: io.ErrUnexpectedEOF, wantStatus: 503, wantCode: "unavailable"},
		{name: "unavailable wrapped", err: fmt.Errorf("apply: %w: postgres 40P01", wire.ErrUnavailable), wantStatus: 503, wantCode: "unavailable"},
		{name: "apply failed wrapped", err: fmt.Errorf("apply: %w: postgres 23505", wire.ErrApplyFailed), wantStatus: 422, wantCode: "apply_failed"},
		{name: "unknown error", err: errors.New("secret=" + pushTestSecret), wantStatus: 422, wantCode: "apply_failed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ap := &fakeBatchApplier{err: tc.err}
			s := newPushServer(t, ap, 0, "active")
			body := validPushBody(t, pushTestNode, pushTestChan)
			rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "", body)
			env := assertPushError(t, rec, tc.wantStatus, tc.wantCode)
			if env.Error.RetryAfterS != tc.wantRetry {
				t.Fatalf("retry_after_s = %d, want %d", env.Error.RetryAfterS, tc.wantRetry)
			}
			if strings.Contains(rec.Body.String(), pushTestSecret) {
				t.Fatalf("error body leaked row content: %s", rec.Body.String())
			}
		})
	}
}

func TestPush_Metrics(t *testing.T) {
	ap := &fakeBatchApplier{result: apply.Applied}
	s := newPushServer(t, ap, 0, "active")
	body := validPushBody(t, pushTestNode, pushTestChan)

	if rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "", body); rec.Code != http.StatusOK {
		t.Fatalf("applied push status = %d, want 200", rec.Code)
	}
	ap.mu.Lock()
	ap.result = apply.Duplicate
	ap.mu.Unlock()
	if rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "", body); rec.Code != http.StatusOK {
		t.Fatalf("duplicate push status = %d, want 200", rec.Code)
	}
	ap.mu.Lock()
	ap.result = ""
	ap.err = wire.Errorf(wire.ErrBadBatch, 0, "bad")
	ap.mu.Unlock()
	if rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "", body); rec.Code != http.StatusBadRequest {
		t.Fatalf("error push status = %d, want 400", rec.Code)
	}

	mfs, err := s.registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	counts := map[string]float64{}
	sawDuration := false
	for _, mf := range mfs {
		switch mf.GetName() {
		case "hubsync_push_batches_total", "hubsync_push_batches":
			for _, m := range mf.GetMetric() {
				var result string
				for _, lbl := range m.GetLabel() {
					if lbl.GetName() == "result" {
						result = lbl.GetValue()
					}
				}
				counts[result] = m.GetCounter().GetValue()
			}
		case "hubsync_push_duration_seconds":
			sawDuration = len(mf.GetMetric()) > 0
		}
	}
	for _, result := range []string{"applied", "duplicate", "error"} {
		if got := counts[result]; got != 1 {
			t.Fatalf("counter{channel=%s,result=%s} = %v, want 1 (all=%v)", pushTestChan, result, got, counts)
		}
	}
	if !sawDuration {
		t.Fatal("push duration histogram has no metrics")
	}
}

func TestPush_ChannelBacklogLimit429(t *testing.T) {
	ap := &fakeBatchApplier{result: apply.Applied}
	s := newPushServer(t, ap, 0, "active")
	s.channelBacklogLimit = 10
	var gotNode, gotChannel string
	queries := 0
	s.channelBacklog = func(_ context.Context, nodeID, channel string) (int64, error) {
		gotNode, gotChannel = nodeID, channel
		queries++
		return 11, nil
	}
	body := validPushBody(t, pushTestNode, pushTestChan)
	rec := doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "identity", body)
	env := assertPushError(t, rec, http.StatusTooManyRequests, "channel_busy")
	if env.Error.RetryAfterS != 30 {
		t.Fatalf("retry_after_s = %d, want 30", env.Error.RetryAfterS)
	}
	if gotNode != pushTestNode || gotChannel != pushTestChan {
		t.Fatalf("backlog checked (%q, %q), want (%q, %q)", gotNode, gotChannel, pushTestNode, pushTestChan)
	}
	if got := ap.callCount(); got != 0 {
		t.Fatalf("applier calls = %d, want 0", got)
	}

	// Within the cache TTL the stored result is reused even if the function
	// changed, so a burst of retries does not hit PostgreSQL on every push.
	s.channelBacklog = func(context.Context, string, string) (int64, error) {
		queries++
		return 10, nil
	}
	rec = doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "identity", body)
	assertPushError(t, rec, http.StatusTooManyRequests, "channel_busy")
	if queries != 1 {
		t.Fatalf("backlog queries = %d, want 1 (cached)", queries)
	}

	s.clock.(*clock.Fake).Advance(channelBacklogCacheTTL + time.Second)
	rec = doPush(t, s.Handler(), pushTestNode, pushTestToken, pushTestChan, "identity", body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status at limit = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}
	if got := ap.callCount(); got != 1 {
		t.Fatalf("applier calls = %d, want 1", got)
	}
	if queries != 2 {
		t.Fatalf("backlog queries after cache expiry = %d, want 2", queries)
	}
}

func TestNew_DecompressionRatioOption(t *testing.T) {
	zero := 0
	neg := -1
	build := func(ratio *int) (*Server, error) {
		return New(Options{
			NodeID:                "hub",
			Pool:                  &pgxpool.Pool{},
			Registry:              prometheus.NewRegistry(),
			MaxDecompressionRatio: ratio,
		})
	}
	s, err := build(nil)
	if err != nil || s.maxDecompressionRatio != defaultMaxDecompressionRatio {
		t.Fatalf("nil ratio = %v, %v; want default %d", s, err, defaultMaxDecompressionRatio)
	}
	s, err = build(&zero)
	if err != nil || s.maxDecompressionRatio != 0 {
		t.Fatalf("zero ratio = %v, %v; want disabled (0)", s, err)
	}
	if _, err := build(&neg); err == nil {
		t.Fatal("negative ratio accepted")
	}
}
