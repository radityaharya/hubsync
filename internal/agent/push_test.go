package agent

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
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
	"hubsync/internal/outbox"
	"hubsync/internal/wire"
)

type fakeBatch struct {
	batch       *outbox.Batch
	count       int
	rows        []wire.Row
	streamErr   error
	partial     int
	returnCount *int
	countErr    error
}

type fakeCutter struct {
	mu          sync.Mutex
	queue       map[string][]*fakeBatch
	byID        map[uuid.UUID]*fakeBatch
	nextCalls   []string
	markSentIDs []uuid.UUID
	ackedIDs    []uuid.UUID
	failedIDs   []uuid.UUID
	failCauses  []error
	failErr     error
	ackErr      error
	markSentErr error
	nextErr     error
}

func newFakeCutter(batches ...*fakeBatch) *fakeCutter {
	f := &fakeCutter{
		queue: make(map[string][]*fakeBatch),
		byID:  make(map[uuid.UUID]*fakeBatch),
	}
	for _, fb := range batches {
		f.addBatch(fb)
	}
	return f
}

func (f *fakeCutter) addBatch(fb *fakeBatch) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.byID[fb.batch.ID] = fb
	f.queue[fb.batch.Channel] = append(f.queue[fb.batch.Channel], fb)
}

func (f *fakeCutter) Next(ctx context.Context, peer, channel string) (*outbox.Batch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextCalls = append(f.nextCalls, peer+"/"+channel)
	if f.nextErr != nil {
		return nil, f.nextErr
	}
	q := f.queue[channel]
	if len(q) == 0 {
		return nil, nil
	}
	return q[0].batch, nil
}

// CountRows is the test seam for outbox.CountRows, whose real implementation
// is only reachable for the concrete outbox cutter.
func (f *fakeCutter) CountRows(ctx context.Context, b *outbox.Batch) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fb := f.byID[b.ID]
	if fb == nil {
		return 0, fmt.Errorf("fake: unknown batch %s", b.ID)
	}
	if fb.countErr != nil {
		return 0, fb.countErr
	}
	return fb.count, nil
}

func (f *fakeCutter) Stream(ctx context.Context, b *outbox.Batch, w wire.RowWriter) (int, error) {
	f.mu.Lock()
	fb := f.byID[b.ID]
	var rows []wire.Row
	var streamErr error
	var partial int
	var returnCount *int
	if fb != nil {
		rows = fb.rows
		streamErr = fb.streamErr
		partial = fb.partial
		returnCount = fb.returnCount
	}
	f.mu.Unlock()
	if fb == nil {
		return 0, fmt.Errorf("fake: unknown batch %s", b.ID)
	}
	written := 0
	for i := range rows {
		if streamErr != nil && i >= partial {
			return written, streamErr
		}
		r := rows[i]
		if err := w.WriteRow(&r); err != nil {
			return written, err
		}
		written++
	}
	if streamErr != nil {
		return written, streamErr
	}
	if returnCount != nil {
		return *returnCount, nil
	}
	return written, nil
}

func (f *fakeCutter) pop(b *outbox.Batch) {
	q := f.queue[b.Channel]
	if len(q) > 0 && q[0].batch.ID == b.ID {
		f.queue[b.Channel] = q[1:]
	}
}

func (f *fakeCutter) MarkSent(ctx context.Context, id uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.markSentIDs = append(f.markSentIDs, id)
	return f.markSentErr
}

func (f *fakeCutter) Ack(ctx context.Context, id uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ackedIDs = append(f.ackedIDs, id)
	if f.ackErr != nil {
		return f.ackErr
	}
	if fb := f.byID[id]; fb != nil {
		f.pop(fb.batch)
	}
	return nil
}

func (f *fakeCutter) Fail(ctx context.Context, id uuid.UUID, cause error) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failedIDs = append(f.failedIDs, id)
	f.failCauses = append(f.failCauses, cause)
	if f.failErr != nil {
		return f.failErr
	}
	if fb := f.byID[id]; fb != nil {
		f.pop(fb.batch)
	}
	return nil
}

func (f *fakeCutter) acked() []uuid.UUID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uuid.UUID(nil), f.ackedIDs...)
}

func (f *fakeCutter) failed() []uuid.UUID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uuid.UUID(nil), f.failedIDs...)
}

func (f *fakeCutter) markSent() []uuid.UUID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uuid.UUID(nil), f.markSentIDs...)
}

func (f *fakeCutter) nextCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.nextCalls)
}

func (f *fakeCutter) nextCallsFor(channel string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.nextCalls {
		if strings.HasSuffix(c, "/"+channel) {
			n++
		}
	}
	return n
}

func (f *fakeCutter) ackedHas(id uuid.UUID) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, got := range f.ackedIDs {
		if got == id {
			return true
		}
	}
	return false
}

type staticChannels []string

func (s staticChannels) ListChannels(ctx context.Context) ([]string, error) {
	return append([]string(nil), s...), nil
}

type dynamicChannels struct {
	mu       sync.Mutex
	channels []string
}

func (d *dynamicChannels) Set(channels ...string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.channels = append([]string(nil), channels...)
}

func (d *dynamicChannels) ListChannels(ctx context.Context) ([]string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.channels...), nil
}

func testBatch(channel string, from, to int64) *outbox.Batch {
	return &outbox.Batch{
		ID:       uuid.New(),
		Peer:     "hub",
		Channel:  channel,
		FromNo:   from,
		ToNo:     to,
		TxnCount: 1,
		RowCount: 1,
		Status:   "ready",
	}
}

func testRows(from, to int64, n int) []wire.Row {
	rows := make([]wire.Row, 0, n)
	for i := 0; i < n; i++ {
		c := from + int64(i) + 1
		if c > to {
			c = to
		}
		rows = append(rows, wire.Row{
			C:      c,
			Seq:    int64(i + 1),
			Origin: "store1",
			T:      "public.t_ord",
			Op:     "I",
			PK:     json.RawMessage(fmt.Sprintf(`{"id":%d}`, i+1)),
			Row:    json.RawMessage(fmt.Sprintf(`{"id":%d,"v":"v%d"}`, i+1, i+1)),
		})
	}
	return rows
}

type pushRecord struct {
	Method  string
	Path    string
	Channel string
	Header  http.Header
	Body    []byte
	BodyErr error
}

type pushHub struct {
	srv     *httptest.Server
	mu      sync.Mutex
	records []pushRecord
}

func newPushHub(t *testing.T, respond func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord)) *pushHub {
	t.Helper()
	h := &pushHub{}
	h.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, bodyErr := io.ReadAll(r.Body)
		_ = r.Body.Close()
		rec := pushRecord{
			Method:  r.Method,
			Path:    r.URL.Path,
			Channel: r.URL.Query().Get("channel"),
			Header:  r.Header.Clone(),
			Body:    body,
			BodyErr: bodyErr,
		}
		h.mu.Lock()
		h.records = append(h.records, rec)
		n := len(h.records)
		h.mu.Unlock()
		respond(n, w, r, rec)
	}))
	t.Cleanup(h.srv.Close)
	return h
}

func (h *pushHub) URL() string { return h.srv.URL }

func (h *pushHub) reqs() []pushRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]pushRecord, len(h.records))
	copy(out, h.records)
	return out
}

func waitHubReqs(t *testing.T, h *pushHub, n int) []pushRecord {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		reqs := h.reqs()
		if len(reqs) >= n {
			return reqs
		}
		if time.Now().After(deadline) {
			t.Fatalf("hub got %d requests, want %d", len(reqs), n)
		}
		time.Sleep(time.Millisecond)
	}
}

func decodePushBody(t *testing.T, rec pushRecord) (*wire.Header, []wire.Row) {
	t.Helper()
	if rec.BodyErr != nil {
		t.Fatalf("server body read error: %v", rec.BodyErr)
	}
	enc, err := wire.ParseEncoding(rec.Header.Get("Content-Encoding"))
	if err != nil {
		t.Fatalf("parse Content-Encoding %q: %v", rec.Header.Get("Content-Encoding"), err)
	}
	dr, err := wire.NewDecompressReader(bytes.NewReader(rec.Body), enc)
	if err != nil {
		t.Fatalf("decompress: %v", err)
	}
	defer func() { _ = dr.Close() }()
	dec := wire.NewDecoder(dr)
	hdr, err := dec.Header()
	if err != nil {
		t.Fatalf("decode header: %v", err)
	}
	var rows []wire.Row
	for {
		row, err := dec.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode row: %v", err)
		}
		rows = append(rows, *row)
	}
	return hdr, rows
}

func largeRows(from, to int64, n, pad int) []wire.Row {
	rows := make([]wire.Row, 0, n)
	base := strings.Repeat("0123456789abcdef", pad/16+1)[:pad]
	for i := 0; i < n; i++ {
		c := from + int64(i) + 1
		if c > to {
			c = to
		}
		rows = append(rows, wire.Row{
			C:      c,
			Seq:    int64(i + 1),
			Origin: "store1",
			T:      "public.t_ord",
			Op:     "I",
			PK:     json.RawMessage(fmt.Sprintf(`{"id":%d}`, i+1)),
			Row:    json.RawMessage(fmt.Sprintf(`{"id":%d,"pad":%q}`, i+1, base+strconv.Itoa(i))),
		})
	}
	return rows
}

func pushTestOptions(hubURL string, fc outbox.Cutter) Options {
	o := testOptions(hubURL)
	o.Outbox = fc
	return o
}

func counterValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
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

func TestAgentPush_ResponseHandling(t *testing.T) {
	blockedErr := fmt.Errorf("attempts limit: %w", outbox.ErrBatchBlocked)
	tests := []struct {
		name           string
		status         int
		errKind        error
		retryAfter     time.Duration
		failErr        error
		wantAck        bool
		wantFail       bool
		wantErrIs      error
		wantBlocked    bool
		wantRetryAfter time.Duration
		wantMetric     string
		wantSent       int
	}{
		{
			name: "200 applied or duplicate acks", status: http.StatusOK,
			wantAck: true, wantMetric: "acked", wantSent: 1,
		},
		{
			name: "400 bad_batch fails batch", errKind: wire.ErrBadBatch,
			wantFail: true, wantErrIs: wire.ErrBadBatch, wantMetric: "failed",
		},
		{
			name: "422 apply_failed fails batch", errKind: wire.ErrApplyFailed,
			wantFail: true, wantErrIs: wire.ErrApplyFailed, wantMetric: "failed",
		},
		{
			name: "422 apply_failed blocked returns ErrBatchBlocked", errKind: wire.ErrApplyFailed,
			failErr: blockedErr, wantFail: true, wantErrIs: wire.ErrApplyFailed,
			wantBlocked: true, wantMetric: "failed",
		},
		{
			name: "409 schema_mismatch holds without fail", errKind: wire.ErrSchemaMismatch,
			retryAfter: 30 * time.Second, wantErrIs: wire.ErrSchemaMismatch,
			wantRetryAfter: 30 * time.Second, wantMetric: "held",
		},
		{
			name: "409 reload_required returns sentinel", errKind: wire.ErrReloadRequired,
			wantErrIs: wire.ErrReloadRequired, wantMetric: "held",
		},
		{
			name: "429 channel_busy returns retry_after", errKind: wire.ErrChannelBusy,
			retryAfter: 12 * time.Second, wantErrIs: wire.ErrChannelBusy,
			wantRetryAfter: 12 * time.Second, wantMetric: "retry",
		},
		{
			name: "413 too_large fails batch", errKind: wire.ErrTooLarge,
			wantFail: true, wantErrIs: wire.ErrTooLarge, wantMetric: "failed",
		},
		{
			name: "401 unauthorized no fail", errKind: wire.ErrUnauthorized,
			wantErrIs: wire.ErrUnauthorized, wantMetric: "retry",
		},
		{
			name: "403 node_blocked no fail", errKind: wire.ErrNodeBlocked,
			wantErrIs: wire.ErrNodeBlocked, wantMetric: "retry",
		},
		{
			name: "503 unavailable no fail", errKind: wire.ErrUnavailable,
			wantErrIs: wire.ErrUnavailable, wantMetric: "retry",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := testBatch("trading", 0, 1)
			fc := newFakeCutter(&fakeBatch{
				batch: b,
				count: 1,
				rows:  testRows(0, 1, 1),
			})
			fc.failErr = tc.failErr
			hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
				if tc.status == http.StatusOK || (tc.errKind == nil && tc.status == 0) {
					w.WriteHeader(http.StatusOK)
					return
				}
				wire.WriteError(w, wire.Errorf(tc.errKind, tc.retryAfter, "test"))
			})
			a, err := New(pushTestOptions(hub.URL(), fc))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			sent, err := a.PushChannel(context.Background(), "trading")
			if sent != tc.wantSent {
				t.Errorf("sent = %d, want %d", sent, tc.wantSent)
			}
			reqs := hub.reqs()
			if len(reqs) != 1 {
				t.Fatalf("hub requests = %d, want 1", len(reqs))
			}
			if got := reqs[0].Header.Get("Content-Type"); got != "application/x-ndjson" {
				t.Errorf("Content-Type = %q, want application/x-ndjson", got)
			}
			if got := reqs[0].Header.Get("Authorization"); got != "Bearer "+testToken {
				t.Errorf("Authorization = %q", got)
			}
			if got := reqs[0].Header.Get("X-Node-Id"); got != "store1" {
				t.Errorf("X-Node-Id = %q", got)
			}
			if reqs[0].Method != http.MethodPost || reqs[0].Path != "/v1/push" || reqs[0].Channel != "trading" {
				t.Errorf("request = %s %s channel=%q", reqs[0].Method, reqs[0].Path, reqs[0].Channel)
			}

			acked := fc.acked()
			failed := fc.failed()
			if tc.wantAck {
				if len(acked) != 1 || acked[0] != b.ID {
					t.Errorf("acked = %v, want [%s]", acked, b.ID)
				}
				if len(failed) != 0 {
					t.Errorf("failed = %v, want none", failed)
				}
			} else if tc.wantFail {
				if len(failed) != 1 || failed[0] != b.ID {
					t.Errorf("failed = %v, want [%s]", failed, b.ID)
				}
				if len(acked) != 0 {
					t.Errorf("acked = %v, want none", acked)
				}
			} else if len(acked) != 0 || len(failed) != 0 {
				t.Errorf("acked=%v failed=%v, want neither", acked, failed)
			}

			if tc.wantAck {
				if err != nil {
					t.Fatalf("PushChannel error = %v, want nil", err)
				}
			} else {
				if err == nil {
					t.Fatal("PushChannel error = nil, want error")
				}
				if tc.wantErrIs != nil && !errors.Is(err, tc.wantErrIs) {
					t.Errorf("error %v does not match %v", err, tc.wantErrIs)
				}
				if tc.wantBlocked && !errors.Is(err, outbox.ErrBatchBlocked) {
					t.Errorf("error %v does not match ErrBatchBlocked", err)
				}
				if tc.wantRetryAfter > 0 {
					var we *wire.Error
					if !errors.As(err, &we) {
						t.Errorf("error %v has no *wire.Error", err)
					} else if we.RetryAfter != tc.wantRetryAfter {
						t.Errorf("RetryAfter = %v, want %v", we.RetryAfter, tc.wantRetryAfter)
					}
				}
			}
			if len(fc.markSent()) != 1 || fc.markSent()[0] != b.ID {
				t.Errorf("MarkSent = %v, want [%s]", fc.markSent(), b.ID)
			}
			gotBatch := counterValue(t, a.registry, "hubsync_push_batches_total", map[string]string{"channel": "trading", "result": tc.wantMetric})
			if gotBatch != 1 {
				t.Errorf("hubsync_push_batches_total{result=%q} = %v, want 1", tc.wantMetric, gotBatch)
			}
			wantRows := 0.0
			if tc.wantAck {
				wantRows = 1
			}
			gotRows := counterValue(t, a.registry, "hubsync_push_rows_total", map[string]string{"channel": "trading"})
			if gotRows != wantRows {
				t.Errorf("hubsync_push_rows_total = %v, want %v", gotRows, wantRows)
			}
		})
	}
}

func TestAgentPush_TransportErrorDoesNotFail(t *testing.T) {
	b := testBatch("trading", 0, 1)
	fc := newFakeCutter(&fakeBatch{batch: b, count: 1, rows: testRows(0, 1, 1)})
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		panic(http.ErrAbortHandler)
	})
	a, err := New(pushTestOptions(hub.URL(), fc))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	sent, err := a.PushChannel(context.Background(), "trading")
	if err == nil {
		t.Fatal("PushChannel error = nil, want transport error")
	}
	if sent != 0 {
		t.Errorf("sent = %d, want 0", sent)
	}
	if len(fc.acked()) != 0 || len(fc.failed()) != 0 {
		t.Errorf("acked=%v failed=%v, want neither", fc.acked(), fc.failed())
	}
	if got := counterValue(t, a.registry, "hubsync_push_batches_total", map[string]string{"channel": "trading", "result": "retry"}); got != 1 {
		t.Errorf("result retry metric = %v, want 1", got)
	}
}

func TestAgentPush_EmptyBatchAckedWithoutPost(t *testing.T) {
	b := testBatch("trading", 0, 1)
	fc := newFakeCutter(&fakeBatch{batch: b, count: 0})
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		t.Errorf("hub got request for empty batch")
		w.WriteHeader(http.StatusOK)
	})
	a, err := New(pushTestOptions(hub.URL(), fc))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	sent, err := a.PushChannel(context.Background(), "trading")
	if err != nil {
		t.Fatalf("PushChannel: %v", err)
	}
	if sent != 0 {
		t.Errorf("sent = %d, want 0", sent)
	}
	if len(hub.reqs()) != 0 {
		t.Errorf("hub requests = %d, want 0", len(hub.reqs()))
	}
	acked := fc.acked()
	if len(acked) != 1 || acked[0] != b.ID {
		t.Fatalf("acked = %v, want [%s]", acked, b.ID)
	}
	if len(fc.markSent()) != 0 {
		t.Errorf("MarkSent called for empty batch: %v", fc.markSent())
	}
	if len(fc.failed()) != 0 {
		t.Errorf("Fail called for empty batch: %v", fc.failed())
	}
	if got := counterValue(t, a.registry, "hubsync_push_batches_total", map[string]string{"channel": "trading", "result": "empty"}); got != 1 {
		t.Errorf("result empty metric = %v, want 1", got)
	}
	if got := counterValue(t, a.registry, "hubsync_push_rows_total", map[string]string{"channel": "trading"}); got != 0 {
		t.Errorf("rows metric = %v, want 0", got)
	}
}

func TestAgentPush_HeaderAndWireBody(t *testing.T) {
	b := testBatch("trading", 10, 12)
	b.RowCount = 99 // deliberately different from CountRows
	rows := testRows(10, 12, 2)
	// Adjust rows to lie in (10, 12] with ordered seq.
	rows[0].C, rows[0].Seq = 11, 5
	rows[1].C, rows[1].Seq = 12, 6
	fc := newFakeCutter(&fakeBatch{batch: b, count: 2, rows: rows})
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		w.WriteHeader(http.StatusOK)
	})
	a, err := New(pushTestOptions(hub.URL(), fc))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	a.meta = &fakeMeta{rows: &fakeRows{rows: [][2]string{{"schema_version", "12"}, {"config_version", "4"}}}}
	sent, err := a.PushChannel(context.Background(), "trading")
	if err != nil {
		t.Fatalf("PushChannel: %v", err)
	}
	if sent != 1 {
		t.Errorf("sent = %d, want 1", sent)
	}
	reqs := hub.reqs()
	if len(reqs) != 1 {
		t.Fatalf("requests = %d, want 1", len(reqs))
	}
	rec := reqs[0]
	if got := rec.Header.Get("Content-Encoding"); got != "zstd" {
		t.Errorf("Content-Encoding = %q, want zstd", got)
	}
	hdr, gotRows := decodePushBody(t, rec)
	if hdr.BatchID != b.ID {
		t.Errorf("header.batch_id = %s, want %s", hdr.BatchID, b.ID)
	}
	if hdr.Node != "store1" {
		t.Errorf("header.node = %q, want store1", hdr.Node)
	}
	if hdr.Channel != "trading" {
		t.Errorf("header.channel = %q", hdr.Channel)
	}
	if hdr.SchemaVersion != 12 {
		t.Errorf("header.schema_version = %d, want 12", hdr.SchemaVersion)
	}
	if hdr.FromNo != 10 || hdr.ToNo != 12 || hdr.TxnCount != 1 {
		t.Errorf("header range = from=%d to=%d txn=%d, want 10/12/1", hdr.FromNo, hdr.ToNo, hdr.TxnCount)
	}
	if hdr.RowCount != 2 {
		t.Errorf("header.row_count = %d, want CountRows value 2 (not batch.RowCount 99)", hdr.RowCount)
	}
	if len(gotRows) != 2 || gotRows[0].C != 11 || gotRows[1].C != 12 {
		t.Fatalf("rows = %+v, want c=11,12", gotRows)
	}
	if gotRows[0].Origin != "store1" || gotRows[0].T != "public.t_ord" || gotRows[0].Op != "I" {
		t.Errorf("row0 = %+v", gotRows[0])
	}
}

func TestAgentPush_CompressionPerOption(t *testing.T) {
	tests := []struct {
		name string
		opt  string
		want string
		bad  bool
	}{
		{name: "default zstd", opt: "", want: "zstd"},
		{name: "explicit zstd", opt: "zstd", want: "zstd"},
		{name: "gzip", opt: "gzip", want: "gzip"},
		{name: "invalid", opt: "br", bad: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := testBatch("trading", 0, 1)
			fc := newFakeCutter(&fakeBatch{batch: b, count: 1, rows: testRows(0, 1, 1)})
			hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
				w.WriteHeader(http.StatusOK)
			})
			opts := pushTestOptions(hub.URL(), fc)
			opts.Compression = tc.opt
			a, err := New(opts)
			if tc.bad {
				if err == nil {
					t.Fatal("New with bad compression = nil error")
				}
				if !errors.Is(err, wire.ErrUnsupportedEncoding) {
					t.Errorf("error %v does not match ErrUnsupportedEncoding", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if _, err := a.PushChannel(context.Background(), "trading"); err != nil {
				t.Fatalf("PushChannel: %v", err)
			}
			rec := hub.reqs()[0]
			if got := rec.Header.Get("Content-Encoding"); got != tc.want {
				t.Errorf("Content-Encoding = %q, want %q", got, tc.want)
			}
			// The decoder also proves the compressed stream is complete.
			if _, got := decodePushBody(t, rec); len(got) != 1 {
				t.Errorf("decoded rows = %d, want 1", len(got))
			}
		})
	}
}

func TestAgentPush_StreamErrorMidBodyIsTransportError(t *testing.T) {
	const rowCount = 200
	b := testBatch("trading", 0, rowCount)
	fc := newFakeCutter(&fakeBatch{
		batch:     b,
		count:     rowCount,
		rows:      largeRows(0, rowCount, rowCount, 4096),
		streamErr: errors.New("db connection lost"),
		partial:   100,
	})
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		if rec.BodyErr != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	opts := pushTestOptions(hub.URL(), fc)
	opts.Compression = "identity"
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	sent, err := a.PushChannel(context.Background(), "trading")
	if err == nil {
		t.Fatal("PushChannel error = nil, want error")
	}
	if sent != 0 {
		t.Errorf("sent = %d, want 0", sent)
	}
	if len(fc.acked()) != 0 || len(fc.failed()) != 0 {
		t.Errorf("acked=%v failed=%v, want neither", fc.acked(), fc.failed())
	}
	reqs := waitHubReqs(t, hub, 1)
	if len(reqs) != 1 {
		t.Fatalf("requests = %d, want 1 (PushChannel err: %v)", len(reqs), err)
	}
	if reqs[0].BodyErr == nil {
		t.Fatal("server saw a clean EOF; want a truncated-body transport error (D-018)")
	}
	if errors.Is(reqs[0].BodyErr, io.EOF) {
		t.Errorf("server body error is io.EOF; want ErrUnexpectedEOF-style (D-018)")
	}
	if !errors.Is(reqs[0].BodyErr, io.ErrUnexpectedEOF) {
		t.Errorf("server body error = %v, want io.ErrUnexpectedEOF (D-018)", reqs[0].BodyErr)
	}
}

func TestAgentPush_StreamCountMismatchAborts(t *testing.T) {
	const rowCount = 200
	b := testBatch("trading", 0, rowCount)
	n := 100
	fc := newFakeCutter(&fakeBatch{
		batch:       b,
		count:       rowCount,
		rows:        largeRows(0, rowCount, rowCount, 4096),
		returnCount: &n,
	})
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		if rec.BodyErr != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	opts := pushTestOptions(hub.URL(), fc)
	opts.Compression = "identity"
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = a.PushChannel(context.Background(), "trading")
	if err == nil {
		t.Fatal("PushChannel error = nil, want count mismatch error")
	}
	if len(fc.acked()) != 0 || len(fc.failed()) != 0 {
		t.Errorf("acked=%v failed=%v, want neither", fc.acked(), fc.failed())
	}
	reqs := waitHubReqs(t, hub, 1)
	if len(reqs) != 1 {
		t.Fatalf("requests = %d, want 1 (PushChannel err: %v)", len(reqs), err)
	}
	if reqs[0].BodyErr == nil {
		t.Fatal("server saw clean EOF; want aborted body on count mismatch")
	}
}

func TestAgentPush_SkipsChannelInBackoffUntilClockAdvances(t *testing.T) {
	fc := newFakeCutter(&fakeBatch{
		batch: testBatch("trading", 0, 1),
		count: 1,
		rows:  testRows(0, 1, 1),
	})
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		if n == 1 {
			wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "down"))
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	opts := pushTestOptions(hub.URL(), fc)
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	a.push.channels = staticChannels{"trading"}
	fcClock := opts.Clock.(*clock.Fake)

	if err := a.PushCycle(context.Background()); err == nil {
		t.Fatal("first PushCycle error = nil, want unavailable")
	} else if !errors.Is(err, wire.ErrUnavailable) {
		t.Errorf("first PushCycle error %v does not match ErrUnavailable", err)
	}
	if got := len(hub.reqs()); got != 1 {
		t.Fatalf("requests after first cycle = %d, want 1", got)
	}
	nextAfterFirst := fc.nextCount()

	if err := a.PushCycle(context.Background()); err != nil {
		t.Fatalf("second PushCycle error = %v, want nil (channel skipped)", err)
	}
	if got := len(hub.reqs()); got != 1 {
		t.Fatalf("requests while in backoff = %d, want 1", got)
	}
	if fc.nextCount() != nextAfterFirst {
		t.Errorf("Next called while channel in backoff")
	}

	fcClock.Advance(999 * time.Millisecond)
	if err := a.PushCycle(context.Background()); err != nil {
		t.Fatalf("third PushCycle error = %v", err)
	}
	if got := len(hub.reqs()); got != 1 {
		t.Errorf("requests before backoff expiry = %d, want 1", got)
	}

	fcClock.Advance(time.Millisecond)
	if err := a.PushCycle(context.Background()); err != nil {
		t.Fatalf("fourth PushCycle error = %v", err)
	}
	if got := len(hub.reqs()); got != 2 {
		t.Fatalf("requests after backoff expiry = %d, want 2", got)
	}
	if len(fc.acked()) != 1 {
		t.Errorf("acked = %v, want 1 batch", fc.acked())
	}
}

func TestAgentPushCycle_HonoursRetryAfter(t *testing.T) {
	cases := []struct {
		name       string
		retryAfter time.Duration
		rand       clock.Rand
		wantWait   time.Duration
	}{
		{
			// pushTestOptions uses maxRand, so +25% jitter applies.
			name:       "max_jitter_30s",
			retryAfter: 30 * time.Second,
			wantWait:   37*time.Second + 500*time.Millisecond,
		},
		{
			name:       "min_jitter_honours_lower_bound",
			retryAfter: 30 * time.Second,
			rand:       &zeroRand{},
			wantWait:   30 * time.Second,
		},
		{
			// Additive jitter is capped at 30s even when 25% of Retry-After is larger.
			name:       "jitter_capped_at_30s",
			retryAfter: 180 * time.Second,
			wantWait:   210 * time.Second,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fc := newFakeCutter(&fakeBatch{
				batch: testBatch("trading", 0, 1),
				count: 1,
				rows:  testRows(0, 1, 1),
			})
			hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
				if n == 1 {
					wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, tc.retryAfter, "busy"))
					return
				}
				w.WriteHeader(http.StatusOK)
			})
			opts := pushTestOptions(hub.URL(), fc)
			if tc.rand != nil {
				opts.Rand = tc.rand
			}
			a, err := New(opts)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			a.push.channels = staticChannels{"trading"}
			fcClock := opts.Clock.(*clock.Fake)

			if err := a.PushCycle(context.Background()); err == nil {
				t.Fatal("expected channel_busy error")
			}
			fcClock.Advance(tc.wantWait - time.Millisecond)
			if err := a.PushCycle(context.Background()); err != nil {
				t.Fatalf("PushCycle during retry_after: %v", err)
			}
			if got := len(hub.reqs()); got != 1 {
				t.Fatalf("requests at %v = %d, want 1", tc.wantWait-time.Millisecond, got)
			}
			fcClock.Advance(time.Millisecond)
			if err := a.PushCycle(context.Background()); err != nil {
				t.Fatalf("PushCycle after retry_after: %v", err)
			}
			if got := len(hub.reqs()); got != 2 {
				t.Fatalf("requests after retry_after = %d, want 2", got)
			}
		})
	}
}

func TestAgentPushCycle_MaxParallelChannels(t *testing.T) {
	const channelCount = 4
	batches := make([]*fakeBatch, 0, channelCount)
	channels := make([]string, 0, channelCount)
	for i := 0; i < channelCount; i++ {
		ch := fmt.Sprintf("c%d", i)
		channels = append(channels, ch)
		batches = append(batches, &fakeBatch{
			batch: testBatch(ch, 0, 1),
			count: 1,
			rows:  testRows(0, 1, 1),
		})
	}
	fc := newFakeCutter(batches...)
	var inFlight, maxFlight, arrived atomic.Int32
	release := make(chan struct{})
	var releaseOnce sync.Once
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		cur := inFlight.Add(1)
		for {
			max := maxFlight.Load()
			if cur <= max || maxFlight.CompareAndSwap(max, cur) {
				break
			}
		}
		if arrived.Add(1) >= 2 {
			releaseOnce.Do(func() { close(release) })
		}
		select {
		case <-release:
		case <-time.After(500 * time.Millisecond):
		}
		inFlight.Add(-1)
		w.WriteHeader(http.StatusOK)
	})
	opts := pushTestOptions(hub.URL(), fc)
	opts.MaxParallelChannels = 2
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	a.push.channels = staticChannels(channels)

	if err := a.PushCycle(context.Background()); err != nil {
		t.Fatalf("PushCycle: %v", err)
	}
	if got := maxFlight.Load(); got != 2 {
		t.Errorf("max concurrent POSTs = %d, want 2", got)
	}
	if got := len(fc.acked()); got != channelCount {
		t.Errorf("acked = %d, want %d", got, channelCount)
	}
}

func TestAgentPushCycle_OneFailingChannelDoesNotStopOthers(t *testing.T) {
	badBatch := &fakeBatch{batch: testBatch("bad", 0, 1), count: 1, rows: testRows(0, 1, 1)}
	goodBatch := &fakeBatch{batch: testBatch("good", 0, 1), count: 1, rows: testRows(0, 1, 1)}
	fc := newFakeCutter(badBatch, goodBatch)
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		if rec.Channel == "bad" {
			wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "down"))
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	opts := pushTestOptions(hub.URL(), fc)
	opts.MaxParallelChannels = 2
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	a.push.channels = staticChannels{"bad", "good"}

	err = a.PushCycle(context.Background())
	if err == nil {
		t.Fatal("PushCycle error = nil, want joined channel error")
	}
	if !errors.Is(err, wire.ErrUnavailable) {
		t.Errorf("error %v does not match ErrUnavailable", err)
	}
	acked := fc.acked()
	if len(acked) != 1 || acked[0] != goodBatch.batch.ID {
		t.Errorf("acked = %v, want [%s]", acked, goodBatch.batch.ID)
	}
	if got := len(hub.reqs()); got != 2 {
		t.Errorf("requests = %d, want 2", got)
	}
}

func TestAgentPushCycle_ChannelsInPriorityOrder(t *testing.T) {
	order := []string{"catalog", "trading", "stocktake"}
	batches := make([]*fakeBatch, 0, len(order))
	for _, ch := range order {
		batches = append(batches, &fakeBatch{
			batch: testBatch(ch, 0, 1),
			count: 1,
			rows:  testRows(0, 1, 1),
		})
	}
	fc := newFakeCutter(batches...)
	var mu sync.Mutex
	var gotOrder []string
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		mu.Lock()
		gotOrder = append(gotOrder, rec.Channel)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	opts := pushTestOptions(hub.URL(), fc)
	opts.MaxParallelChannels = 1
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	a.push.channels = staticChannels(order)
	if err := a.PushCycle(context.Background()); err != nil {
		t.Fatalf("PushCycle: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if fmt.Sprint(gotOrder) != fmt.Sprint(order) {
		t.Errorf("channel order = %v, want %v", gotOrder, order)
	}
}

func TestAgent_RunPushesAfterActiveHello(t *testing.T) {
	tests := []struct {
		name         string
		status       string
		wantPushReqs int
	}{
		{name: "active pushes", status: "active", wantPushReqs: 1},
		{name: "needs_load does not push", status: "needs_load", wantPushReqs: 0},
		{name: "loading does not push", status: "loading", wantPushReqs: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fc := newFakeCutter(&fakeBatch{
				batch: testBatch("trading", 0, 1),
				count: 1,
				rows:  testRows(0, 1, 1),
			})
			hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/hello" {
					writeHelloOK(w, 1, tc.status)
					return
				}
				w.WriteHeader(http.StatusOK)
			})
			opts := pushTestOptions(hub.URL(), fc)
			opts.PollInterval = 10 * time.Millisecond
			opts.Sleeper = clock.RealSleeper{}
			a, err := New(opts)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			a.push.channels = staticChannels{"trading"}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- a.Run(ctx) }()

			count := func(path string) int {
				n := 0
				for _, req := range hub.requests() {
					if req.Path == path {
						n++
					}
				}
				return n
			}
			waitForCondition(t, 2*time.Second, "hello request", func() bool {
				return count("/v1/hello") >= 1
			})
			if tc.wantPushReqs > 0 {
				waitForCondition(t, 2*time.Second, "push request after active hello", func() bool {
					return count("/v1/push") >= tc.wantPushReqs
				})
			}
			time.Sleep(50 * time.Millisecond)
			if got := count("/v1/push"); got != tc.wantPushReqs {
				t.Errorf("push requests = %d, want %d", got, tc.wantPushReqs)
			}

			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("Run: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("Run did not return after cancel")
			}
		})
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestAgentWorkers_SlowChannelDoesNotBlockOthers(t *testing.T) {
	bulkBatch := &fakeBatch{batch: testBatch("bulk", 0, 1), count: 1, rows: testRows(0, 1, 1)}
	fc := newFakeCutter(bulkBatch)

	bulkStarted := make(chan struct{})
	var bulkStartedOnce sync.Once
	bulkRelease := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(bulkRelease) }) }

	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		if rec.Path == "/v1/hello" {
			writeHelloOK(w, 1, "active")
			return
		}
		if rec.Channel == "bulk" {
			bulkStartedOnce.Do(func() { close(bulkStarted) })
			select {
			case <-bulkRelease:
			case <-r.Context().Done():
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	opts := pushTestOptions(hub.URL(), fc)
	opts.MaxParallelChannels = 2
	opts.PollInterval = 10 * time.Millisecond
	opts.Sleeper = clock.RealSleeper{}
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	a.push.channels = staticChannels{"bulk", "interactive"}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer release()
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()

	waitForCondition(t, 2*time.Second, "bulk POST to start", func() bool {
		select {
		case <-bulkStarted:
			return true
		default:
			return false
		}
	})

	interBatch := &fakeBatch{batch: testBatch("interactive", 0, 1), count: 1, rows: testRows(0, 1, 1)}
	fc.addBatch(interBatch)

	waitForCondition(t, 2*time.Second, "interactive batch pushed while bulk is in flight", func() bool {
		for _, req := range hub.reqs() {
			if req.Path == "/v1/push" && req.Channel == "interactive" {
				return true
			}
		}
		return false
	})
	waitForCondition(t, 2*time.Second, "interactive batch acked while bulk is in flight", func() bool {
		for _, id := range fc.acked() {
			if id == interBatch.batch.ID {
				return true
			}
		}
		return false
	})

	// Bulk must still be blocked: the interactive channel did not wait for it.
	for _, id := range fc.acked() {
		if id == bulkBatch.batch.ID {
			t.Fatal("bulk batch acked before release; test gate not held")
		}
	}

	release()
	waitForCondition(t, 2*time.Second, "bulk batch acked after release", func() bool {
		for _, id := range fc.acked() {
			if id == bulkBatch.batch.ID {
				return true
			}
		}
		return false
	})

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

func TestAgentWorkers_StopWhenNodeNotActive(t *testing.T) {
	baseline := runtime.NumGoroutine()
	var status atomic.Int32 // 0 = active, 1 = needs_load
	var hellos atomic.Int32
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		if rec.Path == "/v1/hello" {
			hellos.Add(1)
			if status.Load() == 1 {
				writeHelloOK(w, 1, "needs_load")
				return
			}
			writeHelloOK(w, 1, "active")
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	first := &fakeBatch{batch: testBatch("trading", 0, 1), count: 1, rows: testRows(0, 1, 1)}
	fc := newFakeCutter(first)
	opts := pushTestOptions(hub.URL(), fc)
	opts.PollInterval = 10 * time.Millisecond
	opts.Sleeper = clock.RealSleeper{}
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	a.push.channels = staticChannels{"trading"}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()

	waitForCondition(t, 2*time.Second, "initial batch pushed while active", func() bool {
		return fc.ackedHas(first.batch.ID)
	})

	// Flip the node status; the workers must stop and stop calling Next.
	before := hellos.Load()
	status.Store(1)
	waitForCondition(t, 2*time.Second, "hello with needs_load", func() bool {
		return hellos.Load() > before
	})
	// Let the hello handler finish stopWorkers, then confirm Next is quiet.
	last := fc.nextCount()
	deadline := time.Now().Add(time.Second)
	for {
		time.Sleep(30 * time.Millisecond)
		cur := fc.nextCount()
		if cur == last {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Next kept being called after needs_load (from %d to %d)", last, cur)
		}
		last = cur
	}

	// While inactive, data committed on the spoke is not pushed.
	blocked := &fakeBatch{batch: testBatch("trading", 1, 2), count: 1, rows: testRows(1, 2, 1)}
	fc.addBatch(blocked)
	time.Sleep(50 * time.Millisecond)
	if fc.ackedHas(blocked.batch.ID) {
		t.Fatal("batch was pushed while node status was needs_load")
	}

	// Back to active: workers must start again and push the waiting batch.
	status.Store(0)
	waitForCondition(t, 2*time.Second, "batch pushed after node became active again", func() bool {
		return fc.ackedHas(blocked.batch.ID)
	})

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
	a.client.CloseIdleConnections()

	// No goroutine leaks: worker goroutines must be gone after Run returns.
	deadline = time.Now().Add(2 * time.Second)
	for {
		got := runtime.NumGoroutine()
		if got <= baseline+2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutines after Run = %d, want <= %d (baseline %d)", got, baseline+2, baseline)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestAgentWorkers_ErrorBackoffPerChannel(t *testing.T) {
	badBatch := &fakeBatch{batch: testBatch("bad", 0, 1), count: 1, rows: testRows(0, 1, 1)}
	good1 := &fakeBatch{batch: testBatch("good", 0, 1), count: 1, rows: testRows(0, 1, 1)}
	fc := newFakeCutter(badBatch, good1)

	var badReqs atomic.Int32
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		if rec.Path == "/v1/hello" {
			writeHelloOK(w, 1, "active")
			return
		}
		if rec.Channel == "bad" {
			badReqs.Add(1)
			wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "down"))
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	// Real clock and sleeper so the per-channel backoff (~1s for attempt 0)
	// is not compressed by a fake clock while the other channel keeps moving.
	opts := pushTestOptions(hub.URL(), fc)
	opts.Clock = clock.Real{}
	opts.Sleeper = clock.RealSleeper{}
	opts.PollInterval = 10 * time.Millisecond
	opts.MaxParallelChannels = 2
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	a.push.channels = staticChannels{"bad", "good"}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()

	waitForCondition(t, 2*time.Second, "bad channel first attempt", func() bool {
		return badReqs.Load() >= 1
	})
	waitForCondition(t, 2*time.Second, "good first batch acked", func() bool {
		return fc.ackedHas(good1.batch.ID)
	})

	good2 := &fakeBatch{batch: testBatch("good", 1, 2), count: 1, rows: testRows(1, 2, 1)}
	fc.addBatch(good2)
	waitForCondition(t, 2*time.Second, "good second batch acked while bad is backed off", func() bool {
		return fc.ackedHas(good2.batch.ID)
	})
	// The bad channel must still be inside its per-channel backoff.
	time.Sleep(100 * time.Millisecond)
	if got := badReqs.Load(); got != 1 {
		t.Errorf("bad channel requests during backoff = %d, want 1", got)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

func TestAgentWorkers_NewChannelPickedUp(t *testing.T) {
	trading := &fakeBatch{batch: testBatch("trading", 0, 1), count: 1, rows: testRows(0, 1, 1)}
	catalog := &fakeBatch{batch: testBatch("catalog", 0, 1), count: 1, rows: testRows(0, 1, 1)}
	fc := newFakeCutter(trading, catalog)
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		if rec.Path == "/v1/hello" {
			writeHelloOK(w, 1, "active")
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	opts := pushTestOptions(hub.URL(), fc)
	opts.PollInterval = 10 * time.Millisecond
	opts.Sleeper = clock.RealSleeper{}
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	chans := &dynamicChannels{}
	chans.Set("trading")
	a.push.channels = chans

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()

	waitForCondition(t, 2*time.Second, "trading batch acked", func() bool {
		return fc.ackedHas(trading.batch.ID)
	})
	chans.Set("catalog", "trading")
	waitForCondition(t, 2*time.Second, "new catalog channel picked up", func() bool {
		return fc.ackedHas(catalog.batch.ID)
	})

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

func TestAgentWorkers_DisabledChannelStopped(t *testing.T) {
	catalog1 := &fakeBatch{batch: testBatch("catalog", 0, 1), count: 1, rows: testRows(0, 1, 1)}
	trading1 := &fakeBatch{batch: testBatch("trading", 0, 1), count: 1, rows: testRows(0, 1, 1)}
	fc := newFakeCutter(catalog1, trading1)
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		if rec.Path == "/v1/hello" {
			writeHelloOK(w, 1, "active")
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	opts := pushTestOptions(hub.URL(), fc)
	opts.PollInterval = 10 * time.Millisecond
	opts.Sleeper = clock.RealSleeper{}
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	chans := &dynamicChannels{}
	chans.Set("catalog", "trading")
	a.push.channels = chans

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()

	waitForCondition(t, 2*time.Second, "initial catalog and trading acked", func() bool {
		return fc.ackedHas(catalog1.batch.ID) && fc.ackedHas(trading1.batch.ID)
	})

	// Disable trading: the worker must stop polling it.
	chans.Set("catalog")
	last := fc.nextCallsFor("trading")
	deadline := time.Now().Add(time.Second)
	for {
		time.Sleep(30 * time.Millisecond)
		cur := fc.nextCallsFor("trading")
		if cur == last {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("trading Next kept being called after disable (%d -> %d)", last, cur)
		}
		last = cur
	}

	trading2 := &fakeBatch{batch: testBatch("trading", 1, 2), count: 1, rows: testRows(1, 2, 1)}
	fc.addBatch(trading2)
	catalog2 := &fakeBatch{batch: testBatch("catalog", 1, 2), count: 1, rows: testRows(1, 2, 1)}
	fc.addBatch(catalog2)
	waitForCondition(t, 2*time.Second, "catalog still pushes after trading disabled", func() bool {
		return fc.ackedHas(catalog2.batch.ID)
	})
	time.Sleep(60 * time.Millisecond)
	if fc.ackedHas(trading2.batch.ID) {
		t.Fatal("disabled trading channel was pushed")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

func TestAgentWorkers_MaxParallelChannels(t *testing.T) {
	const channelCount = 4
	batches := make([]*fakeBatch, 0, channelCount)
	channels := make([]string, 0, channelCount)
	for i := 0; i < channelCount; i++ {
		ch := fmt.Sprintf("c%d", i)
		channels = append(channels, ch)
		batches = append(batches, &fakeBatch{
			batch: testBatch(ch, 0, 1),
			count: 1,
			rows:  testRows(0, 1, 1),
		})
	}
	fc := newFakeCutter(batches...)
	var inFlight, maxFlight, arrived atomic.Int32
	release := make(chan struct{})
	var releaseOnce sync.Once
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		if rec.Path == "/v1/hello" {
			writeHelloOK(w, 1, "active")
			return
		}
		cur := inFlight.Add(1)
		for {
			max := maxFlight.Load()
			if cur <= max || maxFlight.CompareAndSwap(max, cur) {
				break
			}
		}
		if arrived.Add(1) >= 2 {
			releaseOnce.Do(func() { close(release) })
		}
		select {
		case <-release:
		case <-time.After(500 * time.Millisecond):
		}
		inFlight.Add(-1)
		w.WriteHeader(http.StatusOK)
	})
	opts := pushTestOptions(hub.URL(), fc)
	opts.MaxParallelChannels = 2
	opts.PollInterval = 10 * time.Millisecond
	opts.Sleeper = clock.RealSleeper{}
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	a.push.channels = staticChannels(channels)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()

	waitForCondition(t, 3*time.Second, "all channel batches acked", func() bool {
		return len(fc.acked()) == channelCount
	})
	if got := maxFlight.Load(); got > 2 {
		t.Errorf("max concurrent POSTs = %d, want <= 2", got)
	} else if got != 2 {
		t.Errorf("max concurrent POSTs = %d, want 2", got)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

func TestAgentPush_BlockedBatchNotSent(t *testing.T) {
	b := testBatch("trading", 0, 1)
	b.Status = "failed"
	b.Attempts = 11
	fc := newFakeCutter(&fakeBatch{batch: b, count: 1, rows: testRows(0, 1, 1)})
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		t.Errorf("unexpected push request for blocked batch")
	})
	a, err := New(pushTestOptions(hub.URL(), fc))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := a.PushChannel(context.Background(), "trading"); !errors.Is(err, outbox.ErrBatchBlocked) {
		t.Fatalf("PushChannel err = %v, want ErrBatchBlocked", err)
	}
	if len(hub.reqs()) != 0 {
		t.Errorf("hub requests = %d, want 0", len(hub.reqs()))
	}
	if got := fc.markSent(); len(got) != 0 {
		t.Errorf("MarkSent called for blocked batch: %v", got)
	}
	if got := fc.failed(); len(got) != 0 {
		t.Errorf("Fail called for already blocked batch: %v", got)
	}
}

func TestAgentPush_NextError(t *testing.T) {
	fc := newFakeCutter()
	fc.nextErr = errors.New("db gone")
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		t.Errorf("unexpected push request")
	})
	a, err := New(pushTestOptions(hub.URL(), fc))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := a.PushChannel(context.Background(), "trading"); err == nil {
		t.Fatal("PushChannel error = nil, want Next error")
	}
	if len(hub.reqs()) != 0 {
		t.Errorf("hub requests = %d, want 0", len(hub.reqs()))
	}
}

func TestAgentPush_MarkSentErrorStopsBeforePost(t *testing.T) {
	b := testBatch("trading", 0, 1)
	fc := newFakeCutter(&fakeBatch{batch: b, count: 1, rows: testRows(0, 1, 1)})
	fc.markSentErr = errors.New("db gone")
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		t.Errorf("unexpected push request")
	})
	a, err := New(pushTestOptions(hub.URL(), fc))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := a.PushChannel(context.Background(), "trading"); err == nil {
		t.Fatal("PushChannel error = nil, want MarkSent error")
	}
	if len(hub.reqs()) != 0 {
		t.Errorf("hub requests = %d, want 0", len(hub.reqs()))
	}
	if len(fc.acked()) != 0 || len(fc.failed()) != 0 {
		t.Errorf("acked=%v failed=%v, want neither", fc.acked(), fc.failed())
	}
}

func TestAgentPush_LoggerHasNoRowContents(t *testing.T) {
	var buf bytes.Buffer
	b := testBatch("trading", 0, 1)
	fc := newFakeCutter(&fakeBatch{batch: b, count: 1, rows: testRows(0, 1, 1)})
	hub := newPushHub(t, func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
		wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "down"))
	})
	opts := pushTestOptions(hub.URL(), fc)
	opts.Logger = slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	opts.Registry = prometheus.NewRegistry()
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, _ = a.PushChannel(context.Background(), "trading")
	logs := buf.String()
	if logs == "" {
		t.Fatal("expected logs")
	}
	for _, want := range []string{`"node_id":"store1"`, `"peer":"hub"`, `"batch_id":"` + b.ID.String() + `"`, `"channel":"trading"`} {
		if !bytes.Contains([]byte(logs), []byte(want)) {
			t.Errorf("logs missing %s: %s", want, logs)
		}
	}
	if bytes.Contains([]byte(logs), []byte(`"v1"`)) || bytes.Contains([]byte(logs), []byte(`public.t_ord`)) {
		t.Errorf("row contents leaked into logs: %s", logs)
	}
}
