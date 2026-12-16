package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/wire"
)

type pullEvents struct {
	mu   sync.Mutex
	list []string
}

func (e *pullEvents) add(s string) {
	if e == nil {
		return
	}
	e.mu.Lock()
	e.list = append(e.list, s)
	e.mu.Unlock()
}

func (e *pullEvents) snapshot() []string {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.list...)
}

type pullAckAttempt struct {
	BatchID string `json:"batch_id"`
	Result  string `json:"result"`
}

type pullTestBatch struct {
	hdr  wire.Header
	rows []wire.Row
	body []byte
}

type pullTestHub struct {
	srv *pushHub

	enc wire.Encoding

	mu           sync.Mutex
	helloStatus  string
	helloCount   int
	pushCalls    int
	pullCalls    int
	ackCalls     int
	queues       map[string][]*pullTestBatch
	open         map[string]*pullTestBatch
	byID         map[uuid.UUID]string
	ackAttempts  []pullAckAttempt
	acked        []pullAckAttempt
	ackFailFirst int
	override     func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) bool
	events       *pullEvents
}

func newPullTestHub(t *testing.T, enc wire.Encoding) *pullTestHub {
	t.Helper()
	if enc == "" {
		enc = wire.EncZstd
	}
	h := &pullTestHub{
		enc:         enc,
		helloStatus: "active",
		queues:      make(map[string][]*pullTestBatch),
		open:        make(map[string]*pullTestBatch),
		byID:        make(map[uuid.UUID]string),
	}
	h.srv = newPushHub(t, h.handle)
	return h
}

func (h *pullTestHub) URL() string { return h.srv.URL() }

func encodeAgentPullBody(b *pullTestBatch, enc wire.Encoding) ([]byte, error) {
	var buf bytes.Buffer
	cw, err := wire.NewCompressWriter(&buf, enc)
	if err != nil {
		return nil, err
	}
	encr := wire.NewEncoder(cw)
	h := b.hdr
	if err := encr.WriteHeader(&h); err != nil {
		return nil, err
	}
	for i := range b.rows {
		if err := encr.WriteRow(&b.rows[i]); err != nil {
			return nil, err
		}
	}
	if err := encr.Flush(); err != nil {
		return nil, err
	}
	if err := cw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (h *pullTestHub) addBatch(t *testing.T, hdr wire.Header, rows []wire.Row) *pullTestBatch {
	t.Helper()
	b := &pullTestBatch{hdr: hdr, rows: rows}
	body, err := encodeAgentPullBody(b, h.enc)
	if err != nil {
		t.Fatalf("encode pull body: %v", err)
	}
	b.body = body
	h.mu.Lock()
	h.byID[hdr.BatchID] = hdr.Channel
	h.queues[hdr.Channel] = append(h.queues[hdr.Channel], b)
	h.mu.Unlock()
	return b
}

func (h *pullTestHub) handle(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) {
	h.events.add(rec.Path)
	switch rec.Path {
	case "/v1/hello":
		h.mu.Lock()
		h.helloCount++
		status := h.helloStatus
		h.mu.Unlock()
		writeHelloOK(w, 1, status)
	case "/v1/push":
		h.mu.Lock()
		h.pushCalls++
		h.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	case "/v1/pull":
		h.mu.Lock()
		h.pullCalls++
		override := h.override
		h.mu.Unlock()
		if override != nil && override(n, w, r, rec) {
			return
		}
		h.mu.Lock()
		ch := rec.Channel
		b := h.open[ch]
		if b == nil {
			q := h.queues[ch]
			if len(q) > 0 {
				b = q[0]
				h.queues[ch] = q[1:]
				h.open[ch] = b
			}
		}
		enc := h.enc
		h.mu.Unlock()
		if b == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Content-Encoding", string(enc))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(b.body)
	case "/v1/ack":
		h.mu.Lock()
		h.ackCalls++
		fail := h.ackFailFirst > 0
		if fail {
			h.ackFailFirst--
		}
		h.mu.Unlock()
		var attempt pullAckAttempt
		if err := json.Unmarshal(rec.Body, &attempt); err != nil {
			wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "bad ack"))
			return
		}
		h.mu.Lock()
		h.ackAttempts = append(h.ackAttempts, attempt)
		if fail {
			h.mu.Unlock()
			wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "ack lost"))
			return
		}
		if ch, ok := h.byID[uuid.MustParse(attempt.BatchID)]; ok {
			if open := h.open[ch]; open != nil && open.hdr.BatchID.String() == attempt.BatchID {
				delete(h.open, ch)
			}
		}
		h.acked = append(h.acked, attempt)
		h.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"result":"ok"}`)
	}
}

func (h *pullTestHub) attempts() []pullAckAttempt {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]pullAckAttempt(nil), h.ackAttempts...)
}

func (h *pullTestHub) ackedAttempts() []pullAckAttempt {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]pullAckAttempt(nil), h.acked...)
}

func (h *pullTestHub) counts() (pull, ack, push int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.pullCalls, h.ackCalls, h.pushCalls
}

func (h *pullTestHub) setHelloStatus(s string) {
	h.mu.Lock()
	h.helloStatus = s
	h.mu.Unlock()
}

func (h *pullTestHub) helloCalls() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.helloCount
}

type fakePullApplier struct {
	mu        sync.Mutex
	seen      map[uuid.UUID]bool
	calls     int
	peer      string
	rowsRead  int
	decodeErr error
	err       error
	result    apply.Result
	events    *pullEvents
	hook      func(ctx context.Context, peer string, dec *wire.Decoder) (apply.Result, error)
}

func newFakePullApplier(events *pullEvents) *fakePullApplier {
	return &fakePullApplier{seen: make(map[uuid.UUID]bool), events: events}
}

func (f *fakePullApplier) Apply(ctx context.Context, peer string, dec *wire.Decoder) (apply.Result, error) {
	f.events.add("apply")
	f.mu.Lock()
	f.calls++
	hook := f.hook
	f.mu.Unlock()
	if hook != nil {
		return hook(ctx, peer, dec)
	}
	h, err := dec.Header()
	if err != nil {
		f.mu.Lock()
		f.decodeErr = err
		f.mu.Unlock()
		return "", err
	}
	n := 0
	for {
		_, err := dec.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			f.mu.Lock()
			f.decodeErr = err
			f.mu.Unlock()
			return "", err
		}
		n++
	}
	f.mu.Lock()
	f.peer = peer
	f.rowsRead = n
	configuredErr := f.err
	forced := f.result
	var res apply.Result
	if configuredErr == nil {
		if forced != "" {
			res = forced
		} else if f.seen[h.BatchID] {
			res = apply.Duplicate
		} else {
			f.seen[h.BatchID] = true
			res = apply.Applied
		}
	}
	f.mu.Unlock()
	if configuredErr != nil {
		return "", configuredErr
	}
	return res, nil
}

func (f *fakePullApplier) stats() (calls, rows int, peer string, decodeErr error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls, f.rowsRead, f.peer, f.decodeErr
}

func (f *fakePullApplier) setErr(err error) {
	f.mu.Lock()
	f.err = err
	f.mu.Unlock()
}

func (f *fakePullApplier) setResult(r apply.Result) {
	f.mu.Lock()
	f.result = r
	f.mu.Unlock()
}

func (f *fakePullApplier) seenCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.seen)
}

func newPullUnitAgent(t *testing.T, hubURL string, ap BatchApplier) *Agent {
	t.Helper()
	opts := testOptions(hubURL)
	opts.Applier = ap
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a
}

func pullHeader(channel string, from, to int64) wire.Header {
	return wire.Header{
		BatchID:       uuid.New(),
		Node:          "hub",
		Channel:       channel,
		SchemaVersion: 1,
		FromNo:        from,
		ToNo:          to,
		TxnCount:      1,
		RowCount:      1,
	}
}

func pullRowsFor(from, to int64) []wire.Row {
	return []wire.Row{{
		C:      to,
		Seq:    1,
		Origin: "hub",
		T:      "public.product",
		Op:     "I",
		PK:     json.RawMessage(`{"id":1}`),
		Row:    json.RawMessage(fmt.Sprintf(`{"id":1,"name":"from-%d"}`, from)),
	}}
}

func TestAgentPull_ApplyThenAckOrder(t *testing.T) {
	events := &pullEvents{}
	hub := newPullTestHub(t, wire.EncZstd)
	hub.events = events
	hdr := pullHeader("trading", 0, 1)
	hub.addBatch(t, hdr, pullRowsFor(0, 1))
	ap := newFakePullApplier(events)
	a := newPullUnitAgent(t, hub.URL(), ap)

	applied, err := a.PullChannel(context.Background(), "trading")
	if err != nil {
		t.Fatalf("PullChannel: %v", err)
	}
	if applied != 1 {
		t.Errorf("applied = %d, want 1", applied)
	}
	ev := events.snapshot()
	if len(ev) < 3 || ev[0] != "/v1/pull" || ev[1] != "apply" || ev[2] != "/v1/ack" {
		t.Fatalf("event order = %v, want pull, apply, ack first", ev)
	}

	reqs := hub.srv.reqs()
	var pullReq pushRecord
	var ackReq pushRecord
	for _, r := range reqs {
		switch r.Path {
		case "/v1/pull":
			if pullReq.Path == "" {
				pullReq = r
			}
		case "/v1/ack":
			if ackReq.Path == "" {
				ackReq = r
			}
		}
	}
	if pullReq.Path != "/v1/pull" || pullReq.Method != http.MethodGet {
		t.Fatalf("pull request = %s %s, want GET /v1/pull", pullReq.Method, pullReq.Path)
	}
	if pullReq.Channel != "trading" {
		t.Errorf("pull channel = %q, want trading", pullReq.Channel)
	}
	if got := pullReq.Header.Get("Accept-Encoding"); got != "zstd, gzip" {
		t.Errorf("Accept-Encoding = %q, want 'zstd, gzip'", got)
	}
	if got := pullReq.Header.Get("Authorization"); got != "Bearer "+testToken {
		t.Errorf("Authorization = %q", got)
	}
	if got := pullReq.Header.Get("X-Node-Id"); got != "store1" {
		t.Errorf("X-Node-Id = %q", got)
	}
	if ackReq.Path != "/v1/ack" || ackReq.Method != http.MethodPost {
		t.Fatalf("ack request = %s %s, want POST /v1/ack", ackReq.Method, ackReq.Path)
	}
	if ct := ackReq.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("ack Content-Type = %q", ct)
	}
	attempts := hub.attempts()
	if len(attempts) != 1 {
		t.Fatalf("ack attempts = %d, want 1: %+v", len(attempts), attempts)
	}
	if attempts[0].BatchID != hdr.BatchID.String() {
		t.Errorf("ack batch_id = %q, want %q", attempts[0].BatchID, hdr.BatchID)
	}
	if attempts[0].Result != "applied" {
		t.Errorf("ack result = %q, want applied", attempts[0].Result)
	}
	calls, rows, peer, decodeErr := ap.stats()
	if calls != 1 || rows != 1 || peer != "hub" || decodeErr != nil {
		t.Fatalf("applier stats = calls=%d rows=%d peer=%q decodeErr=%v", calls, rows, peer, decodeErr)
	}
	pulls, _, _ := hub.counts()
	if pulls != 2 {
		t.Errorf("pull requests = %d, want 2 (batch then 204)", pulls)
	}
	_ = a
}

func TestAgentPull_DuplicateResultAcksDuplicate(t *testing.T) {
	hub := newPullTestHub(t, wire.EncZstd)
	hdr := pullHeader("trading", 0, 1)
	hub.addBatch(t, hdr, pullRowsFor(0, 1))
	ap := newFakePullApplier(nil)
	ap.setResult(apply.Duplicate)
	a := newPullUnitAgent(t, hub.URL(), ap)
	applied, err := a.PullChannel(context.Background(), "trading")
	if err != nil {
		t.Fatalf("PullChannel: %v", err)
	}
	if applied != 1 {
		t.Errorf("applied = %d, want 1", applied)
	}
	attempts := hub.attempts()
	if len(attempts) != 1 || attempts[0].Result != "duplicate" {
		t.Fatalf("ack attempts = %+v, want one duplicate", attempts)
	}
	if got := counterValue(t, a.registry, "hubsync_pull_batches_total",
		map[string]string{"channel": "trading", "result": "duplicate"}); got != 1 {
		t.Errorf("duplicate metric = %v, want 1", got)
	}
}

func TestAgentPull_AckFailureThenRepullDuplicates(t *testing.T) {
	hub := newPullTestHub(t, wire.EncZstd)
	hdr := pullHeader("trading", 0, 1)
	hub.addBatch(t, hdr, pullRowsFor(0, 1))
	hub.mu.Lock()
	hub.ackFailFirst = 1
	hub.mu.Unlock()
	ap := newFakePullApplier(nil)
	a := newPullUnitAgent(t, hub.URL(), ap)

	applied, err := a.PullChannel(context.Background(), "trading")
	if err == nil {
		t.Fatal("first PullChannel error = nil, want ack failure")
	}
	if !errors.Is(err, wire.ErrUnavailable) {
		t.Errorf("first error = %v, want ErrUnavailable", err)
	}
	if applied != 0 {
		t.Errorf("first applied = %d, want 0", applied)
	}
	if got := len(hub.ackedAttempts()); got != 0 {
		t.Fatalf("acked on hub after lost ack = %d, want 0", got)
	}

	applied, err = a.PullChannel(context.Background(), "trading")
	if err != nil {
		t.Fatalf("second PullChannel: %v", err)
	}
	if applied != 1 {
		t.Errorf("second applied = %d, want 1", applied)
	}
	attempts := hub.attempts()
	if len(attempts) != 2 {
		t.Fatalf("ack attempts = %d, want 2: %+v", len(attempts), attempts)
	}
	if attempts[0].BatchID != hdr.BatchID.String() || attempts[1].BatchID != hdr.BatchID.String() {
		t.Errorf("ack batch ids = %q,%q, want same %q", attempts[0].BatchID, attempts[1].BatchID, hdr.BatchID)
	}
	if attempts[0].Result != "applied" || attempts[1].Result != "duplicate" {
		t.Errorf("ack results = %q,%q, want applied,duplicate", attempts[0].Result, attempts[1].Result)
	}
	acked := hub.ackedAttempts()
	if len(acked) != 1 || acked[0].Result != "duplicate" {
		t.Fatalf("acked = %+v, want one duplicate", acked)
	}
	calls, _, _, _ := ap.stats()
	if calls != 2 {
		t.Errorf("applier calls = %d, want 2 (duplicate on re-pull)", calls)
	}
	if got := counterValue(t, a.registry, "hubsync_pull_batches_total",
		map[string]string{"channel": "trading", "result": "duplicate"}); got != 1 {
		t.Errorf("duplicate metric = %v, want 1", got)
	}
}

func TestAgentPull_SchemaMismatchHoldsWithoutAck(t *testing.T) {
	t.Run("apply error", func(t *testing.T) {
		hub := newPullTestHub(t, wire.EncZstd)
		hub.addBatch(t, pullHeader("trading", 0, 1), pullRowsFor(0, 1))
		ap := newFakePullApplier(nil)
		ap.setErr(fmt.Errorf("%w: unknown column", wire.ErrSchemaMismatch))
		a := newPullUnitAgent(t, hub.URL(), ap)
		applied, err := a.PullChannel(context.Background(), "trading")
		if err == nil || !errors.Is(err, wire.ErrSchemaMismatch) {
			t.Fatalf("PullChannel err = %v, want ErrSchemaMismatch", err)
		}
		if applied != 0 {
			t.Errorf("applied = %d, want 0", applied)
		}
		if got := len(hub.attempts()); got != 0 {
			t.Fatalf("acked after schema mismatch: %+v", hub.attempts())
		}
	})

	t.Run("hub response retry_after preserved", func(t *testing.T) {
		hub := newPullTestHub(t, wire.EncZstd)
		hub.override = func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) bool {
			wire.WriteError(w, wire.Errorf(wire.ErrSchemaMismatch, 30*time.Second, "schema"))
			return true
		}
		ap := newFakePullApplier(nil)
		a := newPullUnitAgent(t, hub.URL(), ap)
		_, err := a.PullChannel(context.Background(), "trading")
		if err == nil || !errors.Is(err, wire.ErrSchemaMismatch) {
			t.Fatalf("PullChannel err = %v, want ErrSchemaMismatch", err)
		}
		var we *wire.Error
		if !errors.As(err, &we) || we.RetryAfter != 30*time.Second {
			t.Fatalf("error retry_after = %v, want 30s (err=%v)", we, err)
		}
		calls, _, _, _ := ap.stats()
		if calls != 0 {
			t.Errorf("applier calls = %d, want 0", calls)
		}
	})
}

func TestAgentPull_HubResponseCodesMapLikePush(t *testing.T) {
	cases := []struct {
		name       string
		kind       error
		retryAfter time.Duration
		want       error
	}{
		{name: "401 unauthorized", kind: wire.ErrUnauthorized, want: wire.ErrUnauthorized},
		{name: "403 node_blocked", kind: wire.ErrNodeBlocked, want: wire.ErrNodeBlocked},
		{name: "409 schema_mismatch", kind: wire.ErrSchemaMismatch, retryAfter: 7 * time.Second, want: wire.ErrSchemaMismatch},
		{name: "409 reload_required", kind: wire.ErrReloadRequired, want: wire.ErrReloadRequired},
		{name: "429 channel_busy", kind: wire.ErrChannelBusy, retryAfter: 12 * time.Second, want: wire.ErrChannelBusy},
		{name: "503 unavailable", kind: wire.ErrUnavailable, want: wire.ErrUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hub := newPullTestHub(t, wire.EncZstd)
			hub.override = func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) bool {
				wire.WriteError(w, wire.Errorf(tc.kind, tc.retryAfter, "test"))
				return true
			}
			ap := newFakePullApplier(nil)
			a := newPullUnitAgent(t, hub.URL(), ap)
			applied, err := a.PullChannel(context.Background(), "trading")
			if err == nil {
				t.Fatal("PullChannel error = nil")
			}
			if !errors.Is(err, tc.want) {
				t.Errorf("error %v does not match %v", err, tc.want)
			}
			if applied != 0 {
				t.Errorf("applied = %d, want 0", applied)
			}
			var we *wire.Error
			if !errors.As(err, &we) {
				t.Errorf("error %v has no *wire.Error", err)
			} else if we.RetryAfter != tc.retryAfter {
				t.Errorf("RetryAfter = %v, want %v", we.RetryAfter, tc.retryAfter)
			}
			if got := len(hub.attempts()); got != 0 {
				t.Errorf("ack attempts = %d, want 0", got)
			}
		})
	}
}

func TestAgentPull_TransportCutMidBodyNoAckNoPartialApply(t *testing.T) {
	hub := newPullTestHub(t, wire.EncIdentity)
	hdr := pullHeader("trading", 0, 1)
	var full bytes.Buffer
	encr := wire.NewEncoder(&full)
	if err := encr.WriteHeader(&hdr); err != nil {
		t.Fatalf("WriteHeader: %v", err)
	}
	row := pullRowsFor(0, 1)[0]
	if err := encr.WriteRow(&row); err != nil {
		t.Fatalf("WriteRow: %v", err)
	}
	if err := encr.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	headerEnd := bytes.IndexByte(full.Bytes(), '\n') + 1
	prefix := full.Bytes()[:headerEnd+10]

	hub.override = func(n int, w http.ResponseWriter, r *http.Request, rec pushRecord) bool {
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Content-Encoding", "identity")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(prefix)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		panic(http.ErrAbortHandler)
	}
	ap := newFakePullApplier(nil)
	a := newPullUnitAgent(t, hub.URL(), ap)
	applied, err := a.PullChannel(context.Background(), "trading")
	if err == nil {
		t.Fatal("PullChannel error = nil, want transport/decode error")
	}
	if applied != 0 {
		t.Errorf("applied = %d, want 0", applied)
	}
	calls, rows, _, decodeErr := ap.stats()
	if calls != 1 {
		t.Fatalf("applier calls = %d, want 1", calls)
	}
	if decodeErr == nil {
		t.Fatal("applier saw no decode error on a cut body")
	}
	if !errors.Is(decodeErr, wire.ErrUnavailable) {
		t.Errorf("decode error = %v, want ErrUnavailable wrapper", decodeErr)
	}
	if rows != 0 {
		t.Errorf("rows read before cut = %d, want 0", rows)
	}
	if n := ap.seenCount(); n != 0 {
		t.Errorf("partial apply recorded %d batch(es), want 0", n)
	}
	if got := len(hub.attempts()); got != 0 {
		t.Fatalf("ack attempts after cut = %d, want 0", got)
	}
}

func TestAgentPull_ResponseEncodingDecoded(t *testing.T) {
	for _, enc := range []wire.Encoding{wire.EncZstd, wire.EncGzip, wire.EncIdentity} {
		t.Run(string(enc), func(t *testing.T) {
			hub := newPullTestHub(t, enc)
			hdr := pullHeader("catalog", 0, 1)
			hub.addBatch(t, hdr, pullRowsFor(0, 1))
			ap := newFakePullApplier(nil)
			a := newPullUnitAgent(t, hub.URL(), ap)
			applied, err := a.PullChannel(context.Background(), "catalog")
			if err != nil {
				t.Fatalf("PullChannel: %v", err)
			}
			if applied != 1 {
				t.Errorf("applied = %d, want 1", applied)
			}
			if attempts := hub.attempts(); len(attempts) != 1 || attempts[0].Result != "applied" {
				t.Fatalf("ack attempts = %+v, want one applied", attempts)
			}
			reqs := hub.srv.reqs()
			for _, r := range reqs {
				if r.Path == "/v1/pull" {
					if got := r.Header.Get("Accept-Encoding"); got != "zstd, gzip" {
						t.Errorf("Accept-Encoding = %q, want 'zstd, gzip'", got)
					}
					break
				}
			}
		})
	}
}

func TestAgentPull_Metrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	hub := newPullTestHub(t, wire.EncZstd)
	hub.addBatch(t, pullHeader("trading", 0, 1), pullRowsFor(0, 1))
	ap := newFakePullApplier(nil)
	opts := testOptions(hub.URL())
	opts.Applier = ap
	opts.Registry = reg
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := a.PullChannel(context.Background(), "trading"); err != nil {
		t.Fatalf("applied PullChannel: %v", err)
	}

	hub2 := newPullTestHub(t, wire.EncZstd)
	hub2.addBatch(t, pullHeader("trading", 0, 1), pullRowsFor(0, 1))
	ap2 := newFakePullApplier(nil)
	ap2.setResult(apply.Duplicate)
	opts2 := testOptions(hub2.URL())
	opts2.Applier = ap2
	opts2.Registry = reg
	a2, err := New(opts2)
	if err != nil {
		t.Fatalf("New a2: %v", err)
	}
	if _, err := a2.PullChannel(context.Background(), "trading"); err != nil {
		t.Fatalf("duplicate PullChannel: %v", err)
	}
	gotApplied := counterValue(t, reg, "hubsync_pull_batches_total",
		map[string]string{"channel": "trading", "result": "applied"})
	if gotApplied != 1 {
		t.Errorf("applied metric = %v, want 1", gotApplied)
	}
	gotDup := counterValue(t, reg, "hubsync_pull_batches_total",
		map[string]string{"channel": "trading", "result": "duplicate"})
	if gotDup != 1 {
		t.Errorf("duplicate metric = %v, want 1", gotDup)
	}
}

func TestAgentPull_WorkerRunsAfterPushAndStopsWhenInactive(t *testing.T) {
	hub := newPullTestHub(t, wire.EncZstd)
	hub.addBatch(t, pullHeader("trading", 0, 1), pullRowsFor(0, 1))
	ap := newFakePullApplier(nil)

	// One spoke batch to push, so the worker exercises push then pull.
	pushBatch := &fakeBatch{
		batch: testBatch("trading", 0, 1),
		count: 1,
		rows:  testRows(0, 1, 1),
	}
	fc := newFakeCutter(pushBatch)
	opts := pushTestOptions(hub.URL(), fc)
	opts.Applier = ap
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

	waitForCondition(t, 3*time.Second, "pushed batch locally acked", func() bool {
		return fc.ackedHas(pushBatch.batch.ID)
	})
	waitForCondition(t, 3*time.Second, "pulled batch applied and acked", func() bool {
		return len(hub.ackedAttempts()) >= 1
	})
	_, _, pushCalls := hub.counts()
	if pushCalls < 1 {
		t.Errorf("push requests = %d, want >= 1", pushCalls)
	}

	// Make the node inactive: workers must stop pulling too.
	hellosBefore := hub.helloCalls()
	hub.setHelloStatus("needs_load")
	waitForCondition(t, 2*time.Second, "hello after status change", func() bool {
		return hub.helloCalls() > hellosBefore
	})
	// Wait for stopWorkers to settle, then assert pull count stays flat.
	time.Sleep(80 * time.Millisecond)
	lastPulls, _, _ := hub.counts()
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
		cur, _, _ := hub.counts()
		if cur != lastPulls {
			t.Fatalf("pull requests kept increasing after needs_load (%d -> %d)", lastPulls, cur)
		}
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
