package hub

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
	"hubsync/internal/load"
	"hubsync/internal/nodestate"
	"hubsync/internal/wire"
)

type hubFakeReleaser struct{ calls int }

func (f *hubFakeReleaser) Release(context.Context) { f.calls++ }

func newLoadUnitServer(t *testing.T) (*Server, *load.Session) {
	t.Helper()
	const token = "load-unit-token-0123456789abcdef"
	clk := &clock.Fake{T: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	s, err := New(Options{
		NodeID:    "hub",
		Pool:      &pgxpool.Pool{},
		Clock:     clk,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		Registry:  prometheus.NewRegistry(),
		NewLoadID: func() (string, error) { return "load-1", nil },
	})
	if err != nil {
		t.Fatalf("hub.New: %v", err)
	}
	s.lookup = fakeLookup{nodes: map[string]fakeNode{
		"store1": {hash: HashToken(token), status: "loading"},
	}}
	s.handler = s.buildHandler()
	sess, err := s.loads.Begin(context.Background(), load.BeginSpec{
		NodeID:   "store1",
		Snapshot: "00000003-0000000A-1",
		Channels: map[string]int64{"catalog": 42},
		Tables:   map[string]string{"public.product": ""},
	}, &hubFakeReleaser{})
	if err != nil {
		t.Fatalf("registry Begin: %v", err)
	}
	return s, sess
}

func doLoadGet(t *testing.T, h http.Handler, path, token, loadID string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", "store1")
	if loadID != "" {
		req.Header.Set("X-Load-Id", loadID)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestTLOAD_UnknownTableReturns404(t *testing.T) {
	const token = "load-unit-token-0123456789abcdef"
	s, sess := newLoadUnitServer(t)
	rec := doLoadGet(t, s.Handler(), "/v1/load/public.price?snapshot="+url.QueryEscape(sess.Snapshot), token, sess.ID)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404: %s", rec.Code, rec.Body.String())
	}
	var envl wire.Envelope
	if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	if envl.Error.Code != "not_found" {
		t.Errorf("code = %q, want not_found", envl.Error.Code)
	}
}

func TestTLOAD_SnapshotIDValidationRejectsQuotes(t *testing.T) {
	const token = "load-unit-token-0123456789abcdef"
	cases := []struct {
		name     string
		snapshot string
		loadID   string
		want     int
	}{
		{"quote injection", "00000003-0000000A-1' OR '1'='1", "load-1", http.StatusBadRequest},
		{"semicolon injection", "00000003-0000000A-1'; DROP TABLE x; --", "load-1", http.StatusBadRequest},
		{"missing snapshot", "", "load-1", http.StatusBadRequest},
		{"missing load id header", "00000003-0000000A-1", "", http.StatusBadRequest},
		{"mismatched snapshot", "00000003-0000000B-1", "load-1", http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := newLoadUnitServer(t)
			path := "/v1/load/public.product?snapshot=" + url.QueryEscape(tc.snapshot)
			rec := doLoadGet(t, s.Handler(), path, token, tc.loadID)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.want, rec.Body.String())
			}
			var envl wire.Envelope
			if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
				t.Fatalf("decode envelope: %v", err)
			}
			if envl.Error.Code != "bad_batch" {
				t.Errorf("code = %q, want bad_batch", envl.Error.Code)
			}
		})
	}
}

type blockingReadCloser struct {
	started chan struct{}
	release chan struct{}
	data    []byte
	pos     int
	once    sync.Once
}

func (b *blockingReadCloser) Read(p []byte) (int, error) {
	b.once.Do(func() {
		close(b.started)
		<-b.release
	})
	if b.pos >= len(b.data) {
		return 0, io.EOF
	}
	n := copy(p, b.data[b.pos:])
	b.pos += n
	return n, nil
}

func (b *blockingReadCloser) Close() error { return nil }

func TestTLOAD_FinishSlowBodyDoesNotHoldPullSlot(t *testing.T) {
	const token = "load-unit-token-0123456789abcdef"
	s, _ := newLoadUnitServer(t)
	body := &blockingReadCloser{
		started: make(chan struct{}),
		release: make(chan struct{}),
		data:    []byte(`{"load_id":`),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(body.release) }) }
	defer release()

	req := httptest.NewRequest(http.MethodPost, "/v1/load/finish", body)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", "store1")
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		s.Handler().ServeHTTP(rec, req)
		close(done)
	}()
	select {
	case <-body.started:
	case <-time.After(2 * time.Second):
		t.Fatal("load finish handler did not start reading the request body")
	}
	if got := s.pools.inUse(classPull); got != 0 {
		release()
		<-done
		t.Fatalf("pull-class slots held while the request body is still unread = %d, want 0", got)
	}
	release()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("load finish handler did not return after body release")
	}
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 for truncated body: %s", rec.Code, rec.Body.String())
	}
}

func TestTLOAD_UnknownLoadSessionRequiresReload(t *testing.T) {
	const token = "load-unit-token-0123456789abcdef"
	s, _ := newLoadUnitServer(t)
	rec := doLoadGet(t, s.Handler(), "/v1/load/public.product?snapshot=00000003-0000000A-1", token, "missing")
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %s", rec.Code, rec.Body.String())
	}
	var envl wire.Envelope
	if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	if envl.Error.Code != "reload_required" {
		t.Errorf("code = %q, want reload_required", envl.Error.Code)
	}
}

func TestTLOAD_BeginNodeStatusChecks(t *testing.T) {
	cases := []struct {
		status   string
		wantNext string
		wantErr  error
		wantMsg  string
	}{
		{"needs_load", "loading", nil, ""},
		{"loading", "loading", nil, ""},
		{"active", "", wire.ErrBadBatch, "node already active"},
		{"blocked", "", wire.ErrNodeBlocked, ""},
		{"disabled", "", wire.ErrNodeBlocked, ""},
	}
	for _, tc := range cases {
		t.Run(tc.status, func(t *testing.T) {
			next, err := loadBeginNodeStatus(tc.status)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
				status, code := wire.Status(err)
				if status == http.StatusOK {
					t.Fatalf("error mapped to 200")
				}
				_ = code
				if tc.wantMsg != "" && !strings.Contains(err.Error(), tc.wantMsg) {
					t.Errorf("err = %q, want message %q", err, tc.wantMsg)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if next != tc.wantNext {
				t.Errorf("next = %q, want %q", next, tc.wantNext)
			}
		})
	}
}

func TestTLOAD_FinishNodeStatusChecks(t *testing.T) {
	cases := []struct {
		status     string
		wantNext   nodestate.State
		wantErr    error
		wantStatus int
		wantCode   string
	}{
		{"loading", nodestate.Active, nil, http.StatusOK, ""},
		{"disabled", "", wire.ErrNodeBlocked, http.StatusForbidden, "node_blocked"},
		{"blocked", "", wire.ErrNodeBlocked, http.StatusForbidden, "node_blocked"},
		{"needs_load", "", wire.ErrReloadRequired, http.StatusConflict, "reload_required"},
		{"active", "", wire.ErrBadBatch, http.StatusBadRequest, "bad_batch"},
		{"bogus", "", nodestate.ErrInvalidState, http.StatusInternalServerError, "internal"},
	}
	for _, tc := range cases {
		t.Run(tc.status, func(t *testing.T) {
			next, err := loadFinishNodeStatus(tc.status)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
				status, code := wire.Status(err)
				if status != tc.wantStatus || code != tc.wantCode {
					t.Fatalf("status/code = %d/%q, want %d/%q", status, code, tc.wantStatus, tc.wantCode)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if next != tc.wantNext {
				t.Errorf("next = %q, want %q", next, tc.wantNext)
			}
		})
	}
}

func TestTLOAD_RegistryBusyMapsTo429ChannelBusy(t *testing.T) {
	err := loadRegistryError(load.ErrBusy)
	if !errors.Is(err, wire.ErrChannelBusy) {
		t.Fatalf("err = %v, want channel_busy", err)
	}
	status, code := wire.Status(err)
	if status != http.StatusTooManyRequests || code != "channel_busy" {
		t.Fatalf("status/code = %d/%q, want 429/channel_busy", status, code)
	}
	var we *wire.Error
	if !errors.As(err, &we) {
		t.Fatalf("err is not *wire.Error")
	}
	if we.RetryAfter != 5*time.Second {
		t.Fatalf("retry after = %v, want 5s", we.RetryAfter)
	}
}

func TestTLOAD_BuildLoadCopySQL(t *testing.T) {
	q, err := buildLoadCopySQL("public", "price", []string{"store_id", "price"}, []string{"store_id", "product_id"},
		"o.row_data->>'store_id' = :target AND o.op = 'I'", "store1")
	if err != nil {
		t.Fatalf("buildLoadCopySQL: %v", err)
	}
	want := `COPY (SELECT t."store_id", t."price" FROM "public"."price" t, LATERAL (SELECT to_jsonb(t) AS row_data, jsonb_build_object('store_id', t."store_id", 'product_id', t."product_id") AS pk, 'I'::text AS op) o WHERE (o.row_data->>'store_id' = 'store1' AND o.op = 'I')) TO STDOUT (FORMAT csv)`
	if q != want {
		t.Fatalf("query mismatch:\n got: %s\nwant: %s", q, want)
	}
	q, err = buildLoadCopySQL("public", "product", []string{"product_id"}, []string{"product_id"}, "", "store1")
	if err != nil {
		t.Fatalf("buildLoadCopySQL no filter: %v", err)
	}
	if strings.Contains(q, "LATERAL") {
		t.Fatalf("unexpected lateral without filter: %s", q)
	}
	q, err = buildLoadCopySQL("public", "product", []string{"product_id"}, []string{"product_id"},
		"o.pk->>'product_id' = :target", "store1")
	if err != nil {
		t.Fatalf("buildLoadCopySQL pk filter: %v", err)
	}
	if !strings.Contains(q, `jsonb_build_object('product_id', t."product_id") AS pk`) {
		t.Fatalf("pk filter query missing pk object: %s", q)
	}
	if _, err := buildLoadCopySQL("public", "price", []string{"store_id"}, []string{"store_id", "product_id"},
		"o.row_data->>'x' = :target; DROP TABLE x", "store1"); err == nil {
		t.Fatal("buildLoadCopySQL accepted malicious filter")
	}
}

func TestTLOAD_LoadColumnsJSONHeaderPureASCII(t *testing.T) {
	cols := []string{
		"id", "a,b", " padded ", "del\x7f", "日本", "emoji😀", `q"s`, `back\slash`, "ctl\x01\t\n",
	}
	raw := string(marshalLoadColumnsJSON(cols))
	for i := 0; i < len(raw); i++ {
		if raw[i] < 0x20 || raw[i] >= 0x7f {
			t.Fatalf("header byte %#x at offset %d is not printable ASCII: %q", raw[i], i, raw)
		}
	}
	for _, want := range []string{`\u007f`, `\u65e5`, `\ud83d\ude00`, `\"`, `\\`, `\u0001`} {
		if !strings.Contains(raw, want) {
			t.Errorf("header %q missing escape %q", raw, want)
		}
	}
	var decoded []string
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		t.Fatalf("json.Unmarshal(%q): %v", raw, err)
	}
	if !reflect.DeepEqual(decoded, cols) {
		t.Fatalf("decoded columns = %q, want %q", decoded, cols)
	}

	received := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received <- r.Header.Get(loadColumnsJSONHeader)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	req, err := http.NewRequest(http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set(loadColumnsJSONHeader, raw)
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("HTTP client rejected %s header %q: %v", loadColumnsJSONHeader, raw, err)
	}
	_ = resp.Body.Close()
	if got := <-received; got != raw {
		t.Fatalf("received header = %q, want %q", got, raw)
	}
	var roundTrip []string
	if err := json.Unmarshal([]byte(raw), &roundTrip); err != nil || !reflect.DeepEqual(roundTrip, cols) {
		t.Fatalf("round-trip decode = %q, %v; want %q", roundTrip, err, cols)
	}
}

func TestTLOAD_LegacyLoadColumnsRejectsDELAndControl(t *testing.T) {
	for _, cols := range [][]string{
		{"a\x7fb"},
		{"a\x01b"},
		{"a,b"},
		{" padded"},
		{"padded "},
		{""},
	} {
		if legacyLoadColumnsSafe(cols) {
			t.Errorf("legacyLoadColumnsSafe(%q) = true, want false", cols)
		}
	}
	if !legacyLoadColumnsSafe([]string{"id", "sku"}) {
		t.Fatal("legacyLoadColumnsSafe rejected ordinary columns")
	}
}

func TestTLOAD_BuildLoadCopySQLRejectsNULColumn(t *testing.T) {
	if q, err := buildLoadCopySQL("public", "price", []string{"id\x00"}, []string{"id"}, "", "store1"); err == nil {
		t.Fatalf("buildLoadCopySQL accepted NUL column: %s", q)
	}
}
