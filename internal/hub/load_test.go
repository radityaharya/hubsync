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
	"strings"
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

func doLoadFinish(t *testing.T, h http.Handler, token, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/load/finish", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", "store1")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestTLOAD_TableStreamBusyReturns429(t *testing.T) {
	const token = "load-unit-token-0123456789abcdef"
	s, sess := newLoadUnitServer(t)
	releaseStream, ok := sess.TryAcquireStream()
	if !ok {
		t.Fatal("expected initial TryAcquireStream to succeed")
	}
	defer releaseStream()

	rec := doLoadGet(t, s.Handler(), "/v1/load/public.product?snapshot="+url.QueryEscape(sess.Snapshot), token, sess.ID)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429: %s", rec.Code, rec.Body.String())
	}
	var envl wire.Envelope
	if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	if envl.Error.Code != "channel_busy" {
		t.Errorf("code = %q, want channel_busy", envl.Error.Code)
	}
	if !strings.Contains(envl.Error.Message, "already in progress") {
		t.Errorf("message = %q, want stream busy message", envl.Error.Message)
	}
	if got := rec.Header().Get("Retry-After"); got != "5" {
		t.Errorf("Retry-After = %q, want 5", got)
	}
	if got := s.pools.inUse(classPull); got != 0 {
		t.Errorf("classPull inUse = %d, want 0", got)
	}

	// After releasing the stream slot, saturating classPull proves the handler
	// now passes the per-session check and reaches classPull acquisition
	// without leaking the stream slot.
	releaseStream()
	var held []func()
	for {
		rel, ok := s.pools.tryAcquire(classPull)
		if !ok {
			break
		}
		held = append(held, rel)
	}
	defer func() {
		for _, rel := range held {
			rel()
		}
	}()
	rec2 := doLoadGet(t, s.Handler(), "/v1/load/public.product?snapshot="+url.QueryEscape(sess.Snapshot), token, sess.ID)
	if rec2.Code != http.StatusTooManyRequests {
		t.Fatalf("status after release = %d, want 429: %s", rec2.Code, rec2.Body.String())
	}
	var envl2 wire.Envelope
	if err := json.Unmarshal(rec2.Body.Bytes(), &envl2); err != nil {
		t.Fatalf("decode envelope 2: %v", err)
	}
	if envl2.Error.Code != "channel_busy" || envl2.Error.Message != "hub busy" {
		t.Fatalf("got %+v, want channel_busy / hub busy", envl2.Error)
	}
	// Stream slot must have been released when classPull was busy.
	relCheck, ok := sess.TryAcquireStream()
	if !ok {
		t.Fatal("stream slot leaked after classPull saturation rejection")
	}
	relCheck()
}

func TestTLOAD_TableAndFinishValidateBeforePullPool(t *testing.T) {
	const token = "load-unit-token-0123456789abcdef"
	s, sess := newLoadUnitServer(t)

	// Saturate all classPull slots so any handler that tries to acquire
	// classPull before validating inputs fails with 429 "hub busy".
	var held []func()
	for {
		rel, ok := s.pools.tryAcquire(classPull)
		if !ok {
			break
		}
		held = append(held, rel)
	}
	defer func() {
		for _, rel := range held {
			rel()
		}
	}()

	getCases := []struct {
		name     string
		path     string
		loadID   string
		wantHTTP int
		wantCode string
	}{
		{"missing load id", "/v1/load/public.product?snapshot=" + url.QueryEscape(sess.Snapshot), "", http.StatusBadRequest, "bad_batch"},
		{"invalid snapshot", "/v1/load/public.product?snapshot=bad'", sess.ID, http.StatusBadRequest, "bad_batch"},
		{"unknown load id", "/v1/load/public.product?snapshot=" + url.QueryEscape(sess.Snapshot), "missing", http.StatusConflict, "reload_required"},
		{"mismatched snapshot", "/v1/load/public.product?snapshot=00000003-0000000B-1", sess.ID, http.StatusBadRequest, "bad_batch"},
		{"unknown table", "/v1/load/public.price?snapshot=" + url.QueryEscape(sess.Snapshot), sess.ID, http.StatusNotFound, "not_found"},
	}
	for _, tc := range getCases {
		t.Run("get/"+tc.name, func(t *testing.T) {
			rec := doLoadGet(t, s.Handler(), tc.path, token, tc.loadID)
			if rec.Code != tc.wantHTTP {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.wantHTTP, rec.Body.String())
			}
			var envl wire.Envelope
			if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
				t.Fatalf("decode envelope: %v", err)
			}
			if envl.Error.Code != tc.wantCode {
				t.Fatalf("code = %q, want %q", envl.Error.Code, tc.wantCode)
			}
		})
	}

	finishCases := []struct {
		name     string
		body     string
		wantHTTP int
		wantCode string
	}{
		{"malformed json", "{not-json", http.StatusBadRequest, "bad_batch"},
		{"missing load id", `{"load_id":""}`, http.StatusBadRequest, "bad_batch"},
		{"body too large", `{"load_id":"` + strings.Repeat("a", maxLoadFinishBody) + `"}`, http.StatusRequestEntityTooLarge, "too_large"},
	}
	for _, tc := range finishCases {
		t.Run("finish/"+tc.name, func(t *testing.T) {
			rec := doLoadFinish(t, s.Handler(), token, tc.body)
			if rec.Code != tc.wantHTTP {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.wantHTTP, rec.Body.String())
			}
			var envl wire.Envelope
			if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
				t.Fatalf("decode envelope: %v", err)
			}
			if envl.Error.Code != tc.wantCode {
				t.Fatalf("code = %q, want %q", envl.Error.Code, tc.wantCode)
			}
		})
	}

	// Valid finish body still checks classPull and returns 429 "hub busy".
	rec := doLoadFinish(t, s.Handler(), token, `{"load_id":"`+sess.ID+`"}`)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("valid finish under saturated pool status = %d, want 429: %s", rec.Code, rec.Body.String())
	}
	var envl wire.Envelope
	if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	if envl.Error.Code != "channel_busy" || envl.Error.Message != "hub busy" {
		t.Fatalf("got %+v, want channel_busy / hub busy", envl.Error)
	}
}

func TestTLOAD_TableExpiredTTLReturns409WithoutPullPool(t *testing.T) {
	const token = "load-unit-token-0123456789abcdef"
	s, sess := newLoadUnitServer(t)
	s.clock.(*clock.Fake).Advance(31 * time.Minute)

	var held []func()
	for {
		rel, ok := s.pools.tryAcquire(classPull)
		if !ok {
			break
		}
		held = append(held, rel)
	}
	defer func() {
		for _, rel := range held {
			rel()
		}
	}()

	rec := doLoadGet(t, s.Handler(), "/v1/load/public.product?snapshot="+url.QueryEscape(sess.Snapshot), token, sess.ID)
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %s", rec.Code, rec.Body.String())
	}
	var envl wire.Envelope
	if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	if envl.Error.Code != "reload_required" {
		t.Fatalf("code = %q, want reload_required", envl.Error.Code)
	}
}

func TestTLOAD_TablePathUnescape(t *testing.T) {
	const token = "load-unit-token-0123456789abcdef"
	s, sess := newLoadUnitServer(t)
	// Replace session tables with escaped characters; hold classPull full so a
	// matched table stops cleanly at 429 hub busy instead of touching nil pool.
	sess.Tables["public.a/b"] = ""
	sess.Tables["public.pct%1"] = ""
	var held []func()
	for {
		rel, ok := s.pools.tryAcquire(classPull)
		if !ok {
			break
		}
		held = append(held, rel)
	}
	defer func() {
		for _, rel := range held {
			rel()
		}
	}()

	for _, tc := range []struct {
		name     string
		rawTable string
		wantHTTP int
		wantCode string
	}{
		{name: "percent_slash", rawTable: "public.a%2Fb", wantHTTP: http.StatusTooManyRequests, wantCode: "channel_busy"},
		{name: "percent_literal", rawTable: "public.pct%251", wantHTTP: http.StatusTooManyRequests, wantCode: "channel_busy"},
		{name: "invalid_escape", rawTable: "public.bad%ZZ", wantHTTP: http.StatusBadRequest, wantCode: "bad_batch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rec *httptest.ResponseRecorder
			if tc.name == "invalid_escape" {
				req := httptest.NewRequest(http.MethodGet, "/v1/load/placeholder?snapshot="+url.QueryEscape(sess.Snapshot), nil)
				req.URL.Path = "/v1/load/" + tc.rawTable
				req.URL.RawPath = "/v1/load/" + tc.rawTable
				req.Header.Set("Authorization", "Bearer "+token)
				req.Header.Set("X-Node-Id", "store1")
				req.Header.Set("X-Load-Id", sess.ID)
				rec = httptest.NewRecorder()
				s.Handler().ServeHTTP(rec, req)
			} else {
				rec = doLoadGet(t, s.Handler(), "/v1/load/"+tc.rawTable+"?snapshot="+url.QueryEscape(sess.Snapshot), token, sess.ID)
			}
			if rec.Code != tc.wantHTTP {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.wantHTTP, rec.Body.String())
			}
			var envl wire.Envelope
			if err := json.Unmarshal(rec.Body.Bytes(), &envl); err != nil {
				t.Fatalf("decode envelope: %v", err)
			}
			if envl.Error.Code != tc.wantCode {
				t.Fatalf("code = %q, want %q", envl.Error.Code, tc.wantCode)
			}
		})
	}
}
