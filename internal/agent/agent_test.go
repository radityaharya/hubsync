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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/clock"
	"hubsync/internal/wire"
)

const testToken = "tok-secret-0123456789abcdef"

type recordedRequest struct {
	Method string
	Path   string
	Header http.Header
	Body   []byte
}

type fakeHub struct {
	srv     *httptest.Server
	mu      sync.Mutex
	reqs    []recordedRequest
	count   int
	respond func(n int, w http.ResponseWriter, r *http.Request)
}

func newFakeHub(t *testing.T, respond func(n int, w http.ResponseWriter, r *http.Request)) *fakeHub {
	t.Helper()
	f := &fakeHub{respond: respond}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		f.mu.Lock()
		f.reqs = append(f.reqs, recordedRequest{
			Method: r.Method,
			Path:   r.URL.Path,
			Header: r.Header.Clone(),
			Body:   body,
		})
		f.count++
		n := f.count
		f.mu.Unlock()
		f.respond(n, w, r)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeHub) URL() string { return f.srv.URL }

func (f *fakeHub) requests() []recordedRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]recordedRequest, len(f.reqs))
	copy(out, f.reqs)
	return out
}

func writeHelloOK(w http.ResponseWriter, configVersion int64, status string) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(wire.HelloResponse{
		ServerTime:    time.Date(2026, 12, 16, 1, 2, 3, 0, time.UTC),
		ConfigVersion: configVersion,
		NodeStatus:    status,
	})
}

func testOptions(hubURL string) Options {
	fc := &clock.Fake{T: time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)}
	return Options{
		NodeID:       "store1",
		HubURL:       hubURL,
		Token:        testToken,
		HTTPClient:   &http.Client{},
		Clock:        fc,
		Sleeper:      clock.FakeSleeper{C: fc},
		Rand:         maxRand{},
		Logger:       slog.New(slog.NewJSONHandler(io.Discard, nil)),
		Version:      "1.2.3",
		PollInterval: 3 * time.Second,
		Registry:     prometheus.NewRegistry(),
	}
}

type recordSleeper struct {
	mu      sync.Mutex
	sleeps  []time.Duration
	onSleep func(n int) error
}

func (s *recordSleeper) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	s.sleeps = append(s.sleeps, d)
	n := len(s.sleeps)
	s.mu.Unlock()
	if s.onSleep != nil {
		return s.onSleep(n)
	}
	return nil
}

func (s *recordSleeper) got() []time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]time.Duration, len(s.sleeps))
	copy(out, s.sleeps)
	return out
}

func cancelAfter(cancel context.CancelFunc, n int) func(int) error {
	return func(got int) error {
		if got >= n {
			cancel()
			return context.Canceled
		}
		return nil
	}
}

func TestAgent_Hello(t *testing.T) {
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		writeHelloOK(w, 7, "active")
	})
	opts := testOptions(hub.URL())
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, _, ok := a.LastHello(); ok {
		t.Fatal("LastHello ok before any hello")
	}
	fc := opts.Clock.(*clock.Fake)
	resp, err := a.Hello(context.Background())
	if err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if resp.ConfigVersion != 7 || resp.NodeStatus != "active" {
		t.Fatalf("unexpected response: %+v", resp)
	}

	reqs := hub.requests()
	if len(reqs) != 1 {
		t.Fatalf("got %d requests, want 1", len(reqs))
	}
	req := reqs[0]
	if req.Method != http.MethodPost || req.Path != "/v1/hello" {
		t.Fatalf("got %s %s, want POST /v1/hello", req.Method, req.Path)
	}
	if got := req.Header.Get("Authorization"); got != "Bearer "+testToken {
		t.Errorf("Authorization = %q", got)
	}
	if got := req.Header.Get("X-Node-Id"); got != "store1" {
		t.Errorf("X-Node-Id = %q", got)
	}
	if got := req.Header.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q", got)
	}
	if got := req.Header.Get("User-Agent"); got != "hubsync/1.2.3" {
		t.Errorf("User-Agent = %q", got)
	}

	var body wire.HelloRequest
	if err := json.Unmarshal(req.Body, &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body.NodeID != "store1" {
		t.Errorf("body.node_id = %q", body.NodeID)
	}
	if body.AgentVersion != "1.2.3" {
		t.Errorf("body.agent_version = %q", body.AgentVersion)
	}
	if body.SchemaVersion != 0 || body.ConfigVersion != 0 {
		t.Errorf("versions = %d/%d, want 0/0 with nil pool", body.SchemaVersion, body.ConfigVersion)
	}
	if !body.Clock.Equal(fc.Now()) {
		t.Errorf("body.clock = %v, want %v", body.Clock, fc.Now())
	}
	if body.Lag == nil || len(body.Lag) != 0 {
		t.Errorf("body.lag = %#v, want empty non-nil map", body.Lag)
	}

	last, at, ok := a.LastHello()
	if !ok {
		t.Fatal("LastHello not ok after success")
	}
	if last.ConfigVersion != 7 || last.NodeStatus != "active" {
		t.Errorf("LastHello response = %+v", last)
	}
	if !at.Equal(fc.Now()) {
		t.Errorf("LastHello time = %v, want %v", at, fc.Now())
	}
}

func TestAgent_HelloNon2xx(t *testing.T) {
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		wire.WriteError(w, wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized"))
	})
	a, err := New(testOptions(hub.URL()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = a.Hello(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, wire.ErrUnauthorized) {
		t.Errorf("error %v does not match ErrUnauthorized", err)
	}
	status, code := wire.Status(err)
	if status != http.StatusUnauthorized || code != "unauthorized" {
		t.Errorf("Status = (%d, %q)", status, code)
	}
	if _, _, ok := a.LastHello(); ok {
		t.Error("LastHello ok after failed hello")
	}
}

func TestAgent_NewRejectsBadOptions(t *testing.T) {
	base := func() Options { return testOptions("http://127.0.0.1:1") }
	tests := []struct {
		name   string
		mutate func(*Options)
	}{
		{"empty node id", func(o *Options) { o.NodeID = "" }},
		{"empty hub url", func(o *Options) { o.HubURL = "" }},
		{"bad hub url", func(o *Options) { o.HubURL = "://bad" }},
		{"unsupported scheme", func(o *Options) { o.HubURL = "ftp://hub" }},
		{"missing http client", func(o *Options) { o.HTTPClient = nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := base()
			tt.mutate(&o)
			if _, err := New(o); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestAgent_NewDefaults(t *testing.T) {
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		writeHelloOK(w, 1, "active")
	})
	o := Options{
		NodeID:     "store1",
		HubURL:     hub.URL(),
		Token:      testToken,
		HTTPClient: &http.Client{},
		Registry:   nil,
	}
	a, err := New(o)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := a.Hello(context.Background()); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if a.backoff.min != time.Second || a.backoff.max != 5*time.Minute {
		t.Errorf("backoff bounds = %v..%v, want 1s..5m", a.backoff.min, a.backoff.max)
	}
	if a.pollInterval != 5*time.Second {
		t.Errorf("pollInterval = %v, want 5s", a.pollInterval)
	}
	rec := httptest.NewRecorder()
	a.AdminHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("/metrics status = %d", rec.Code)
	}
}

func TestAgent_HelloRetries(t *testing.T) {
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		switch n {
		case 1, 2:
			wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "down"))
		default:
			writeHelloOK(w, 1, "active")
		}
	})
	opts := testOptions(hub.URL())
	opts.PollInterval = 3 * time.Second
	sl := &recordSleeper{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sl.onSleep = cancelAfter(cancel, 3)
	opts.Sleeper = sl

	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := a.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := []time.Duration{time.Second, 2 * time.Second, 3 * time.Second}
	got := sl.got()
	if len(got) != len(want) {
		t.Fatalf("sleeps = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("sleep %d = %v, want %v", i, got[i], want[i])
		}
	}
	if n := len(hub.requests()); n != 3 {
		t.Errorf("hub got %d requests, want 3", n)
	}
}

func TestAgent_BackoffResetOnSuccess(t *testing.T) {
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		switch n {
		case 1:
			wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "down"))
		case 2:
			writeHelloOK(w, 1, "active")
		case 3:
			wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "down"))
		default:
			writeHelloOK(w, 1, "active")
		}
	})
	opts := testOptions(hub.URL())
	opts.PollInterval = 7 * time.Second
	sl := &recordSleeper{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sl.onSleep = cancelAfter(cancel, 3)
	opts.Sleeper = sl
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := a.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := []time.Duration{time.Second, 7 * time.Second, time.Second}
	got := sl.got()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("sleeps = %v, want %v", got, want)
	}
}

func TestAgent_Unauthorized5m(t *testing.T) {
	var logBuf bytes.Buffer
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		switch n {
		case 1:
			wire.WriteError(w, wire.ErrUnauthorized)
		case 2:
			wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "down"))
		default:
			writeHelloOK(w, 1, "active")
		}
	})
	opts := testOptions(hub.URL())
	opts.PollInterval = 3 * time.Second
	opts.Logger = slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	sl := &recordSleeper{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sl.onSleep = cancelAfter(cancel, 3)
	opts.Sleeper = sl
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := a.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	// 401 waits 5 min and does not advance the backoff, so the 500 after it
	// uses attempt 0 (1s) rather than attempt 1 (2s).
	want := []time.Duration{5 * time.Minute, time.Second, 3 * time.Second}
	got := sl.got()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("sleeps = %v, want %v", got, want)
	}
	logs := logBuf.String()
	if !strings.Contains(logs, `"level":"ERROR"`) {
		t.Errorf("401 not logged at error: %s", logs)
	}
	if strings.Contains(logs, testToken) {
		t.Errorf("token leaked into logs: %s", logs)
	}
}

func TestAgent_Forbidden5m(t *testing.T) {
	var logBuf bytes.Buffer
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		if n == 1 {
			wire.WriteError(w, wire.ErrNodeBlocked)
			return
		}
		writeHelloOK(w, 1, "active")
	})
	opts := testOptions(hub.URL())
	opts.PollInterval = 4 * time.Second
	opts.Logger = slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	sl := &recordSleeper{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sl.onSleep = cancelAfter(cancel, 2)
	opts.Sleeper = sl
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := a.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := []time.Duration{5 * time.Minute, 4 * time.Second}
	got := sl.got()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("sleeps = %v, want %v", got, want)
	}
	logs := logBuf.String()
	if !strings.Contains(logs, `"level":"ERROR"`) {
		t.Errorf("403 not logged at error: %s", logs)
	}
	if strings.Contains(logs, testToken) {
		t.Errorf("token leaked into logs: %s", logs)
	}
}

func TestAgent_RetryAfterOverride(t *testing.T) {
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		switch n {
		case 1:
			wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, 30*time.Second, "busy"))
		case 2:
			wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "down"))
		default:
			writeHelloOK(w, 1, "active")
		}
	})
	opts := testOptions(hub.URL())
	opts.PollInterval = 3 * time.Second
	sl := &recordSleeper{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sl.onSleep = cancelAfter(cancel, 3)
	opts.Sleeper = sl
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := a.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	// RetryAfter override does not advance the backoff either. testOptions
	// uses maxRand, so the additive 25% jitter (capped at 30s) is at its max.
	want := []time.Duration{30*time.Second + 7500*time.Millisecond, time.Second, 3 * time.Second}
	got := sl.got()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("sleeps = %v, want %v", got, want)
	}
}

func TestAgent_RunCtxCancelReturnsNil(t *testing.T) {
	t.Run("already canceled", func(t *testing.T) {
		hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
			writeHelloOK(w, 1, "active")
		})
		opts := testOptions(hub.URL())
		sl := &recordSleeper{}
		opts.Sleeper = sl
		a, err := New(opts)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := a.Run(ctx); err != nil {
			t.Fatalf("Run: %v", err)
		}
		if got := sl.got(); len(got) != 0 {
			t.Errorf("slept after cancellation: %v", got)
		}
	})

	t.Run("canceled during sleep", func(t *testing.T) {
		hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
			wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "down"))
		})
		opts := testOptions(hub.URL())
		sl := &recordSleeper{}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		sl.onSleep = cancelAfter(cancel, 1)
		opts.Sleeper = sl
		a, err := New(opts)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := a.Run(ctx); err != nil {
			t.Fatalf("Run: %v", err)
		}
		if got := sl.got(); len(got) != 1 {
			t.Errorf("sleeps = %v, want 1", got)
		}
	})
}

func TestAgent_Readyz(t *testing.T) {
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		writeHelloOK(w, 2, "active")
	})
	opts := testOptions(hub.URL())
	reg := prometheus.NewRegistry()
	g := prometheus.NewGauge(prometheus.GaugeOpts{Name: "hubsync_test_metric"})
	g.Set(42)
	reg.MustRegister(g)
	opts.Registry = reg
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h := a.AdminHandler()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != "ok" {
		t.Fatalf("/healthz = %d %q", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("ready before hello = %d, want 503", rec.Code)
	}
	var env wire.Envelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("readyz body not JSON envelope: %v (%q)", err, rec.Body.String())
	}
	if env.Error.Code != "unavailable" {
		t.Errorf("readyz code = %q, want unavailable", env.Error.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("readyz Content-Type = %q", ct)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "hubsync_test_metric 42") {
		t.Fatalf("/metrics = %d %q", rec.Code, rec.Body.String())
	}

	if _, err := a.Hello(context.Background()); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("ready after hello = %d, want 200", rec.Code)
	}
}

func TestAgent_TokenNotLogged(t *testing.T) {
	var logBuf bytes.Buffer
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		switch n {
		case 1:
			wire.WriteError(w, wire.ErrUnauthorized)
		case 2:
			wire.WriteError(w, wire.ErrNodeBlocked)
		default:
			writeHelloOK(w, 1, "active")
		}
	})
	opts := testOptions(hub.URL())
	opts.Logger = slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	sl := &recordSleeper{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sl.onSleep = cancelAfter(cancel, 3)
	opts.Sleeper = sl
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := a.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	logs := logBuf.String()
	if logs == "" {
		t.Fatal("expected some logs")
	}
	if strings.Contains(logs, testToken) {
		t.Fatalf("token leaked into logs: %s", logs)
	}
	if !strings.Contains(logs, `"node_id":"store1"`) {
		t.Errorf("logs missing node_id: %s", logs)
	}
}
