package agent

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"testing"
	"time"

	"hubsync/internal/apply"
	"hubsync/internal/clock"
	"hubsync/internal/wire"
)

// observeAgent builds an agent whose fake clock the test can advance from the
// fake hub handler, so call durations are exact.
func observeAgent(t *testing.T, respond func(n int, fc *clock.Fake, w http.ResponseWriter, r *http.Request)) (*Agent, *clock.Fake, *fakeHub) {
	t.Helper()
	var fc *clock.Fake
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		respond(n, fc, w, r)
	})
	o := testOptions(hub.URL())
	fc = o.Clock.(*clock.Fake)
	a, err := New(o)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a, fc, hub
}

func observeCall(t *testing.T, a *Agent, method, path string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, a.baseURL+path, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := a.client.Do(req)
	if err != nil {
		t.Fatalf("do %s %s: %v", method, path, err)
	}
	_ = resp.Body.Close()
	return resp
}

func observeTelemetry(t *testing.T, a *Agent) *wire.Telemetry {
	t.Helper()
	_, tel := a.collectHelloTelemetry(context.Background())
	if tel == nil {
		t.Fatal("no telemetry collected")
	}
	return tel
}

// nv reads an optional wire number; a missing value fails the test.
func nv(t *testing.T, v any, name string) float64 {
	t.Helper()
	switch x := v.(type) {
	case *json.Number:
		if x == nil {
			t.Fatalf("%s missing", name)
		}
		f, err := strconv.ParseFloat(x.String(), 64)
		if err != nil {
			t.Fatalf("%s = %q: %v", name, x.String(), err)
		}
		return f
	case *int64:
		if x == nil {
			t.Fatalf("%s missing", name)
		}
		return float64(*x)
	}
	t.Fatalf("%s: unsupported type %T", name, v)
	return 0
}

func TestD037_CallTimer_StageMeans(t *testing.T) {
	a, _, _ := observeAgent(t, func(_ int, fc *clock.Fake, w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/push":
			fc.Advance(40 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
		case "/v1/pull":
			fc.Advance(10 * time.Millisecond)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	observeCall(t, a, http.MethodPost, "/v1/push")
	observeCall(t, a, http.MethodPost, "/v1/push")
	observeCall(t, a, http.MethodGet, "/v1/pull")

	tel := observeTelemetry(t, a)
	if tel.PushMeanMs == nil || nv(t, tel.PushMeanMs, "push_mean_ms") != 40 {
		t.Fatalf("push_mean_ms = %v, want 40", tel.PushMeanMs)
	}
	if tel.PullMeanMs == nil || nv(t, tel.PullMeanMs, "pull_mean_ms") != 10 {
		t.Fatalf("pull_mean_ms = %v, want 10", tel.PullMeanMs)
	}
	if tel.ApplyMeanMs != nil {
		t.Fatalf("apply_mean_ms = %v, want absent without a sample", tel.ApplyMeanMs)
	}
	if tel.AttemptsTotal == nil || nv(t, tel.AttemptsTotal, "attempts_total") != 3 {
		t.Fatalf("attempts_total = %v, want 3", tel.AttemptsTotal)
	}
	if tel.RetriesTotal == nil || nv(t, tel.RetriesTotal, "retries_total") != 0 {
		t.Fatalf("retries_total = %v, want 0", tel.RetriesTotal)
	}
	if tel.PacedSeconds == nil || nv(t, tel.PacedSeconds, "paced_seconds") != 0 {
		t.Fatalf("paced_seconds = %v, want 0", tel.PacedSeconds)
	}
}

func TestD037_CallTimer_RetriesAndPaced(t *testing.T) {
	a, _, _ := observeAgent(t, func(n int, _ *clock.Fake, w http.ResponseWriter, _ *http.Request) {
		switch n {
		case 1: // ok
			w.WriteHeader(http.StatusOK)
		case 2: // channel_busy
			wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, 3*time.Second, "channel busy"))
		case 3: // 5xx
			w.WriteHeader(http.StatusServiceUnavailable)
		default: // 422 is final, not a retry
			w.WriteHeader(http.StatusUnprocessableEntity)
		}
	})
	for i := 0; i < 4; i++ {
		observeCall(t, a, http.MethodPost, "/v1/push")
	}
	tel := observeTelemetry(t, a)
	if got := nv(t, tel.AttemptsTotal, "attempts_total"); got != 4 {
		t.Fatalf("attempts_total = %v, want 4", got)
	}
	if got := nv(t, tel.RetriesTotal, "retries_total"); got != 2 {
		t.Fatalf("retries_total = %v, want 2 (429 and 503)", got)
	}
	if got := nv(t, tel.PacedSeconds, "paced_seconds"); got != 3 {
		t.Fatalf("paced_seconds = %v, want 3 (Retry-After of the 429)", got)
	}
	// Only the 2xx call feeds the push mean.
	if tel.PushMeanMs == nil {
		t.Fatal("push_mean_ms missing after one 200")
	}
}

func TestD037_CallTimer_TransportErrorIsRetryCancelIsNot(t *testing.T) {
	a, _, hub := observeAgent(t, func(_ int, _ *clock.Fake, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	url := a.baseURL
	hub.srv.Close() // connection refused

	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, url+"/v1/pull", nil)
	if _, err := a.client.Do(req); err == nil {
		t.Fatal("expected a transport error")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req, _ = http.NewRequestWithContext(ctx, http.MethodGet, url+"/v1/pull", nil)
	if _, err := a.client.Do(req); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled call error = %v", err)
	}
	tel := observeTelemetry(t, a)
	if got := nv(t, tel.AttemptsTotal, "attempts_total"); got != 1 {
		t.Fatalf("attempts_total = %v, want 1 (cancelled calls are not counted)", got)
	}
	if got := nv(t, tel.RetriesTotal, "retries_total"); got != 1 {
		t.Fatalf("retries_total = %v, want 1", got)
	}
}

func TestD037_CallTimer_WindowExpires(t *testing.T) {
	a, fc, _ := observeAgent(t, func(n int, fc *clock.Fake, w http.ResponseWriter, _ *http.Request) {
		fc.Advance(20 * time.Millisecond)
		if n == 1 {
			wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, 5*time.Second, "channel busy"))
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	observeCall(t, a, http.MethodPost, "/v1/push") // paced
	observeCall(t, a, http.MethodPost, "/v1/push")
	tel := observeTelemetry(t, a)
	if tel.PushMeanMs == nil || nv(t, tel.PacedSeconds, "paced_seconds") != 5 {
		t.Fatalf("in window: push=%v paced=%v", tel.PushMeanMs, tel.PacedSeconds)
	}

	fc.Advance(telemetryWindow + time.Minute)
	tel = observeTelemetry(t, a)
	if tel.PushMeanMs != nil {
		t.Fatalf("push_mean_ms = %v after the window passed, want absent", tel.PushMeanMs)
	}
	if got := nv(t, tel.PacedSeconds, "paced_seconds"); got != 0 {
		t.Fatalf("paced_seconds = %v after the window passed, want 0", got)
	}
	// Totals are since process start and never expire.
	if got := nv(t, tel.AttemptsTotal, "attempts_total"); got != 2 {
		t.Fatalf("attempts_total = %v, want 2", got)
	}
}

type clockApplier struct {
	fc  *clock.Fake
	d   time.Duration
	res apply.Result
	err error
}

func (c clockApplier) Apply(context.Context, string, *wire.Decoder) (apply.Result, error) {
	c.fc.Advance(c.d)
	return c.res, c.err
}

func TestD037_CallTimer_ApplyMean(t *testing.T) {
	o := testOptions("http://127.0.0.1:1")
	fc := o.Clock.(*clock.Fake)
	o.Applier = clockApplier{fc: fc, d: 250 * time.Millisecond, res: apply.Applied}
	a, err := New(o)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for i := 0; i < 2; i++ {
		if _, err := a.pull.applier.Apply(context.Background(), hubPeer, nil); err != nil {
			t.Fatalf("Apply: %v", err)
		}
	}
	tel := observeTelemetry(t, a)
	if tel.ApplyMeanMs == nil || nv(t, tel.ApplyMeanMs, "apply_mean_ms") != 250 {
		t.Fatalf("apply_mean_ms = %v, want 250", tel.ApplyMeanMs)
	}

	// Duplicates and failures are not apply samples.
	o2 := testOptions("http://127.0.0.1:1")
	fc2 := o2.Clock.(*clock.Fake)
	o2.Applier = clockApplier{fc: fc2, d: time.Second, res: apply.Duplicate}
	a2, _ := New(o2)
	_, _ = a2.pull.applier.Apply(context.Background(), hubPeer, nil)
	if tel := observeTelemetry(t, a2); tel.ApplyMeanMs != nil {
		t.Fatalf("duplicate counted as apply sample: %v", tel.ApplyMeanMs)
	}
	o3 := testOptions("http://127.0.0.1:1")
	fc3 := o3.Clock.(*clock.Fake)
	o3.Applier = clockApplier{fc: fc3, d: time.Second, err: errors.New("boom")}
	a3, _ := New(o3)
	_, _ = a3.pull.applier.Apply(context.Background(), hubPeer, nil)
	if tel := observeTelemetry(t, a3); tel.ApplyMeanMs != nil {
		t.Fatalf("failed apply counted as sample: %v", tel.ApplyMeanMs)
	}
}

func TestD037_CallTimer_KeepsCallerClientSettings(t *testing.T) {
	o := testOptions("http://127.0.0.1:1")
	o.HTTPClient = &http.Client{Timeout: 7 * time.Second}
	a, err := New(o)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if a.client.Timeout != 7*time.Second {
		t.Fatalf("client timeout = %v, want 7s", a.client.Timeout)
	}
	if o.HTTPClient.Transport != nil {
		t.Fatal("caller's client was mutated")
	}
	a.client.CloseIdleConnections() // must not panic through the wrapper
}
