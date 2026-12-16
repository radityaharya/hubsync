package agent

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"hubsync/internal/clock"
	"hubsync/internal/wire"
)

// oldHubReject mimics a hub from before D-027: strict decode of /v1/hello
// fails on the unknown telemetry field.
func oldHubReject(_ int, w http.ResponseWriter, _ *http.Request) {
	wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid hello body"))
}

func runHelloLoop(t *testing.T, respond func(int, http.ResponseWriter, *http.Request), failures int) (logs string, a *Agent, sleeps []time.Duration) {
	t.Helper()
	hub := newFakeHub(t, respond)
	opts := testOptions(hub.URL())
	var buf bytes.Buffer
	opts.Logger = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	fc := opts.Clock.(*clock.Fake)
	sl := &recordSleeper{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sl.onSleep = func(n int) error {
		fc.Advance(sl.got()[n-1]) // same effect as FakeSleeper
		return cancelAfter(cancel, failures)(n)
	}
	opts.Sleeper = sl
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := a.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	return buf.String(), a, sl.got()
}

func warnLines(logs, sub string) []string {
	var out []string
	for _, l := range strings.Split(logs, "\n") {
		if strings.Contains(l, "level=WARN") && strings.Contains(l, sub) {
			out = append(out, l)
		}
	}
	return out
}

// TestUPG3_HelloBodyRejectedNamesTheCause: a 400 bad_batch "invalid hello body"
// from the hub is reported with what is wrong and what to do.
func TestUPG3_HelloBodyRejectedNamesTheCause(t *testing.T) {
	logs, _, _ := runHelloLoop(t, oldHubReject, 1)
	lines := warnLines(logs, "hello failed")
	if len(lines) != 1 {
		t.Fatalf("got %d WARN lines, want 1:\n%s", len(lines), logs)
	}
	for _, want := range []string{
		"hub rejected hello",
		"does not accept this agent's hello body",
		"hub is probably older than this agent",
		"upgrade the hub first",
		"docs/runbooks/upgrade.md",
		"node_id=store1",
	} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("line misses %q:\n%s", want, lines[0])
		}
	}
	if strings.Contains(logs, testToken) {
		t.Errorf("token leaked into logs")
	}
}

// TestUPG3_HelloBodyRejectedWarnsOncePerMinute: repeated rejections keep the
// backoff retries going but log the cause at WARN at most once per minute.
func TestUPG3_HelloBodyRejectedWarnsOncePerMinute(t *testing.T) {
	const failures = 40
	logs, a, sleeps := runHelloLoop(t, oldHubReject, failures)
	if len(sleeps) != failures {
		t.Fatalf("sleeps = %d, want %d (retry must continue)", len(sleeps), failures)
	}
	var total time.Duration
	for _, s := range sleeps {
		total += s
	}
	warns := warnLines(logs, "hub rejected hello")
	maxWarns := int(total/time.Minute) + 1
	if len(warns) < 1 || len(warns) > maxWarns {
		t.Errorf("WARN lines = %d over %v of retries, want between 1 and %d", len(warns), total, maxWarns)
	}
	if len(warns) >= failures {
		t.Errorf("every failure logged at WARN: no rate limit")
	}
	if !strings.Contains(logs, "level=DEBUG") {
		t.Errorf("suppressed repeats should still be visible at DEBUG:\n%s", logs)
	}
	// Backoff unchanged: the waits are the usual exponential schedule, capped at 5 minutes.
	if sleeps[0] != time.Second || sleeps[1] != 2*time.Second {
		t.Errorf("backoff changed: %v", sleeps[:2])
	}
	_ = a
}

// TestUPG3_OtherBadRequestsKeepGenericLog: a different 400 message is not
// reported as an old hub.
func TestUPG3_OtherBadRequestsKeepGenericLog(t *testing.T) {
	logs, _, _ := runHelloLoop(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid schema_version"))
	}, 1)
	if strings.Contains(logs, "older") || strings.Contains(logs, "upgrade the hub") {
		t.Errorf("unrelated error blamed on the hub version:\n%s", logs)
	}
	if len(warnLines(logs, "hello failed")) != 1 {
		t.Errorf("want the generic hello failed WARN:\n%s", logs)
	}
}

func TestUPG3_HubTooOldIsDetectedThroughWrapping(t *testing.T) {
	err := helloRejectedErrorFor(wire.Errorf(wire.ErrBadBatch, 0, "invalid hello body"))
	if !errors.Is(err, wire.ErrBadBatch) {
		t.Errorf("wrapped error must keep the wire sentinel: %v", err)
	}
	if !errors.Is(err, ErrHubRejectedHello) {
		t.Errorf("want ErrHubRejectedHello: %v", err)
	}
	other := wire.Errorf(wire.ErrBadBatch, 0, "invalid schema_version")
	if got := helloRejectedErrorFor(other); got != other {
		t.Errorf("unrelated error must pass through unchanged: %v", got)
	}
}
