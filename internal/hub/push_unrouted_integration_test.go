//go:build integration

package hub_test

import (
	"net/http"
	"strings"
	"testing"
)

// D-037.1: the hub is the enforcement point. A push of a table with no
// store->hub route answers 200 applied, writes nothing and counts the skip.
func TestPush_UnroutedTableSkippedAndAcked(t *testing.T) {
	env := newPushIntegrationEnv(t)
	pushExec(t, env.hub, `CREATE TABLE public.local_only (id bigint PRIMARY KEY, name text)`)
	pushExec(t, env.hub, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.local_only', $1, 'row', ARRAY['id'])`, pushChannel)
	// routed hub->store only: hub-owned, a spoke's push of it is skipped too.
	pushExec(t, env.hub, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('public.local_only', 'hub', 'store')`)
	body := pushBuildBody(t, pushNodeID, pushChannel, pushNodeID, "public.local_only",
		`{"id":1}`, `{"id":1,"name":"widget"}`)

	status, result, _, raw := pushPostResult(t, env, body)
	if status != http.StatusOK || result != "applied" {
		t.Fatalf("push = (%d, %q), want (200, applied): %s", status, result, raw)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM public.local_only`); got != 0 {
		t.Fatalf("public.local_only rows = %d, want 0 (no store->hub route)", got)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM hs_applied_batch WHERE peer = $1`, pushNodeID); got != 1 {
		t.Fatalf("hs_applied_batch rows = %d, want 1 (batch acked)", got)
	}
	if got := pushMetric(t, env, `hubsync_rows_skipped_total{channel="trading",reason="no_route",table="public.local_only"}`); got != "1" {
		t.Fatalf("hubsync_rows_skipped_total = %q, want 1", got)
	}
}

func TestPush_RoutedTableStillApplied(t *testing.T) {
	env := newPushIntegrationEnv(t)
	status, result, _, raw := pushPostResult(t, env, pushValidBody(t))
	if status != http.StatusOK || result != "applied" {
		t.Fatalf("push = (%d, %q), want (200, applied): %s", status, result, raw)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM public.items`); got != 1 {
		t.Fatalf("public.items rows = %d, want 1", got)
	}
}

func pushMetric(t *testing.T, env *pushIntegrationEnv, series string) string {
	t.Helper()
	resp, err := http.Get(env.hub.AdminURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var sb strings.Builder
	buf := make([]byte, 64<<10)
	for {
		n, err := resp.Body.Read(buf)
		sb.Write(buf[:n])
		if err != nil {
			break
		}
	}
	for _, line := range strings.Split(sb.String(), "\n") {
		if strings.HasPrefix(line, series+" ") {
			return strings.TrimSpace(strings.TrimPrefix(line, series+" "))
		}
	}
	return ""
}
