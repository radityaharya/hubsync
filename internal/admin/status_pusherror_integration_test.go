//go:build integration

package admin_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/store"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

const (
	peNode    = "store-pe"
	peToken   = "push-error-token-0123456789abcdef"
	peChannel = "trading"
)

func pePush(t *testing.T, hubURL, name string) (int, string) {
	t.Helper()
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	if err := enc.WriteHeader(&wire.Header{
		BatchID: uuid.New(), Node: peNode, Channel: peChannel, SchemaVersion: 1,
		FromNo: 0, ToNo: 1, TxnCount: 1, RowCount: 1,
	}); err != nil {
		t.Fatalf("header: %v", err)
	}
	row := `{"id":1,"name":"` + name + `"}`
	if err := enc.WriteRow(&wire.Row{C: 1, Seq: 1, Origin: peNode, T: "public.items", Op: "I",
		PK: json.RawMessage(`{"id":1}`), Row: json.RawMessage(row)}); err != nil {
		t.Fatalf("row: %v", err)
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, hubURL+"/v1/push?channel="+url.QueryEscape(peChannel), &buf)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+peToken)
	req.Header.Set("X-Node-Id", peNode)
	req.Header.Set("Content-Type", "application/x-ndjson")
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("push: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// TestD037_Status_HubRejectedPushIsFailingUntilPushSucceeds is the D-037.4
// scenario with a real hub: a constraint that exists only on the hub refuses a
// spoke's push; status and the console say failing with the hub's text; after
// the constraint is dropped the next push succeeds and the spoke is in sync.
func TestD037_Status_HubRejectedPushIsFailingUntilPushSucceeds(t *testing.T) {
	ctx := context.Background()
	h := testutil.StartHub(t)
	pool := h.Pool
	dxExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES ('schema_version', '1')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	if err := admin.RegisterNodeWithToken(ctx, pool, peNode, "store", peToken); err != nil {
		t.Fatalf("register: %v", err)
	}
	dxExec(t, pool, `UPDATE hs_node SET status = 'active', schema_version = 1, last_seen = now() WHERE node_id = $1`, peNode)
	dxExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ($1)`, peChannel)
	dxExec(t, pool, `CREATE TABLE public.items (id bigint PRIMARY KEY, name text)`)
	dxExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES ('public.items', $1, 'row', ARRAY['id'])`, peChannel)
	dxExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('public.items', 'store', 'hub')`)
	dxExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ($1, $2, 0)`, peNode, peChannel)
	dxExec(t, pool, `ALTER TABLE public.items ADD CONSTRAINT items_hub_only CHECK (name <> 'private-customer-name')`)

	opt := admin.StatusOptions{Clock: clock.Real{}, CLIVersion: "test"}
	state := func() (admin.StatusSpoke, dto.SpokeRow) {
		t.Helper()
		rep, err := admin.Status(ctx, pool, opt)
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		_, rows, err := store.New(pool, store.Options{Clock: clock.Real{}}).Fleet(ctx)
		if err != nil {
			t.Fatalf("Fleet: %v", err)
		}
		if len(rep.Spokes) != 1 || len(rows) != 1 {
			t.Fatalf("spokes = %d, rows = %d, want 1", len(rep.Spokes), len(rows))
		}
		if rep.Spokes[0].State != rows[0].State || rep.Spokes[0].StateDetail != rows[0].StateDetail {
			t.Fatalf("status %s/%q and console %s/%q disagree",
				rep.Spokes[0].State, rep.Spokes[0].StateDetail, rows[0].State, rows[0].StateDetail)
		}
		return rep.Spokes[0], rows[0]
	}

	if s, _ := state(); s.State != dto.StateInSync {
		t.Fatalf("before any push: state = %s (%s), want in_sync", s.State, s.StateDetail)
	}

	if code, body := pePush(t, h.URL, "private-customer-name"); code != http.StatusUnprocessableEntity {
		t.Fatalf("rejected push = %d: %s", code, body)
	}
	s, row := state()
	if s.State != dto.StateFailing || !strings.Contains(s.StateDetail, "apply_failed") || !strings.Contains(s.StateDetail, "23514") {
		t.Fatalf("after a rejected push: %s / %q, want failing with the hub text", s.State, s.StateDetail)
	}
	if strings.Contains(s.StateDetail+s.LastError+row.StateDetail, "private-customer-name") {
		t.Fatal("row data leaked into status or console text")
	}
	if !strings.Contains(s.LastError, "23514") {
		t.Fatalf("status last_error = %q, want the hub error text", s.LastError)
	}
	if rep, _ := admin.Status(ctx, pool, opt); rep.ExitCode != 2 {
		t.Fatalf("exit code = %d, want 2 (failing is critical)", rep.ExitCode)
	}

	st := store.New(pool, store.Options{Clock: clock.Real{}})
	detail, err := st.SpokeDetail(ctx, peNode)
	if err != nil {
		t.Fatalf("SpokeDetail: %v", err)
	}
	if detail.PushError == nil || detail.PushError.Code != "apply_failed" || detail.PushError.Channel != peChannel ||
		!strings.Contains(detail.PushError.Message, "23514") {
		t.Fatalf("detail.PushError = %+v", detail.PushError)
	}
	page, err := st.Errors(ctx)
	if err != nil {
		t.Fatalf("Errors: %v", err)
	}
	found := false
	for _, g := range page.Groups {
		if g.Kind == "push_rejected" && len(g.Spokes) == 1 && g.Spokes[0] == peNode {
			found = true
		}
	}
	if !found {
		t.Fatalf("errors page has no push_rejected group: %+v", page.Groups)
	}

	// Drop the constraint: the same batch is accepted and the record goes away.
	dxExec(t, pool, `ALTER TABLE public.items DROP CONSTRAINT items_hub_only`)
	if code, body := pePush(t, h.URL, "private-customer-name"); code != http.StatusOK {
		t.Fatalf("push after dropping the constraint = %d: %s", code, body)
	}
	s, _ = state()
	if s.State != dto.StateInSync {
		t.Fatalf("after a successful push: %s (%s), want in_sync", s.State, s.StateDetail)
	}
	detail, err = st.SpokeDetail(ctx, peNode)
	if err != nil {
		t.Fatalf("SpokeDetail: %v", err)
	}
	if detail.PushError != nil {
		t.Fatalf("PushError still set after a successful push: %+v", detail.PushError)
	}
}

func TestD037_Status_PacedFromTelemetry_Integration(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	dxExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES ('schema_version', '13')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	if _, err := admin.RegisterNode(ctx, pool, "hub", "hub", nil); err != nil {
		t.Fatalf("hub node: %v", err)
	}
	recent := t0.Add(-5 * time.Second)
	dxAddNode(t, pool, "store-paced", "active", &recent)
	dxAddNode(t, pool, "store-calm", "active", &recent)
	at := t0.Add(-10 * time.Second).Format(time.RFC3339)
	dxExec(t, pool, `INSERT INTO hs_meta (key, value) VALUES
		('telemetry:store-paced', $1), ('telemetry:store-calm', $2)`,
		`{"at":"`+at+`","paced_seconds":14,"attempts_total":100,"retries_total":9}`,
		`{"at":"`+at+`","paced_seconds":0}`)

	rep, err := admin.Status(ctx, pool, admin.StatusOptions{Clock: fc, CLIVersion: "test"})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	got := map[string]admin.StatusSpoke{}
	for _, s := range rep.Spokes {
		got[s.ID] = s
	}
	if p := got["store-paced"]; p.State != dto.StatePaced || !strings.Contains(p.StateDetail, "14s") {
		t.Errorf("store-paced = %s / %q, want paced with 14s", p.State, p.StateDetail)
	}
	if c := got["store-calm"]; c.State != dto.StateInSync {
		t.Errorf("store-calm = %s, want in_sync", c.State)
	}
	if rep.Spokes[0].ID != "store-paced" {
		t.Errorf("paced spoke not sorted before in_sync: %+v", rep.Spokes)
	}
	d, err := store.New(pool, store.Options{Clock: fc}).SpokeDetail(ctx, "store-paced")
	if err != nil {
		t.Fatalf("SpokeDetail: %v", err)
	}
	if d.RetryRate == nil || *d.RetryRate != 0.09 || d.PacedSeconds == nil || *d.PacedSeconds != 14 {
		t.Errorf("detail retry/paced = %v/%v, want 0.09/14", d.RetryRate, d.PacedSeconds)
	}
}
