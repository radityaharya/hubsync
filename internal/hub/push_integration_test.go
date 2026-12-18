//go:build integration

package hub_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/google/uuid"

	"hubsync/internal/admin"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

const (
	pushNodeID  = "store1"
	pushToken   = "integration-push-token-0123456789"
	pushChannel = "trading"
)

var pushBatchID = uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f")

type pushIntegrationEnv struct {
	hub   *testutil.Hub
	token string
}

func newPushIntegrationEnv(t *testing.T) *pushIntegrationEnv {
	t.Helper()
	h := testutil.StartHub(t)
	ctx := context.Background()
	if err := admin.RegisterNodeWithToken(ctx, h.Pool, pushNodeID, "store", pushToken); err != nil {
		t.Fatalf("register node: %v", err)
	}
	pushExec(t, h, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, pushNodeID)
	pushExec(t, h, `INSERT INTO hs_channel (channel) VALUES ($1)`, pushChannel)
	pushExec(t, h, `CREATE TABLE public.items (id bigint PRIMARY KEY, name text)`)
	pushExec(t, h, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.items', $1, 'row', ARRAY['id'])`, pushChannel)
	// D-037.1: the hub applies a pushed row only for a table routed store->hub.
	pushExec(t, h, `INSERT INTO hs_route (table_name, from_group, to_group) VALUES ('public.items', 'store', 'hub')`)
	return &pushIntegrationEnv{hub: h, token: pushToken}
}

func pushExec(t *testing.T, h *testutil.Hub, query string, args ...any) {
	t.Helper()
	if _, err := h.Pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func pushCount(t *testing.T, h *testutil.Hub, query string, args ...any) int {
	t.Helper()
	var n int
	if err := h.Pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

func pushBuildBody(t *testing.T, headerNode, headerChannel, rowNode, rowTable, pk, row string) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	h := wire.Header{
		BatchID:       pushBatchID,
		Node:          headerNode,
		Channel:       headerChannel,
		SchemaVersion: 1,
		FromNo:        0,
		ToNo:          1,
		TxnCount:      1,
		RowCount:      1,
	}
	if err := enc.WriteHeader(&h); err != nil {
		t.Fatalf("write header: %v", err)
	}
	if err := enc.WriteRow(&wire.Row{
		C:      1,
		Seq:    1,
		Origin: rowNode,
		T:      rowTable,
		Op:     "I",
		PK:     json.RawMessage(pk),
		Row:    json.RawMessage(row),
	}); err != nil {
		t.Fatalf("write row: %v", err)
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	return buf.Bytes()
}

func pushValidBody(t *testing.T) []byte {
	t.Helper()
	return pushBuildBody(t, pushNodeID, pushChannel, pushNodeID, "public.items",
		`{"id":1}`, `{"id":1,"name":"widget"}`)
}

func pushResult(t *testing.T, body []byte) string {
	t.Helper()
	var resp struct {
		Result string `json:"result"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("decode result %q: %v", body, err)
	}
	return resp.Result
}

func pushPostResult(t *testing.T, env *pushIntegrationEnv, body []byte) (int, string, wire.Envelope, []byte) {
	t.Helper()
	client := &http.Client{Timeout: 10 * time.Second}
	req, err := http.NewRequest(http.MethodPost,
		env.hub.URL+"/v1/push?channel="+url.QueryEscape(pushChannel), bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+env.token)
	req.Header.Set("X-Node-Id", pushNodeID)
	req.Header.Set("Content-Type", "application/x-ndjson")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("push request: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if resp.StatusCode == http.StatusOK {
		return resp.StatusCode, pushResult(t, raw), wire.Envelope{}, raw
	}
	var envl wire.Envelope
	if err := json.Unmarshal(raw, &envl); err != nil {
		t.Fatalf("decode error envelope %q: %v", raw, err)
	}
	return resp.StatusCode, "", envl, raw
}

func TestPush_AppliesBatchOnHub(t *testing.T) {
	env := newPushIntegrationEnv(t)
	body := pushValidBody(t)

	status, result, _, raw := pushPostResult(t, env, body)
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", status, raw)
	}
	if result != "applied" {
		t.Fatalf("result = %q, want applied", result)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM public.items WHERE id = 1 AND name = 'widget'`); got != 1 {
		t.Fatalf("public.items matching row = %d, want 1", got)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM public.items`); got != 1 {
		t.Fatalf("public.items rows = %d, want 1", got)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM hs_applied_batch WHERE peer = $1 AND batch_id = $2`,
		pushNodeID, pushBatchID); got != 1 {
		t.Fatalf("hs_applied_batch rows = %d, want 1", got)
	}
}

func TestPush_DuplicateIsIdempotent(t *testing.T) {
	env := newPushIntegrationEnv(t)
	body := pushValidBody(t)

	status, result, _, raw := pushPostResult(t, env, body)
	if status != http.StatusOK || result != "applied" {
		t.Fatalf("first push = (%d, %q), want (200, applied): %s", status, result, raw)
	}
	status, result, _, raw = pushPostResult(t, env, body)
	if status != http.StatusOK || result != "duplicate" {
		t.Fatalf("second push = (%d, %q), want (200, duplicate): %s", status, result, raw)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM public.items WHERE id = 1 AND name = 'widget'`); got != 1 {
		t.Fatalf("public.items matching row = %d, want 1", got)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM hs_applied_batch WHERE peer = $1 AND batch_id = $2`,
		pushNodeID, pushBatchID); got != 1 {
		t.Fatalf("hs_applied_batch rows = %d, want 1", got)
	}
}

func TestPush_UnknownColumn409(t *testing.T) {
	env := newPushIntegrationEnv(t)
	body := pushBuildBody(t, pushNodeID, pushChannel, pushNodeID, "public.items",
		`{"id":1}`, `{"id":1,"name":"widget","ghost":"x"}`)

	status, _, envl, raw := pushPostResult(t, env, body)
	if status != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %s", status, raw)
	}
	if envl.Error.Code != "schema_mismatch" {
		t.Fatalf("code = %q, want schema_mismatch", envl.Error.Code)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM public.items`); got != 0 {
		t.Fatalf("public.items rows = %d, want 0", got)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM hs_applied_batch`); got != 0 {
		t.Fatalf("hs_applied_batch rows = %d, want 0", got)
	}
}

// A spoke being loaded may still have unpushed local writes to shared tables;
// its loader drains them before taking the snapshot, so /v1/push is accepted
// while the node is needs_load or loading.
func TestPush_NeedsLoadOrLoadingAccepted(t *testing.T) {
	for _, nodeStatus := range []string{"needs_load", "loading"} {
		t.Run(nodeStatus, func(t *testing.T) {
			env := newPushIntegrationEnv(t)
			pushExec(t, env.hub, `UPDATE hs_node SET status = $2 WHERE node_id = $1`, pushNodeID, nodeStatus)
			body := pushValidBody(t)

			status, result, _, raw := pushPostResult(t, env, body)
			if status != http.StatusOK || result != "applied" {
				t.Fatalf("push while %s = (%d, %q), want (200, applied): %s", nodeStatus, status, result, raw)
			}
			if got := pushCount(t, env.hub, `SELECT count(*) FROM public.items WHERE id = 1 AND name = 'widget'`); got != 1 {
				t.Fatalf("public.items matching row = %d, want 1", got)
			}
			if got := pushCount(t, env.hub, `SELECT count(*) FROM hs_applied_batch WHERE peer = $1 AND batch_id = $2`,
				pushNodeID, pushBatchID); got != 1 {
				t.Fatalf("hs_applied_batch rows = %d, want 1", got)
			}
		})
	}
}

func TestPush_WrongNodeHeader400(t *testing.T) {
	env := newPushIntegrationEnv(t)
	body := pushBuildBody(t, "store2", pushChannel, "store2", "public.items",
		`{"id":1}`, `{"id":1,"name":"widget"}`)

	status, _, envl, raw := pushPostResult(t, env, body)
	if status != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", status, raw)
	}
	if envl.Error.Code != "bad_batch" {
		t.Fatalf("code = %q, want bad_batch", envl.Error.Code)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM public.items`); got != 0 {
		t.Fatalf("public.items rows = %d, want 0", got)
	}
}

func TestPush_CutBodyThenResendApplies(t *testing.T) {
	env := newPushIntegrationEnv(t)
	full := pushValidBody(t)
	headerEnd := bytes.IndexByte(full, '\n') + 1
	if headerEnd <= 0 || headerEnd+10 >= len(full) {
		t.Fatalf("unexpected body shape: %d bytes", len(full))
	}
	prefix := full[:headerEnd+10]

	u, err := url.Parse(env.hub.URL)
	if err != nil {
		t.Fatalf("parse hub url: %v", err)
	}
	conn, err := net.Dial("tcp", u.Host)
	if err != nil {
		t.Fatalf("dial hub: %v", err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	var req bytes.Buffer
	fmt.Fprintf(&req, "POST /v1/push?channel=%s HTTP/1.1\r\n", pushChannel)
	fmt.Fprintf(&req, "Host: %s\r\n", u.Host)
	fmt.Fprintf(&req, "Authorization: Bearer %s\r\n", env.token)
	fmt.Fprintf(&req, "X-Node-Id: %s\r\n", pushNodeID)
	fmt.Fprintf(&req, "Content-Type: application/x-ndjson\r\n")
	fmt.Fprintf(&req, "Content-Length: %d\r\n", len(full))
	fmt.Fprintf(&req, "Connection: close\r\n\r\n")
	if _, err := conn.Write(req.Bytes()); err != nil {
		t.Fatalf("write request headers: %v", err)
	}
	if _, err := conn.Write(prefix); err != nil {
		t.Fatalf("write partial body: %v", err)
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		if err := tc.CloseWrite(); err != nil {
			t.Fatalf("close write side: %v", err)
		}
	}

	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatalf("read cut response: %v", err)
	}
	cutBody, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read cut response body: %v", err)
	}
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("cut body status = %d, want 503: %s", resp.StatusCode, cutBody)
	}
	var envl wire.Envelope
	if err := json.Unmarshal(cutBody, &envl); err != nil {
		t.Fatalf("decode cut error envelope %q: %v", cutBody, err)
	}
	if envl.Error.Code != "unavailable" {
		t.Fatalf("cut body code = %q, want unavailable", envl.Error.Code)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM public.items`); got != 0 {
		t.Fatalf("public.items after cut = %d, want 0", got)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM hs_applied_batch`); got != 0 {
		t.Fatalf("hs_applied_batch after cut = %d, want 0", got)
	}

	status, result, _, raw := pushPostResult(t, env, full)
	if status != http.StatusOK || result != "applied" {
		t.Fatalf("resend = (%d, %q), want (200, applied): %s", status, result, raw)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM public.items WHERE id = 1 AND name = 'widget'`); got != 1 {
		t.Fatalf("public.items after resend = %d, want 1", got)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM hs_applied_batch WHERE peer = $1 AND batch_id = $2`,
		pushNodeID, pushBatchID); got != 1 {
		t.Fatalf("hs_applied_batch after resend = %d, want 1", got)
	}
}
