//go:build integration

package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/google/uuid"

	"hubsync/internal/wire"
)

func pushBatchBody(t *testing.T, headerNode, headerChannel string, rows ...wire.Row) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	if err := enc.WriteHeader(&wire.Header{
		BatchID:       uuid.New(),
		Node:          headerNode,
		Channel:       headerChannel,
		SchemaVersion: 1,
		FromNo:        0,
		ToNo:          1,
		TxnCount:      1,
		RowCount:      len(rows),
	}); err != nil {
		t.Fatalf("write header: %v", err)
	}
	for i := range rows {
		if err := enc.WriteRow(&rows[i]); err != nil {
			t.Fatalf("write row %d: %v", i, err)
		}
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	return buf.Bytes()
}

func pushOwnershipRow(seq int64, origin, table, pk, row string) wire.Row {
	return wire.Row{
		C:      1,
		Seq:    seq,
		Origin: origin,
		T:      table,
		Op:     "I",
		PK:     json.RawMessage(pk),
		Row:    json.RawMessage(row),
	}
}

func pushPostAnyNode(t *testing.T, env *pushIntegrationEnv, nodeID string, body []byte) (int, wire.Envelope, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost,
		env.hub.URL+"/v1/push?channel="+url.QueryEscape(pushChannel), bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+env.token)
	req.Header.Set("X-Node-Id", nodeID)
	req.Header.Set("Content-Type", "application/x-ndjson")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("push request: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw := make([]byte, 0)
	buf := make([]byte, 4096)
	for {
		n, rerr := resp.Body.Read(buf)
		raw = append(raw, buf[:n]...)
		if rerr != nil {
			break
		}
	}
	var envl wire.Envelope
	if resp.StatusCode != http.StatusOK {
		if err := json.Unmarshal(raw, &envl); err != nil {
			t.Fatalf("decode error envelope %q: %v", raw, err)
		}
	}
	return resp.StatusCode, envl, raw
}

func pushErrorRecordRaw(t *testing.T, env *pushIntegrationEnv, key string) (string, bool) {
	t.Helper()
	var raw string
	err := env.hub.Pool.QueryRow(context.Background(), `SELECT value FROM hs_meta WHERE key = $1`, key).Scan(&raw)
	if err != nil {
		if strings.Contains(err.Error(), "no rows") {
			return "", false
		}
		t.Fatalf("read %s: %v", key, err)
	}
	return raw, true
}

func pushRejectedCount(t *testing.T, env *pushIntegrationEnv, reason string) string {
	t.Helper()
	return pushMetric(t, env, `hubsync_rows_rejected_total{channel="trading",reason="`+reason+`"}`)
}

// Forged origin: a spoke cannot claim a row originated at another node.
// The whole batch is rejected, nothing is applied, the rejection is counted
// and the node's push_error record names bad_batch.
func TestPush_ForgedOriginRejected(t *testing.T) {
	env := newPushIntegrationEnv(t)
	pushExec(t, env.hub, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('store-victim', 'store', 'active')`)
	body := pushBatchBody(t, pushNodeID, pushChannel,
		pushOwnershipRow(1, "store-victim", "public.items", `{"id":1}`, `{"id":1,"name":"forged"}`))

	status, envl, raw := pushPostAnyNode(t, env, pushNodeID, body)
	if status != http.StatusBadRequest || envl.Error.Code != "bad_batch" {
		t.Fatalf("push = %d %s, want 400 bad_batch: %s", status, envl.Error.Code, raw)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM public.items`); got != 0 {
		t.Fatalf("public.items rows = %d, want 0 (no partial apply)", got)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM hs_applied_batch`); got != 0 {
		t.Fatalf("hs_applied_batch rows = %d, want 0", got)
	}
	if got := pushRejectedCount(t, env, "origin_mismatch"); got != "1" {
		t.Fatalf("hubsync_rows_rejected_total origin_mismatch = %q, want 1", got)
	}
	rec, ok := pushErrorRecordRaw(t, env, "push_error:"+pushNodeID)
	if !ok {
		t.Fatal("push_error record not written for rejected forged origin")
	}
	if !strings.Contains(rec, `"code":"bad_batch"`) || !strings.Contains(rec, "origin") {
		t.Fatalf("push_error record = %s, want bad_batch naming origin", rec)
	}
	if strings.Contains(rec, "forged") {
		t.Fatalf("row data leaked into push_error: %s", rec)
	}
}

// Unknown origin: a row claiming a node the hub has never heard of is also
// rejected as origin_mismatch rather than silently relayed nowhere.
func TestPush_UnknownOriginRejected(t *testing.T) {
	env := newPushIntegrationEnv(t)
	body := pushBatchBody(t, pushNodeID, pushChannel,
		pushOwnershipRow(1, "store-ghost", "public.items", `{"id":1}`, `{"id":1,"name":"ghost"}`))

	status, envl, raw := pushPostAnyNode(t, env, pushNodeID, body)
	if status != http.StatusBadRequest || envl.Error.Code != "bad_batch" {
		t.Fatalf("push = %d %s, want 400 bad_batch: %s", status, envl.Error.Code, raw)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM public.items`); got != 0 {
		t.Fatalf("public.items rows = %d, want 0", got)
	}
	if got := pushRejectedCount(t, env, "origin_mismatch"); got != "1" {
		t.Fatalf("hubsync_rows_rejected_total origin_mismatch = %q, want 1", got)
	}
}

// A batch mixing a good row and a forged row rejects every row.
func TestPush_OriginMismatchRejectsWholeBatch(t *testing.T) {
	env := newPushIntegrationEnv(t)
	body := pushBatchBody(t, pushNodeID, pushChannel,
		pushOwnershipRow(1, pushNodeID, "public.items", `{"id":1}`, `{"id":1,"name":"good"}`),
		pushOwnershipRow(2, "store-victim", "public.items", `{"id":2}`, `{"id":2,"name":"forged"}`))

	status, envl, raw := pushPostAnyNode(t, env, pushNodeID, body)
	if status != http.StatusBadRequest || envl.Error.Code != "bad_batch" {
		t.Fatalf("push = %d %s, want 400 bad_batch: %s", status, envl.Error.Code, raw)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM public.items`); got != 0 {
		t.Fatalf("public.items rows = %d, want 0 (no partial apply)", got)
	}
	if got := pushRejectedCount(t, env, "origin_mismatch"); got != "1" {
		t.Fatalf("hubsync_rows_rejected_total origin_mismatch = %q, want 1", got)
	}
}

// Cross-store overwrite: a table with owner_key accepts rows only when the
// owner column matches the pushing node's owner_id (hs_node.owner_id defaults
// to node_id). A mismatched row rejects the whole batch and never overwrites
// another store's row.
func TestPush_OwnerViolationRejectedAndCrossStoreOverwriteBlocked(t *testing.T) {
	env := newPushIntegrationEnv(t)
	pushExec(t, env.hub, `CREATE TABLE public.store_sale (
		site_id text NOT NULL, sale_id bigint NOT NULL, total int NOT NULL,
		PRIMARY KEY (site_id, sale_id))`)
	pushExec(t, env.hub, `INSERT INTO public.store_sale VALUES ('store2', 1, 100)`)
	pushExec(t, env.hub, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols, owner_key)
		VALUES ('public.store_sale', $1, 'row', ARRAY['site_id','sale_id'], 'site_id')`, pushChannel)
	pushExec(t, env.hub, `INSERT INTO hs_route (table_name, from_group, to_group)
		VALUES ('public.store_sale', 'store', 'hub')`)

	// store1 authenticates, its owner_id defaults to store1, but the row claims
	// store2's key space.
	forged := pushBatchBody(t, pushNodeID, pushChannel,
		pushOwnershipRow(1, pushNodeID, "public.store_sale",
			`{"site_id":"store2","sale_id":1}`, `{"site_id":"store2","sale_id":1,"total":999}`))
	status, envl, raw := pushPostAnyNode(t, env, pushNodeID, forged)
	if status != http.StatusBadRequest || envl.Error.Code != "bad_batch" {
		t.Fatalf("owner violation push = %d %s, want 400 bad_batch: %s", status, envl.Error.Code, raw)
	}
	if got := pushCount(t, env.hub, `SELECT total FROM public.store_sale WHERE site_id = 'store2' AND sale_id = 1`); got != 100 {
		t.Fatalf("store2 row total = %d, want 100 (not overwritten)", got)
	}
	if got := pushRejectedCount(t, env, "owner_violation"); got != "1" {
		t.Fatalf("hubsync_rows_rejected_total owner_violation = %q, want 1", got)
	}
	rec, ok := pushErrorRecordRaw(t, env, "push_error:"+pushNodeID)
	if !ok || !strings.Contains(rec, `"code":"bad_batch"`) || !strings.Contains(rec, "owner") {
		t.Fatalf("push_error record = %q, want bad_batch naming owner", rec)
	}
	if strings.Contains(rec, "store2") {
		t.Fatalf("row data leaked into push_error: %s", rec)
	}

	// A matching owner applies normally.
	good := pushBatchBody(t, pushNodeID, pushChannel,
		pushOwnershipRow(1, pushNodeID, "public.store_sale",
			`{"site_id":"store1","sale_id":1}`, `{"site_id":"store1","sale_id":1,"total":50}`))
	if status, envl, raw := pushPostAnyNode(t, env, pushNodeID, good); status != http.StatusOK {
		t.Fatalf("matching owner push = %d %s: %s", status, envl.Error.Code, raw)
	}
	if got := pushCount(t, env.hub, `SELECT total FROM public.store_sale WHERE site_id = 'store1' AND sale_id = 1`); got != 50 {
		t.Fatalf("store1 row total = %d, want 50", got)
	}

	// owner_id can differ from node_id; matching owner_id is accepted.
	pushExec(t, env.hub, `UPDATE hs_node SET owner_id = 'store-A' WHERE node_id = $1`, pushNodeID)
	ownerA := pushBatchBody(t, pushNodeID, pushChannel,
		pushOwnershipRow(1, pushNodeID, "public.store_sale",
			`{"site_id":"store-A","sale_id":1}`, `{"site_id":"store-A","sale_id":1,"total":75}`))
	if status, envl, raw := pushPostAnyNode(t, env, pushNodeID, ownerA); status != http.StatusOK {
		t.Fatalf("owner_id matching push = %d %s: %s", status, envl.Error.Code, raw)
	}
	nowForbidden := pushBatchBody(t, pushNodeID, pushChannel,
		pushOwnershipRow(1, pushNodeID, "public.store_sale",
			`{"site_id":"store1","sale_id":2}`, `{"site_id":"store1","sale_id":2,"total":1}`))
	if status, envl, _ := pushPostAnyNode(t, env, pushNodeID, nowForbidden); status != http.StatusBadRequest || envl.Error.Code != "bad_batch" {
		t.Fatalf("node_id-only owner push = %d %s, want 400 bad_batch", status, envl.Error.Code)
	}
}

// Unrouted skips are still acknowledged, and the hub leaves a push_skipped
// record for the console until a later push from the node has no skipped rows.
func TestPush_UnroutedWritesSkippedRecord(t *testing.T) {
	env := newPushIntegrationEnv(t)
	pushExec(t, env.hub, `CREATE TABLE public.local_only (id bigint PRIMARY KEY, name text)`)
	pushExec(t, env.hub, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.local_only', $1, 'row', ARRAY['id'])`, pushChannel)
	pushExec(t, env.hub, `INSERT INTO hs_route (table_name, from_group, to_group)
		VALUES ('public.local_only', 'hub', 'store')`)

	body := pushBatchBody(t, pushNodeID, pushChannel,
		pushOwnershipRow(1, pushNodeID, "public.local_only", `{"id":1}`, `{"id":1,"name":"x"}`))
	status, envl, raw := pushPostAnyNode(t, env, pushNodeID, body)
	if status != http.StatusOK {
		t.Fatalf("unrouted push = %d %s: %s", status, envl.Error.Code, raw)
	}
	rec, ok := pushErrorRecordRaw(t, env, "push_skipped:"+pushNodeID)
	if !ok {
		t.Fatal("push_skipped:store1 record missing after unrouted rows were skipped")
	}
	for _, want := range []string{`"code":"unrouted_rows"`, `"channel":"trading"`, `"rows":1`, `"public.local_only"`} {
		if !strings.Contains(rec, want) {
			t.Fatalf("push_skipped record = %s, want %s", rec, want)
		}
	}
	if got := pushMetric(t, env, `hubsync_rows_skipped_total{channel="trading",reason="no_route",table="public.local_only"}`); got != "1" {
		t.Fatalf("rows_skipped_total = %q, want 1", got)
	}

	// The next clean push clears the indicator.
	if status, envl, raw := pushPostAnyNode(t, env, pushNodeID, pushValidBody(t)); status != http.StatusOK {
		t.Fatalf("clean push = %d %s: %s", status, envl.Error.Code, raw)
	}
	if rec, ok := pushErrorRecordRaw(t, env, "push_skipped:"+pushNodeID); ok {
		t.Fatalf("push_skipped record still present after a clean push: %s", rec)
	}
}
