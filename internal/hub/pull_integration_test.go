//go:build integration

package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"hubsync/internal/admin"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

const (
	pullITNode1  = "store1"
	pullITNode2  = "store2"
	pullITToken1 = "pull-it-token-store1-0123456789"
	pullITToken2 = "pull-it-token-store2-0123456789"
)

type pullITEnv struct {
	hub *testutil.Hub
}

func newPullITEnv(t *testing.T) *pullITEnv {
	t.Helper()
	return newPullITEnvOnHub(t, testutil.StartHub(t))
}

func newPullITEnvOnHub(t *testing.T, h *testutil.Hub) *pullITEnv {
	t.Helper()
	ctx := context.Background()
	if err := admin.RegisterNodeWithToken(ctx, h.Pool, pullITNode1, "store", pullITToken1); err != nil {
		t.Fatalf("register store1: %v", err)
	}
	if err := admin.RegisterNodeWithToken(ctx, h.Pool, pullITNode2, "store", pullITToken2); err != nil {
		t.Fatalf("register store2: %v", err)
	}
	pushExec(t, h, `UPDATE hs_node SET status = 'active' WHERE node_id IN ($1, $2)`, pullITNode1, pullITNode2)
	pushExec(t, h, `INSERT INTO hs_meta (key, value) VALUES ('schema_version', '7')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	pushExec(t, h, `INSERT INTO hs_channel (channel, priority) VALUES ('catalog', 10)`)
	pushExec(t, h, `CREATE TABLE public.product (id int PRIMARY KEY, name text NOT NULL)`)
	pushExec(t, h, `CREATE TABLE public.price (id int PRIMARY KEY, store_id text NOT NULL, amount int NOT NULL)`)
	pushExec(t, h, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
		('public.product', 'catalog', 'row', ARRAY['id']),
		('public.price', 'catalog', 'row', ARRAY['id'])`)
	pushExec(t, h, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr) VALUES
		('public.product', 'hub', 'store', NULL),
		('public.price', 'hub', 'store', 'o.row_data->>''store_id'' = :target')`)
	installer := admin.NewCaptureInstaller(h.Pool)
	if err := installer.Install(ctx, "public.product"); err != nil {
		t.Fatalf("install product capture: %v", err)
	}
	if err := installer.Install(ctx, "public.price"); err != nil {
		t.Fatalf("install price capture: %v", err)
	}
	return &pullITEnv{hub: h}
}

func pullITExecTx(t *testing.T, env *pullITEnv, stmts ...string) {
	t.Helper()
	ctx := context.Background()
	tx, err := env.hub.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, stmt := range stmts {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			t.Fatalf("exec %q: %v", stmt, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

func pullITDo(t *testing.T, method, path string, node, token string, accept string, body []byte) *http.Response {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, path, rdr)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", node)
	if accept != "" {
		req.Header.Set("Accept-Encoding", accept)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	client := &http.Client{
		Timeout:   15 * time.Second,
		Transport: &http.Transport{DisableCompression: true},
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	return resp
}

func pullITDecode(t *testing.T, resp *http.Response) (*wire.Header, []wire.Row) {
	t.Helper()
	defer func() { _ = resp.Body.Close() }()
	enc, err := wire.ParseEncoding(resp.Header.Get("Content-Encoding"))
	if err != nil {
		t.Fatalf("Content-Encoding %q: %v", resp.Header.Get("Content-Encoding"), err)
	}
	dr, err := wire.NewDecompressReader(resp.Body, enc)
	if err != nil {
		t.Fatalf("decompress: %v", err)
	}
	defer func() { _ = dr.Close() }()
	dec := wire.NewDecoder(dr)
	hdr, err := dec.Header()
	if err != nil {
		t.Fatalf("decode header: %v", err)
	}
	var rows []wire.Row
	for {
		r, err := dec.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode row: %v", err)
		}
		rows = append(rows, *r)
	}
	return hdr, rows
}

func pullITRowSet(t *testing.T, rows []wire.Row) map[string]bool {
	t.Helper()
	out := make(map[string]bool, len(rows))
	for _, r := range rows {
		var m map[string]json.RawMessage
		if err := json.Unmarshal(r.PK, &m); err != nil {
			t.Fatalf("decode pk %s: %v", r.PK, err)
		}
		out[r.T+"#"+string(m["id"])] = true
	}
	return out
}

func pullITAck(t *testing.T, env *pullITEnv, node, token string, id uuid.UUID, result string) (int, []byte) {
	t.Helper()
	payload, err := json.Marshal(struct {
		BatchID string `json:"batch_id"`
		Result  string `json:"result"`
	}{BatchID: id.String(), Result: result})
	if err != nil {
		t.Fatalf("marshal ack: %v", err)
	}
	resp := pullITDo(t, http.MethodPost, env.hub.URL+"/v1/ack", node, token, "", payload)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read ack response: %v", err)
	}
	return resp.StatusCode, body
}

func TestPull_HubStreamsRoutedBatchAndAck(t *testing.T) {
	env := newPullITEnv(t)
	ctx := context.Background()
	tx1, err := env.hub.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin product txn: %v", err)
	}
	if _, err := tx1.Exec(ctx, `INSERT INTO public.product (id, name) VALUES (1, 'p1'), (2, 'p2')`); err != nil {
		_ = tx1.Rollback(ctx)
		t.Fatalf("insert products: %v", err)
	}
	if err := tx1.Commit(ctx); err != nil {
		t.Fatalf("commit products: %v", err)
	}
	if _, err := env.hub.Pool.Exec(ctx,
		`INSERT INTO public.price (id, store_id, amount) VALUES (10, 'store1', 100), (12, 'store1', 300)`); err != nil {
		t.Fatalf("insert store1 prices: %v", err)
	}
	if _, err := env.hub.Pool.Exec(ctx,
		`INSERT INTO public.price (id, store_id, amount) VALUES (11, 'store2', 200)`); err != nil {
		t.Fatalf("insert store2 price: %v", err)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM hs_outbox`); got != 5 {
		t.Fatalf("hub hs_outbox rows = %d, want 5", got)
	}

	pullURL := env.hub.URL + "/v1/pull?channel=" + url.QueryEscape("catalog")
	resp := pullITDo(t, http.MethodGet, pullURL, pullITNode1, pullITToken1, "zstd, gzip", nil)
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		t.Fatalf("pull status = %d, want 200: %s", resp.StatusCode, body)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/x-ndjson" {
		t.Errorf("Content-Type = %q, want application/x-ndjson", ct)
	}
	if ce := resp.Header.Get("Content-Encoding"); ce != "zstd" {
		t.Errorf("Content-Encoding = %q, want zstd", ce)
	}
	hdr1, rows1 := pullITDecode(t, resp)
	if hdr1.Node != "hub" {
		t.Errorf("header node = %q, want hub", hdr1.Node)
	}
	if hdr1.Channel != "catalog" {
		t.Errorf("header channel = %q, want catalog", hdr1.Channel)
	}
	if hdr1.SchemaVersion != 7 {
		t.Errorf("header schema_version = %d, want 7", hdr1.SchemaVersion)
	}
	if hdr1.TxnCount != 3 || hdr1.RowCount != 4 {
		t.Errorf("header txn_count=%d row_count=%d, want 3/4", hdr1.TxnCount, hdr1.RowCount)
	}
	if len(rows1) != 4 {
		t.Fatalf("store1 rows = %d, want 4", len(rows1))
	}
	got1 := pullITRowSet(t, rows1)
	want1 := map[string]bool{
		"public.product#1": true,
		"public.product#2": true,
		"public.price#10":  true,
		"public.price#12":  true,
	}
	if len(got1) != len(want1) {
		t.Fatalf("store1 row set = %v, want %v", got1, want1)
	}
	for k := range want1 {
		if !got1[k] {
			t.Fatalf("store1 missing %s: %v", k, got1)
		}
	}
	if got1["public.price#11"] {
		t.Fatalf("store1 received store2 price: %v", got1)
	}

	// Repeat GET while unacked returns the same batch, here negotiated as gzip.
	resp = pullITDo(t, http.MethodGet, pullURL, pullITNode1, pullITToken1, "gzip", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("repeat pull status = %d, want 200", resp.StatusCode)
	}
	if ce := resp.Header.Get("Content-Encoding"); ce != "gzip" {
		t.Errorf("repeat Content-Encoding = %q, want gzip", ce)
	}
	hdr2, rows2 := pullITDecode(t, resp)
	if hdr2.BatchID != hdr1.BatchID {
		t.Fatalf("repeat batch id = %s, want same %s", hdr2.BatchID, hdr1.BatchID)
	}
	if len(rows2) != len(rows1) {
		t.Fatalf("repeat rows = %d, want %d", len(rows2), len(rows1))
	}

	status, body := pullITAck(t, env, pullITNode1, pullITToken1, hdr1.BatchID, "applied")
	if status != http.StatusOK {
		t.Fatalf("ack status = %d, want 200: %s", status, body)
	}
	var ackResp struct {
		Result string `json:"result"`
	}
	if err := json.Unmarshal(body, &ackResp); err != nil {
		t.Fatalf("decode ack response %q: %v", body, err)
	}
	if ackResp.Result != "ok" {
		t.Errorf("ack result = %q, want ok", ackResp.Result)
	}
	if got := pushCount(t, env.hub,
		`SELECT count(*) FROM hs_batch WHERE batch_id = $1 AND status = 'acked'`, hdr1.BatchID); got != 1 {
		t.Fatalf("batch not acked in hs_batch")
	}
	if got := pushCount(t, env.hub,
		`SELECT count(*) FROM hs_cursor WHERE peer = $1 AND channel = 'catalog' AND acked_no = $2`,
		pullITNode1, hdr1.ToNo); got != 1 {
		t.Fatalf("hub cursor for store1 not advanced to %d", hdr1.ToNo)
	}
	// Ack is idempotent.
	if status, body := pullITAck(t, env, pullITNode1, pullITToken1, hdr1.BatchID, "duplicate"); status != http.StatusOK {
		t.Fatalf("idempotent ack status = %d, want 200: %s", status, body)
	}
	// Nothing pending after ack.
	resp = pullITDo(t, http.MethodGet, pullURL, pullITNode1, pullITToken1, "zstd", nil)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("pull after ack status = %d, want 204", resp.StatusCode)
	}

	// store2 gets its own routed view.
	resp = pullITDo(t, http.MethodGet, pullURL, pullITNode2, pullITToken2, "zstd", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("store2 pull status = %d, want 200", resp.StatusCode)
	}
	hdrS2, rowsS2 := pullITDecode(t, resp)
	if hdrS2.RowCount != 3 || len(rowsS2) != 3 {
		t.Fatalf("store2 row_count=%d rows=%d, want 3", hdrS2.RowCount, len(rowsS2))
	}
	got2 := pullITRowSet(t, rowsS2)
	if !got2["public.product#1"] || !got2["public.product#2"] || !got2["public.price#11"] || len(got2) != 3 {
		t.Fatalf("store2 row set = %v", got2)
	}
	// store1 cannot ack store2's batch.
	if status, _ := pullITAck(t, env, pullITNode1, pullITToken1, hdrS2.BatchID, "applied"); status != http.StatusNotFound {
		t.Fatalf("other node ack status = %d, want 404", status)
	}
	if status, body := pullITAck(t, env, pullITNode2, pullITToken2, hdrS2.BatchID, "applied"); status != http.StatusOK {
		t.Fatalf("store2 ack status = %d, want 200: %s", status, body)
	}
	// Unknown batch id is 404.
	if status, _ := pullITAck(t, env, pullITNode1, pullITToken1,
		uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f"), "applied"); status != http.StatusNotFound {
		t.Fatalf("unknown batch ack status = %d, want 404", status)
	}
	// Strict ack JSON rejects unknown fields with 400.
	bad := pullITDo(t, http.MethodPost, env.hub.URL+"/v1/ack", pullITNode2, pullITToken2, "",
		[]byte(`{"batch_id":"`+hdrS2.BatchID.String()+`","result":"applied","extra":true}`))
	badBody, _ := io.ReadAll(bad.Body)
	_ = bad.Body.Close()
	if bad.StatusCode != http.StatusBadRequest {
		t.Fatalf("strict ack status = %d, want 400: %s", bad.StatusCode, badBody)
	}
}

func TestPull_EmptyAfterRoutingAckedIntegration(t *testing.T) {
	env := newPullITEnv(t)
	ctx := context.Background()
	if _, err := env.hub.Pool.Exec(ctx,
		`INSERT INTO public.price (id, store_id, amount) VALUES (11, 'store2', 200)`); err != nil {
		t.Fatalf("insert store2 price: %v", err)
	}
	pull1 := env.hub.URL + "/v1/pull?channel=catalog"
	resp := pullITDo(t, http.MethodGet, pull1, pullITNode1, pullITToken1, "zstd", nil)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("store1 pull status = %d, want 204 (empty after routing)", resp.StatusCode)
	}
	if got := pushCount(t, env.hub,
		`SELECT count(*) FROM hs_batch WHERE peer = $1 AND channel = 'catalog' AND status = 'acked'`, pullITNode1); got != 1 {
		t.Fatalf("empty-routed batch acked count = %d, want 1", got)
	}
	if got := pushCount(t, env.hub,
		`SELECT count(*) FROM hs_cursor WHERE peer = $1 AND channel = 'catalog' AND acked_no > 0`, pullITNode1); got != 1 {
		t.Fatalf("hidden empty-routed batch did not advance the cursor")
	}
	resp = pullITDo(t, http.MethodGet, pull1, pullITNode2, pullITToken2, "zstd", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("store2 pull status = %d, want 200", resp.StatusCode)
	}
	hdr, rows := pullITDecode(t, resp)
	if len(rows) != 1 || hdr.RowCount != 1 {
		t.Fatalf("store2 rows = %d row_count=%d, want 1", len(rows), hdr.RowCount)
	}
}

func pullITAckWithError(t *testing.T, env *pullITEnv, node, token string, id uuid.UUID, result, errText string) (int, []byte) {
	t.Helper()
	payload, err := json.Marshal(struct {
		BatchID string `json:"batch_id"`
		Result  string `json:"result"`
		Error   string `json:"error,omitempty"`
	}{BatchID: id.String(), Result: result, Error: errText})
	if err != nil {
		t.Fatalf("marshal ack: %v", err)
	}
	resp := pullITDo(t, http.MethodPost, env.hub.URL+"/v1/ack", node, token, "", payload)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read ack response: %v", err)
	}
	return resp.StatusCode, body
}

func pullITAckResult(t *testing.T, body []byte) string {
	t.Helper()
	var ackResp struct {
		Result string `json:"result"`
	}
	if err := json.Unmarshal(body, &ackResp); err != nil {
		t.Fatalf("decode ack response %q: %v", body, err)
	}
	return ackResp.Result
}

func TestTAPPLY5_HubAckFailedBlocksThenRetryAndIdempotent(t *testing.T) {
	env := newPullITEnv(t)
	ctx := context.Background()
	if _, err := env.hub.Pool.Exec(ctx,
		`INSERT INTO public.product (id, name) VALUES (1, 'p1')`); err != nil {
		t.Fatalf("insert product: %v", err)
	}
	pullURL := env.hub.URL + "/v1/pull?channel=catalog"
	resp := pullITDo(t, http.MethodGet, pullURL, pullITNode1, pullITToken1, "zstd", nil)
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		t.Fatalf("pull status = %d, want 200: %s", resp.StatusCode, body)
	}
	hdr, _ := pullITDecode(t, resp)

	// Default max_attempts is 10: the 10th failure is still 'failed', the
	// 11th exceeds max_attempts and answers 'blocked'.
	long := "constraint failed\x00\x01\n\t" + strings.Repeat("é", 600)
	for i := 1; i <= 11; i++ {
		errText := "check constraint public.product failed"
		if i == 11 {
			errText = long
		}
		status, body := pullITAckWithError(t, env, pullITNode1, pullITToken1, hdr.BatchID, "failed", errText)
		if status != http.StatusOK {
			t.Fatalf("failed ack %d status = %d, want 200: %s", i, status, body)
		}
		want := "failed"
		if i == 11 {
			want = "blocked"
		}
		if got := pullITAckResult(t, body); got != want {
			t.Fatalf("failed ack %d result = %q, want %q", i, got, want)
		}
	}
	var attempts int
	var status string
	var lastErr *string
	if err := env.hub.Pool.QueryRow(ctx,
		`SELECT status, attempts, last_error FROM hs_batch WHERE batch_id = $1`, hdr.BatchID).
		Scan(&status, &attempts, &lastErr); err != nil {
		t.Fatalf("read batch: %v", err)
	}
	if status != "failed" || attempts != 11 {
		t.Fatalf("batch = status %q attempts %d, want failed/11", status, attempts)
	}
	if lastErr == nil {
		t.Fatal("last_error is NULL, want sanitised error text")
	}
	if n := len([]rune(*lastErr)); n > 500 {
		t.Fatalf("last_error runes = %d, want <= 500", n)
	}
	for _, r := range *lastErr {
		if r == '\x00' || r == '\x01' || r == '\n' || r == '\t' {
			t.Fatalf("last_error contains control rune %U: %q", r, *lastErr)
		}
	}

	// Blocked batch is not served until an operator acts.
	for i := 0; i < 2; i++ {
		resp := pullITDo(t, http.MethodGet, pullURL, pullITNode1, pullITToken1, "zstd", nil)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("blocked pull %d status = %d, want 204", i, resp.StatusCode)
		}
	}

	// Admin retry resets attempts and the batch is served again.
	if err := admin.RetryBatch(ctx, env.hub.Pool, hdr.BatchID, "tester"); err != nil {
		t.Fatalf("RetryBatch: %v", err)
	}
	resp = pullITDo(t, http.MethodGet, pullURL, pullITNode1, pullITToken1, "zstd", nil)
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		t.Fatalf("pull after retry status = %d, want 200: %s", resp.StatusCode, body)
	}
	hdr2, rows := pullITDecode(t, resp)
	if hdr2.BatchID != hdr.BatchID || len(rows) != 1 {
		t.Fatalf("after retry batch=%s rows=%d, want %s/1", hdr2.BatchID, len(rows), hdr.BatchID)
	}
	if status, body := pullITAck(t, env, pullITNode1, pullITToken1, hdr.BatchID, "applied"); status != http.StatusOK {
		t.Fatalf("applied ack status = %d, want 200: %s", status, body)
	}

	// A failed ack for an already acked batch is idempotent ok and does not
	// resurrect it.
	lateStatus, lateBody := pullITAckWithError(t, env, pullITNode1, pullITToken1, hdr.BatchID, "failed", "late failure")
	if lateStatus != http.StatusOK {
		t.Fatalf("failed ack for acked batch status = %d, want 200: %s", lateStatus, lateBody)
	}
	if got := pullITAckResult(t, lateBody); got != "ok" {
		t.Fatalf("failed ack for acked batch result = %q, want ok", got)
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM hs_batch WHERE batch_id = $1 AND status = 'acked' AND acked_at IS NOT NULL`, hdr.BatchID); got != 1 {
		t.Fatalf("acked batch was resurrected")
	}
	if got := pushCount(t, env.hub, `SELECT count(*) FROM hs_cursor WHERE peer = $1 AND channel = 'catalog' AND acked_no = $2`, pullITNode1, hdr.ToNo); got != 1 {
		t.Fatalf("cursor not advanced after applied ack")
	}
}
