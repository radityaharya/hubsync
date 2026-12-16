//go:build integration

package agent_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

func alExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

func alRequest(t *testing.T, ctx context.Context, method, rawURL, token, nodeID string, headers map[string]string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, rawURL, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Node-Id", nodeID)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, rawURL, err)
	}
	return resp
}

// T-LOAD-1 integrity: the hub stream for a 10,000-row table carries the
// X-Load-Rows and X-Load-Bytes trailers with the exact row and decompressed
// byte counts of the CSV stream.
func TestTLOAD_HubTableIntegrityTrailers(t *testing.T) {
	ctx := context.Background()
	h := testutil.StartHub(t)
	const nodeID = "store1"
	const token = "agent-load-trailers-token-0123456789"

	alExec(t, h.Pool, `CREATE TABLE public.product (
		product_id int    PRIMARY KEY,
		sku        text   NOT NULL,
		name       text   NOT NULL
	)`)
	alExec(t, h.Pool, `INSERT INTO hs_channel (channel, priority, max_rows) VALUES ('catalog', 10, 20000)`)
	alExec(t, h.Pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.product', 'catalog', 'row', ARRAY['product_id'])`)
	alExec(t, h.Pool, `INSERT INTO hs_route (table_name, from_group, to_group, filter_expr)
		VALUES ('public.product', 'hub', 'store', NULL)`)
	const rowCount = 10000
	alExec(t, h.Pool, `INSERT INTO public.product (product_id, sku, name)
		SELECT g, 'sku-' || g, 'name-' || g FROM generate_series(1, $1::int) g`, rowCount)
	if err := admin.RegisterNodeWithToken(ctx, h.Pool, nodeID, "store", token); err != nil {
		t.Fatalf("register node: %v", err)
	}

	beginResp := alRequest(t, ctx, http.MethodPost, h.URL+"/v1/load/begin", token, nodeID, nil)
	beginBody, err := io.ReadAll(beginResp.Body)
	_ = beginResp.Body.Close()
	if err != nil {
		t.Fatalf("read load begin response: %v", err)
	}
	if beginResp.StatusCode != http.StatusOK {
		t.Fatalf("load begin status = %d: %s", beginResp.StatusCode, beginBody)
	}
	begin, err := wire.DecodeLoadBeginResponse(bytes.NewReader(beginBody))
	if err != nil {
		t.Fatalf("decode load begin: %v", err)
	}
	if len(begin.Tables) != 1 || begin.Tables[0].Table != "public.product" {
		t.Fatalf("load begin tables = %+v", begin.Tables)
	}

	tableURL := h.URL + "/v1/load/" + url.PathEscape("public.product") +
		"?snapshot=" + url.QueryEscape(begin.Snapshot)
	resp := alRequest(t, ctx, http.MethodGet, tableURL, token, nodeID, map[string]string{
		"X-Load-Id":       begin.LoadID,
		"Accept-Encoding": "zstd",
	})
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		t.Fatalf("load table status = %d: %s", resp.StatusCode, body)
	}
	enc, err := wire.ParseEncoding(resp.Header.Get("Content-Encoding"))
	if err != nil {
		_ = resp.Body.Close()
		t.Fatalf("parse encoding: %v", err)
	}
	dr, err := wire.NewDecompressReader(resp.Body, enc)
	if err != nil {
		_ = resp.Body.Close()
		t.Fatalf("decompress reader: %v", err)
	}
	var csv bytes.Buffer
	if _, err := io.Copy(&csv, dr); err != nil {
		_ = dr.Close()
		_ = resp.Body.Close()
		t.Fatalf("read table stream: %v", err)
	}
	if err := dr.Close(); err != nil {
		_ = resp.Body.Close()
		t.Fatalf("close decoder: %v", err)
	}
	_ = resp.Body.Close()

	lines := bytes.Count(csv.Bytes(), []byte("\n"))
	if lines != rowCount {
		t.Fatalf("decompressed CSV rows = %d, want %d", lines, rowCount)
	}
	if got, want := resp.Trailer.Get("X-Load-Rows"), strconv.Itoa(rowCount); got != want {
		t.Fatalf("X-Load-Rows trailer = %q, want %q", got, want)
	}
	if got, want := resp.Trailer.Get("X-Load-Bytes"), strconv.Itoa(csv.Len()); got != want {
		t.Fatalf("X-Load-Bytes trailer = %q, want %q", got, want)
	}
}
