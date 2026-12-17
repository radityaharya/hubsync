//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/config"
	"hubsync/internal/hub"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

const (
	rowErrPoison  = "poison_secret_value_4821"
	rowErrLogLine = "hub: on_row_error set"
	rowErrNode    = "store1"
	rowErrToken   = "integration-rowerr-token-0123456789"
)

func rowErrHubConfig(dsn, mode string) *config.Config {
	cfg := newConsoleTestConfig(dsn)
	cfg.Hub.Console.Enabled = false
	cfg.Hub.OnRowError = mode
	return cfg
}

func rowErrMeta(t *testing.T, pool *pgxpool.Pool) (string, bool) {
	t.Helper()
	var v string
	err := pool.QueryRow(context.Background(), `SELECT value FROM hs_meta WHERE key = 'on_row_error'`).Scan(&v)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false
	}
	if err != nil {
		t.Fatalf("read hs_meta on_row_error: %v", err)
	}
	return v, true
}

func rowErrLogCount(buf *syncBuffer) int {
	return strings.Count(buf.String(), rowErrLogLine)
}

// runRowErrHub starts runHub, waits until the admin listener answers, then
// returns a stop func that cancels it and waits for a clean exit.
func runRowErrHub(t *testing.T, cfg *config.Config, logger *slog.Logger) (pubAddr string, stop func()) {
	t.Helper()
	pub, adm, cancel, done := launchConsoleHub(t, cfg, logger)
	waitAdminUp(t, newConsoleClient(), "http://"+adm)
	return pub, func() { stopConsoleHub(t, cancel, done) }
}

func TestOnRowError_HubStartWritesMeta(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)

	// 1. dead_letter on a fresh database: row appears, INFO logged once.
	buf1 := &syncBuffer{}
	_, stop := runRowErrHub(t, rowErrHubConfig(dsn, "dead_letter"), slog.New(slog.NewJSONHandler(buf1, nil)))
	if v, ok := rowErrMeta(t, pool); !ok || v != "dead_letter" {
		t.Fatalf("hs_meta on_row_error = (%q, %v), want dead_letter", v, ok)
	}
	stop()
	if n := rowErrLogCount(buf1); n != 1 {
		t.Fatalf("first start: %q logged %d times, want 1\n%s", rowErrLogLine, n, buf1.String())
	}

	// 2. block: row flips, INFO logged once with old and new.
	buf2 := &syncBuffer{}
	_, stop = runRowErrHub(t, rowErrHubConfig(dsn, "block"), slog.New(slog.NewJSONHandler(buf2, nil)))
	if v, ok := rowErrMeta(t, pool); !ok || v != "block" {
		t.Fatalf("hs_meta on_row_error = (%q, %v), want block", v, ok)
	}
	stop()
	if n := rowErrLogCount(buf2); n != 1 {
		t.Fatalf("second start: %q logged %d times, want 1\n%s", rowErrLogLine, n, buf2.String())
	}
	var rec map[string]any
	for _, line := range strings.Split(buf2.String(), "\n") {
		if strings.Contains(line, rowErrLogLine) {
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Fatalf("decode log line %q: %v", line, err)
			}
		}
	}
	if rec["level"] != "INFO" || rec["old"] != "dead_letter" || rec["new"] != "block" {
		t.Fatalf("log record = %v, want INFO old=dead_letter new=block", rec)
	}

	// 3. block again: unchanged, nothing logged.
	buf3 := &syncBuffer{}
	_, stop = runRowErrHub(t, rowErrHubConfig(dsn, "block"), slog.New(slog.NewJSONHandler(buf3, nil)))
	if v, _ := rowErrMeta(t, pool); v != "block" {
		t.Fatalf("hs_meta on_row_error = %q, want block", v)
	}
	stop()
	if n := rowErrLogCount(buf3); n != 0 {
		t.Fatalf("third start: %q logged %d times, want 0\n%s", rowErrLogLine, n, buf3.String())
	}

	// The admin reader sees the same value.
	if mode, err := admin.OnRowError(context.Background(), pool); err != nil || mode != "block" {
		t.Fatalf("admin.OnRowError = (%q, %v), want block", mode, err)
	}
}

func TestOnRowError_InvalidValueNeverWritten(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	dsn := testutil.DSN(t, pool)

	// Config validation rejects it before the hub starts.
	cfg := rowErrHubConfig(dsn, "skip")
	if err := cfg.Validate(); err == nil {
		t.Fatal("config.Validate accepted hub.on_row_error=skip")
	}

	// Defence in depth: even a programmatic config that bypasses validation
	// makes runHub fail before serving and write nothing.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	err := runHub(ctx, cfg, discardLogger(), nil)
	if !errors.Is(err, hub.ErrInvalidOnRowError) {
		t.Fatalf("runHub err = %v, want hub.ErrInvalidOnRowError", err)
	}
	if v, ok := rowErrMeta(t, pool); ok {
		t.Fatalf("hs_meta on_row_error = %q written for invalid value, want no row", v)
	}
}

// rowErrSetup prepares a hub database for the end-to-end poison batch test:
// node store1 active, channel trading, a parent/child table pair where the
// child has a CHECK that rejects the poison value.
func rowErrSetup(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	if err := admin.RegisterNodeWithToken(ctx, pool, rowErrNode, "store", rowErrToken); err != nil {
		t.Fatalf("register node: %v", err)
	}
	for _, q := range []string{
		`UPDATE hs_node SET status = 'active' WHERE node_id = 'store1'`,
		`INSERT INTO hs_channel (channel) VALUES ('trading')`,
		`CREATE TABLE public.dl_parent (id int PRIMARY KEY, v text NOT NULL)`,
		`CREATE TABLE public.dl_child (
			id int PRIMARY KEY,
			parent_id int NOT NULL REFERENCES public.dl_parent(id) DEFERRABLE INITIALLY IMMEDIATE,
			v text NOT NULL CHECK (v <> '` + rowErrPoison + `'))`,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
			('public.dl_parent', 'trading', 'row', ARRAY['id']),
			('public.dl_child', 'trading', 'row', ARRAY['id'])`,
		// The hub applies only tables routed from the pushing group to hub (D-037.1).
		`INSERT INTO hs_route (table_name, from_group, to_group) VALUES
			('public.dl_parent', 'store', 'hub'), ('public.dl_child', 'store', 'hub')`,
	} {
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatalf("setup %q: %v", q, err)
		}
	}
	return pool, testutil.DSN(t, pool)
}

// rowErrPoisonBody is a spoke-to-hub batch of n transactions (commit_no 1..n);
// each inserts a parent and a child, and transaction 4 violates the child CHECK.
func rowErrPoisonBody(t *testing.T, id uuid.UUID, n int) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := wire.NewEncoder(&buf)
	h := wire.Header{
		BatchID: id, Node: rowErrNode, Channel: "trading", SchemaVersion: 1,
		FromNo: 0, ToNo: int64(n), TxnCount: n, RowCount: n * 2,
	}
	if err := enc.WriteHeader(&h); err != nil {
		t.Fatalf("write header: %v", err)
	}
	for c := 1; c <= n; c++ {
		childVal := fmt.Sprintf("ok%d", c)
		if c == 4 {
			childVal = rowErrPoison
		}
		rows := []wire.Row{
			{C: int64(c), Seq: 1, Origin: rowErrNode, T: "public.dl_parent", Op: "I",
				PK:  json.RawMessage(fmt.Sprintf(`{"id":%d}`, c)),
				Row: json.RawMessage(fmt.Sprintf(`{"id":%d,"v":"p%d"}`, c, c))},
			{C: int64(c), Seq: 2, Origin: rowErrNode, T: "public.dl_child", Op: "I",
				PK:  json.RawMessage(fmt.Sprintf(`{"id":%d}`, c)),
				Row: json.RawMessage(fmt.Sprintf(`{"id":%d,"parent_id":%d,"v":%q}`, c, c, childVal))},
		}
		for i := range rows {
			if err := enc.WriteRow(&rows[i]); err != nil {
				t.Fatalf("write row: %v", err)
			}
		}
	}
	if err := enc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	return buf.Bytes()
}

func rowErrPush(t *testing.T, pubAddr string, body []byte) (int, string, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "http://"+pubAddr+"/v1/push?channel=trading", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+rowErrToken)
	req.Header.Set("X-Node-Id", rowErrNode)
	req.Header.Set("Content-Type", "application/x-ndjson")
	client := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("push: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read push response: %v", err)
	}
	var out struct {
		Result string         `json:"result"`
		Error  wire.ErrorBody `json:"error"`
	}
	_ = json.Unmarshal(raw, &out)
	return resp.StatusCode, out.Result + out.Error.Code, string(raw)
}

func rowErrCount(t *testing.T, pool *pgxpool.Pool, query string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), query).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

// End to end: hub.on_row_error from the config decides what a real hub does
// with a poison spoke-to-hub batch received over /v1/push.
func TestOnRowError_PoisonBatchEndToEnd(t *testing.T) {
	const txns = 10
	batchID := uuid.MustParse("0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e91")

	t.Run("dead_letter", func(t *testing.T) {
		pool, dsn := rowErrSetup(t)
		pub, stop := runRowErrHub(t, rowErrHubConfig(dsn, "dead_letter"), discardLogger())
		defer stop()

		status, result, raw := rowErrPush(t, pub, rowErrPoisonBody(t, batchID, txns))
		if status != http.StatusOK || result != "applied" {
			t.Fatalf("push = (%d, %q), want (200, applied): %s", status, result, raw)
		}
		if got := rowErrCount(t, pool, `SELECT count(*) FROM public.dl_parent`); got != txns-1 {
			t.Fatalf("parent rows = %d, want %d", got, txns-1)
		}
		if got := rowErrCount(t, pool, `SELECT count(*) FROM public.dl_child`); got != txns-1 {
			t.Fatalf("child rows = %d, want %d", got, txns-1)
		}
		if got := rowErrCount(t, pool, `SELECT count(*) FROM public.dl_parent WHERE id = 4`); got != 0 {
			t.Fatalf("parent 4 rows = %d, want 0 (txn applied whole or not at all)", got)
		}
		if got := rowErrCount(t, pool, `SELECT count(*) FROM hs_applied_batch WHERE peer = 'store1'`); got != 1 {
			t.Fatalf("hs_applied_batch rows = %d, want 1", got)
		}
		if got := rowErrCount(t, pool, `SELECT count(*) FROM hs_dead_letter`); got != 1 {
			t.Fatalf("hs_dead_letter rows = %d, want 1", got)
		}
		var commitNo int64
		var errText string
		var gotBatch uuid.UUID
		if err := pool.QueryRow(context.Background(),
			`SELECT batch_id, commit_no, error FROM hs_dead_letter`).Scan(&gotBatch, &commitNo, &errText); err != nil {
			t.Fatalf("read dead letter: %v", err)
		}
		if gotBatch != batchID || commitNo != 4 {
			t.Fatalf("dead letter = (batch %s, commit_no %d), want (%s, 4)", gotBatch, commitNo, batchID)
		}
		if strings.Contains(errText, rowErrPoison) {
			t.Fatalf("dead letter error leaked row contents: %q", errText)
		}
	})

	t.Run("block", func(t *testing.T) {
		pool, dsn := rowErrSetup(t)
		pub, stop := runRowErrHub(t, rowErrHubConfig(dsn, "block"), discardLogger())
		defer stop()

		status, result, raw := rowErrPush(t, pub, rowErrPoisonBody(t, batchID, txns))
		if status != http.StatusUnprocessableEntity || result != "apply_failed" {
			t.Fatalf("push = (%d, %q), want (422, apply_failed): %s", status, result, raw)
		}
		if strings.Contains(raw, rowErrPoison) {
			t.Fatalf("response leaked row contents: %s", raw)
		}
		for _, q := range []string{
			`SELECT count(*) FROM public.dl_parent`,
			`SELECT count(*) FROM public.dl_child`,
			`SELECT count(*) FROM hs_applied_batch`,
			`SELECT count(*) FROM hs_dead_letter`,
		} {
			if got := rowErrCount(t, pool, q); got != 0 {
				t.Fatalf("%s = %d, want 0 (whole batch rolled back)", q, got)
			}
		}
	})
}
