//go:build integration

package agent_test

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
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/agent"
	"hubsync/internal/outbox"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
)

const iToken = "tok-secret-0123456789abcdef"

type iHubRecord struct {
	Method    string
	Path      string
	Channel   string
	Header    http.Header
	Body      []byte
	Hdr       *wire.Header
	Rows      []wire.Row
	DecodeErr error
}

type iHub struct {
	srv     *httptest.Server
	mu      sync.Mutex
	records []iHubRecord
}

func newIHub(t *testing.T, respond func(n int, rec iHubRecord, w http.ResponseWriter)) *iHub {
	t.Helper()
	h := &iHub{}
	h.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, bodyErr := io.ReadAll(r.Body)
		_ = r.Body.Close()
		rec := iHubRecord{
			Method:  r.Method,
			Path:    r.URL.Path,
			Channel: r.URL.Query().Get("channel"),
			Header:  r.Header.Clone(),
			Body:    body,
		}
		if bodyErr != nil {
			rec.DecodeErr = bodyErr
		} else {
			hdr, rows, err := decodeIHubBody(rec.Header.Get("Content-Encoding"), body)
			rec.Hdr = hdr
			rec.Rows = rows
			rec.DecodeErr = err
		}
		h.mu.Lock()
		h.records = append(h.records, rec)
		n := len(h.records)
		h.mu.Unlock()
		respond(n, rec, w)
	}))
	t.Cleanup(h.srv.Close)
	return h
}

func decodeIHubBody(encHeader string, body []byte) (*wire.Header, []wire.Row, error) {
	enc, err := wire.ParseEncoding(encHeader)
	if err != nil {
		return nil, nil, err
	}
	dr, err := wire.NewDecompressReader(bytes.NewReader(body), enc)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = dr.Close() }()
	dec := wire.NewDecoder(dr)
	hdr, err := dec.Header()
	if err != nil {
		return nil, nil, err
	}
	var rows []wire.Row
	for {
		row, err := dec.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return hdr, rows, err
		}
		rows = append(rows, *row)
	}
	return hdr, rows, nil
}

func (h *iHub) URL() string { return h.srv.URL }

func (h *iHub) reqs() []iHubRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]iHubRecord, len(h.records))
	copy(out, h.records)
	return out
}

func iExec(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(ctx, sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

func iQueryInt(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	return n
}

func setupCapturedTable(t *testing.T, node, channel, table string) (*pgxpool.Pool, context.Context) {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, node)
	iExec(t, ctx, pool, fmt.Sprintf(
		`CREATE TABLE public.%s (id int PRIMARY KEY, v text)`, table))
	iExec(t, ctx, pool, fmt.Sprintf(
		`CREATE TRIGGER hs_cap_%s AFTER INSERT OR UPDATE OR DELETE ON public.%s
		 FOR EACH ROW EXECUTE FUNCTION hs_capture_row('%s', 'id')`, table, table, channel))
	return pool, ctx
}

func insertRowsInTxn(t *testing.T, ctx context.Context, pool *pgxpool.Pool, table string, ids ...int) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, id := range ids {
		if _, err := tx.Exec(ctx, fmt.Sprintf(
			`INSERT INTO public.%s (id, v) VALUES ($1, $2)`, table), id, fmt.Sprintf("v%d", id)); err != nil {
			t.Fatalf("insert %d: %v", id, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

func newIntegrationAgent(t *testing.T, hubURL string, pool *pgxpool.Pool, custom outbox.Cutter, maxParallel int, mutate ...func(*agent.Options)) *agent.Agent {
	t.Helper()
	opts := agent.Options{
		NodeID:              "store1",
		HubURL:              hubURL,
		Token:               iToken,
		HTTPClient:          &http.Client{},
		Pool:                pool,
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
		Version:             "test",
		Outbox:              custom,
		MaxParallelChannels: maxParallel,
	}
	for _, m := range mutate {
		m(&opts)
	}
	a, err := agent.New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a
}

func decodeRowID(t *testing.T, r wire.Row) int {
	t.Helper()
	var v struct {
		ID int `json:"id"`
	}
	if err := json.Unmarshal(r.Row, &v); err != nil {
		t.Fatalf("decode row %s: %v", r.Row, err)
	}
	return v.ID
}

func TestAgentPush_SendsCapturedRowsAndAcks(t *testing.T) {
	pool, ctx := setupCapturedTable(t, "store1", "trading", "t_ord")
	insertRowsInTxn(t, ctx, pool, "t_ord", 1, 2, 3)

	hub := newIHub(t, func(n int, rec iHubRecord, w http.ResponseWriter) {
		w.WriteHeader(http.StatusOK)
	})
	a := newIntegrationAgent(t, hub.URL(), pool, nil, 0)

	sent, err := a.PushChannel(ctx, "trading")
	if err != nil {
		t.Fatalf("PushChannel: %v", err)
	}
	if sent != 1 {
		t.Fatalf("sent = %d, want 1", sent)
	}
	reqs := hub.reqs()
	if len(reqs) != 1 {
		t.Fatalf("hub requests = %d, want 1", len(reqs))
	}
	rec := reqs[0]
	if rec.DecodeErr != nil {
		t.Fatalf("hub decode: %v", rec.DecodeErr)
	}
	if rec.Method != http.MethodPost || rec.Path != "/v1/push" || rec.Channel != "trading" {
		t.Fatalf("request = %s %s channel=%q", rec.Method, rec.Path, rec.Channel)
	}
	if got := rec.Header.Get("Authorization"); got != "Bearer "+iToken {
		t.Errorf("Authorization = %q", got)
	}
	if got := rec.Header.Get("X-Node-Id"); got != "store1" {
		t.Errorf("X-Node-Id = %q", got)
	}
	if got := rec.Header.Get("Content-Type"); got != "application/x-ndjson" {
		t.Errorf("Content-Type = %q", got)
	}
	if got := rec.Header.Get("Content-Encoding"); got != "zstd" {
		t.Errorf("Content-Encoding = %q", got)
	}
	hdr := rec.Hdr
	if hdr == nil {
		t.Fatal("nil header")
	}
	if hdr.Node != "store1" || hdr.Channel != "trading" {
		t.Errorf("header node=%q channel=%q", hdr.Node, hdr.Channel)
	}
	if hdr.FromNo != 0 || hdr.ToNo <= 0 || hdr.TxnCount != 1 || hdr.RowCount != 3 {
		t.Errorf("header = %+v, want from=0 to>0 txn=1 rows=3", hdr)
	}
	if len(rec.Rows) != 3 {
		t.Fatalf("rows = %d, want 3", len(rec.Rows))
	}
	for i, row := range rec.Rows {
		if got := decodeRowID(t, row); got != i+1 {
			t.Errorf("row %d id = %d, want %d", i, got, i+1)
		}
		if row.Op != "I" || row.T != "public.t_ord" || row.Origin != "store1" {
			t.Errorf("row %d = %+v", i, row)
		}
		if row.C != hdr.ToNo {
			t.Errorf("row %d c = %d, want %d", i, row.C, hdr.ToNo)
		}
	}

	var acked int64
	if err := pool.QueryRow(ctx,
		`SELECT acked_no FROM hs_cursor WHERE peer = 'hub' AND channel = 'trading'`).Scan(&acked); err != nil {
		t.Fatalf("read cursor: %v", err)
	}
	if acked != hdr.ToNo {
		t.Errorf("hs_cursor.acked_no = %d, want %d", acked, hdr.ToNo)
	}
	var status string
	if err := pool.QueryRow(ctx,
		`SELECT status FROM hs_batch WHERE batch_id = $1`, hdr.BatchID).Scan(&status); err != nil {
		t.Fatalf("read batch: %v", err)
	}
	if status != "acked" {
		t.Errorf("hs_batch.status = %q, want acked", status)
	}
}

func TestAgentPush_ResendsIdenticalAfterFailure(t *testing.T) {
	pool, ctx := setupCapturedTable(t, "store1", "trading", "t_ord")
	insertRowsInTxn(t, ctx, pool, "t_ord", 1, 2)

	hub := newIHub(t, func(n int, rec iHubRecord, w http.ResponseWriter) {
		if n == 1 {
			wire.WriteError(w, wire.Errorf(wire.ErrUnavailable, 0, "down"))
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	a := newIntegrationAgent(t, hub.URL(), pool, nil, 0)

	if sent, err := a.PushChannel(ctx, "trading"); err == nil {
		t.Fatalf("first PushChannel sent=%d err=nil, want unavailable", sent)
	} else if !errors.Is(err, wire.ErrUnavailable) {
		t.Fatalf("first PushChannel error %v does not match ErrUnavailable", err)
	}
	firstReqs := hub.reqs()
	if len(firstReqs) != 1 {
		t.Fatalf("hub requests after first = %d, want 1", len(firstReqs))
	}
	if firstReqs[0].DecodeErr != nil {
		t.Fatalf("first decode: %v", firstReqs[0].DecodeErr)
	}
	firstID := firstReqs[0].Hdr.BatchID
	var status string
	var attempts int
	if err := pool.QueryRow(ctx, `SELECT status, attempts FROM hs_batch WHERE batch_id = $1`, firstID).
		Scan(&status, &attempts); err != nil {
		t.Fatalf("read batch after failure: %v", err)
	}
	if status != "sent" || attempts != 0 {
		t.Errorf("after 503 status=%q attempts=%d, want sent/0", status, attempts)
	}
	if n := iQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_cursor WHERE peer='hub' AND channel='trading'`); n != 0 {
		t.Errorf("cursor rows after 503 = %d, want 0", n)
	}

	sent, err := a.PushChannel(ctx, "trading")
	if err != nil {
		t.Fatalf("second PushChannel: %v", err)
	}
	if sent != 1 {
		t.Errorf("second sent = %d, want 1", sent)
	}
	reqs := hub.reqs()
	if len(reqs) != 2 {
		t.Fatalf("hub requests = %d, want 2", len(reqs))
	}
	if reqs[1].DecodeErr != nil {
		t.Fatalf("second decode: %v", reqs[1].DecodeErr)
	}
	if reqs[0].Hdr.BatchID != reqs[1].Hdr.BatchID {
		t.Errorf("batch ids differ: %s vs %s", reqs[0].Hdr.BatchID, reqs[1].Hdr.BatchID)
	}
	if !bytes.Equal(reqs[0].Body, reqs[1].Body) {
		t.Errorf("retry body differs from first body (%d vs %d bytes)", len(reqs[0].Body), len(reqs[1].Body))
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM hs_batch WHERE batch_id = $1`, firstID).Scan(&status); err != nil {
		t.Fatalf("read batch after retry: %v", err)
	}
	if status != "acked" {
		t.Errorf("status after retry = %q, want acked", status)
	}
	var acked int64
	if err := pool.QueryRow(ctx, `SELECT acked_no FROM hs_cursor WHERE peer='hub' AND channel='trading'`).Scan(&acked); err != nil {
		t.Fatalf("read cursor: %v", err)
	}
	if acked != reqs[1].Hdr.ToNo {
		t.Errorf("acked_no = %d, want %d", acked, reqs[1].Hdr.ToNo)
	}
}

type cancelOnAckCutter struct {
	outbox.Cutter
	cancel context.CancelFunc
}

func (c *cancelOnAckCutter) CountRows(ctx context.Context, b *outbox.Batch) (int, error) {
	return outbox.CountRows(ctx, c.Cutter, b)
}

func (c *cancelOnAckCutter) Ack(ctx context.Context, id uuid.UUID) error {
	c.cancel()
	return context.Canceled
}

func TestAgentPush_CrashBetweenSendAndAck(t *testing.T) {
	pool, ctx := setupCapturedTable(t, "store1", "trading", "t_ord")
	insertRowsInTxn(t, ctx, pool, "t_ord", 1, 2)

	hub := newIHub(t, func(n int, rec iHubRecord, w http.ResponseWriter) {
		w.WriteHeader(http.StatusOK)
	})
	agentCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	base := outbox.New(outbox.Options{Pool: pool})
	first := newIntegrationAgent(t, hub.URL(), pool, &cancelOnAckCutter{Cutter: base, cancel: cancel}, 0)
	if _, err := first.PushChannel(agentCtx, "trading"); err == nil {
		t.Fatal("first PushChannel error = nil, want cancellation before Ack")
	}
	reqs := hub.reqs()
	if len(reqs) != 1 {
		t.Fatalf("hub requests after crash = %d, want 1", len(reqs))
	}
	if reqs[0].DecodeErr != nil {
		t.Fatalf("first decode: %v", reqs[0].DecodeErr)
	}
	firstID := reqs[0].Hdr.BatchID
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM hs_batch WHERE batch_id = $1`, firstID).Scan(&status); err != nil {
		t.Fatalf("read batch: %v", err)
	}
	if status != "sent" {
		t.Errorf("status after crash = %q, want sent", status)
	}
	if n := iQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_cursor WHERE peer='hub' AND channel='trading'`); n != 0 {
		t.Errorf("cursor rows after crash = %d, want 0", n)
	}

	second := newIntegrationAgent(t, hub.URL(), pool, nil, 0)
	secondCtx := context.Background()
	sent, err := second.PushChannel(secondCtx, "trading")
	if err != nil {
		t.Fatalf("second PushChannel: %v", err)
	}
	if sent != 1 {
		t.Errorf("second sent = %d, want 1", sent)
	}
	reqs = hub.reqs()
	if len(reqs) != 2 {
		t.Fatalf("hub requests = %d, want 2", len(reqs))
	}
	if reqs[1].DecodeErr != nil {
		t.Fatalf("second decode: %v", reqs[1].DecodeErr)
	}
	if reqs[1].Hdr.BatchID != firstID {
		t.Errorf("resend batch id = %s, want duplicate %s", reqs[1].Hdr.BatchID, firstID)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM hs_batch WHERE batch_id = $1`, firstID).Scan(&status); err != nil {
		t.Fatalf("read batch after resend: %v", err)
	}
	if status != "acked" {
		t.Errorf("status after resend = %q, want acked", status)
	}
}

func TestAgentPush_LargeTxnNeverSplit(t *testing.T) {
	pool, ctx := setupCapturedTable(t, "store1", "trading", "t_big")
	iExec(t, ctx, pool, `INSERT INTO hs_channel (channel, max_rows) VALUES ('trading', 1000)`)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO public.t_big (id, v) SELECT g, 'v' || g FROM generate_series(1, 3000) g`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("insert 3000 rows: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	hub := newIHub(t, func(n int, rec iHubRecord, w http.ResponseWriter) {
		w.WriteHeader(http.StatusOK)
	})
	a := newIntegrationAgent(t, hub.URL(), pool, nil, 0)
	sent, err := a.PushChannel(ctx, "trading")
	if err != nil {
		t.Fatalf("PushChannel: %v", err)
	}
	if sent != 1 {
		t.Errorf("sent = %d, want 1", sent)
	}
	reqs := hub.reqs()
	if len(reqs) != 1 {
		t.Fatalf("hub requests = %d, want 1 (one 3000-row txn is one batch)", len(reqs))
	}
	rec := reqs[0]
	if rec.DecodeErr != nil {
		t.Fatalf("hub decode: %v", rec.DecodeErr)
	}
	if rec.Hdr.TxnCount != 1 {
		t.Errorf("header.txn_count = %d, want 1", rec.Hdr.TxnCount)
	}
	if rec.Hdr.RowCount != 3000 {
		t.Errorf("header.row_count = %d, want 3000", rec.Hdr.RowCount)
	}
	if len(rec.Rows) != 3000 {
		t.Errorf("decoded rows = %d, want 3000", len(rec.Rows))
	}
	for i := 1; i < len(rec.Rows); i++ {
		if rec.Rows[i].C != rec.Rows[0].C {
			t.Fatalf("row %d c=%d differs from row0 c=%d; transaction was split", i, rec.Rows[i].C, rec.Rows[0].C)
		}
	}
	var acked int64
	if err := pool.QueryRow(ctx, `SELECT acked_no FROM hs_cursor WHERE peer='hub' AND channel='trading'`).Scan(&acked); err != nil {
		t.Fatalf("read cursor: %v", err)
	}
	if acked != rec.Hdr.ToNo {
		t.Errorf("acked_no = %d, want %d", acked, rec.Hdr.ToNo)
	}
}

func TestAgentPushCycle_ChannelOrderAndDisabled(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	for _, ch := range []struct {
		name     string
		priority int
		enabled  bool
	}{
		{"catalog", 10, true},
		{"trading", 20, true},
		{"stocktake", 90, true},
		{"secret", 5, false},
	} {
		iExec(t, ctx, pool,
			`INSERT INTO hs_channel (channel, priority, enabled) VALUES ($1, $2, $3)`,
			ch.name, ch.priority, ch.enabled)
		table := "t_" + ch.name
		iExec(t, ctx, pool, fmt.Sprintf(`CREATE TABLE public.%s (id int PRIMARY KEY, v text)`, table))
		iExec(t, ctx, pool, fmt.Sprintf(
			`CREATE TRIGGER hs_cap_%s AFTER INSERT ON public.%s
			 FOR EACH ROW EXECUTE FUNCTION hs_capture_row('%s', 'id')`, table, table, ch.name))
		insertRowsInTxn(t, ctx, pool, table, 1)
	}

	var mu sync.Mutex
	var order []string
	hub := newIHub(t, func(n int, rec iHubRecord, w http.ResponseWriter) {
		mu.Lock()
		order = append(order, rec.Channel)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	a := newIntegrationAgent(t, hub.URL(), pool, nil, 1)
	if err := a.PushCycle(ctx); err != nil {
		t.Fatalf("PushCycle: %v", err)
	}
	mu.Lock()
	got := append([]string(nil), order...)
	mu.Unlock()
	want := []string{"catalog", "trading", "stocktake"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("push channel order = %v, want %v (priority ASC, disabled skipped)", got, want)
	}
	for _, rec := range hub.reqs() {
		if rec.DecodeErr != nil {
			t.Errorf("decode channel %s: %v", rec.Channel, rec.DecodeErr)
		}
		if rec.Channel == "secret" {
			t.Errorf("disabled channel was pushed")
		}
	}
	if n := iQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_batch WHERE channel = 'secret'`); n != 0 {
		t.Errorf("secret batches = %d, want 0", n)
	}
	if n := iQueryInt(t, ctx, pool, `SELECT count(*) FROM hs_batch WHERE status = 'acked'`); n != 3 {
		t.Errorf("acked batches = %d, want 3", n)
	}
}

func TestAgentPush_MaxAttemptsOptionWired(t *testing.T) {
	pool, ctx := setupCapturedTable(t, "store1", "trading", "t_ord")
	insertRowsInTxn(t, ctx, pool, "t_ord", 1)

	hub := newIHub(t, func(n int, rec iHubRecord, w http.ResponseWriter) {
		wire.WriteError(w, wire.Errorf(wire.ErrApplyFailed, 0, "poison row"))
	})
	a := newIntegrationAgent(t, hub.URL(), pool, nil, 0, func(o *agent.Options) {
		o.MaxAttempts = 2
	})
	for i := 0; i < 2; i++ {
		if _, err := a.PushChannel(ctx, "trading"); err == nil || !errors.Is(err, wire.ErrApplyFailed) {
			t.Fatalf("PushChannel attempt %d err = %v, want apply_failed", i+1, err)
		}
	}
	_, err := a.PushChannel(ctx, "trading")
	if !errors.Is(err, outbox.ErrBatchBlocked) {
		t.Fatalf("third PushChannel err = %v, want ErrBatchBlocked after max_attempts 2", err)
	}
	if got := iQueryInt(t, ctx, pool, `SELECT attempts FROM hs_batch WHERE peer='hub' AND channel='trading'`); got != 3 {
		t.Fatalf("hs_batch.attempts = %d, want 3", got)
	}
}

// A failed batch past max_attempts is blocked on the sending side too: the
// agent must stop POSTing it and must not flip it back to sent until an
// operator retries (resetting attempts) or skips it.
func TestAgentPush_BlockedBatchNotResentUntilRetry(t *testing.T) {
	pool, ctx := setupCapturedTable(t, "store1", "trading", "t_ord")
	insertRowsInTxn(t, ctx, pool, "t_ord", 1)

	hub := newIHub(t, func(n int, rec iHubRecord, w http.ResponseWriter) {
		if n <= 3 {
			wire.WriteError(w, wire.Errorf(wire.ErrApplyFailed, 0, "poison row"))
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	a := newIntegrationAgent(t, hub.URL(), pool, nil, 0, func(o *agent.Options) {
		o.MaxAttempts = 2
	})
	for i := 0; i < 2; i++ {
		if _, err := a.PushChannel(ctx, "trading"); err == nil || !errors.Is(err, wire.ErrApplyFailed) {
			t.Fatalf("PushChannel attempt %d err = %v, want apply_failed", i+1, err)
		}
	}
	if _, err := a.PushChannel(ctx, "trading"); !errors.Is(err, outbox.ErrBatchBlocked) {
		t.Fatalf("third PushChannel err = %v, want ErrBatchBlocked after max_attempts 2", err)
	}
	first := hub.reqs()
	if len(first) != 3 {
		t.Fatalf("requests after 3 attempts = %d, want 3", len(first))
	}
	batchID := first[0].Hdr.BatchID

	// While blocked the agent keeps returning ErrBatchBlocked without another
	// request, another attempt, or a status change away from failed.
	if _, err := a.PushChannel(ctx, "trading"); !errors.Is(err, outbox.ErrBatchBlocked) {
		t.Fatalf("blocked PushChannel err = %v, want ErrBatchBlocked", err)
	}
	if got := len(hub.reqs()); got != 3 {
		t.Fatalf("requests while blocked = %d, want 3", got)
	}
	var status string
	var attempts int
	if err := pool.QueryRow(ctx,
		`SELECT status, attempts FROM hs_batch WHERE batch_id = $1`, batchID).
		Scan(&status, &attempts); err != nil {
		t.Fatalf("read blocked batch: %v", err)
	}
	if status != "failed" || attempts != 3 {
		t.Fatalf("blocked batch status=%q attempts=%d, want failed/3", status, attempts)
	}

	// Operator retry resets attempts; the next push sends it and acks.
	if err := admin.RetryBatch(ctx, pool, batchID, "tester"); err != nil {
		t.Fatalf("RetryBatch: %v", err)
	}
	sent, err := a.PushChannel(ctx, "trading")
	if err != nil {
		t.Fatalf("PushChannel after retry: %v", err)
	}
	if sent != 1 {
		t.Fatalf("sent after retry = %d, want 1", sent)
	}
	if got := len(hub.reqs()); got != 4 {
		t.Fatalf("requests after retry = %d, want 4", got)
	}
	if err := pool.QueryRow(ctx,
		`SELECT status, attempts FROM hs_batch WHERE batch_id = $1`, batchID).
		Scan(&status, &attempts); err != nil {
		t.Fatalf("read retried batch: %v", err)
	}
	if status != "acked" || attempts != 0 {
		t.Fatalf("retried batch status=%q attempts=%d, want acked/0", status, attempts)
	}
}
