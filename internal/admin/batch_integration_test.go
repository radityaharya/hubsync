//go:build integration

package admin_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"log/slog"

	"hubsync/internal/admin"
	"hubsync/internal/clock"
	"hubsync/internal/db"
	"hubsync/internal/outbox"
	"hubsync/internal/testutil"
)

func newBatchTestDB(t *testing.T) (*pgxpool.Pool, context.Context) {
	t.Helper()
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store-1")
	for _, s := range []string{
		`CREATE TABLE public.t_trade (id int PRIMARY KEY, v text)`,
		`CREATE TRIGGER hs_cap_t_trade
		   AFTER INSERT OR UPDATE OR DELETE ON public.t_trade
		   FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading', 'id')`,
		`CREATE TABLE public.t_catalog (id int PRIMARY KEY, v text)`,
		`CREATE TRIGGER hs_cap_t_catalog
		   AFTER INSERT OR UPDATE OR DELETE ON public.t_catalog
		   FOR EACH ROW EXECUTE FUNCTION hs_capture_row('catalog', 'id')`,
	} {
		if _, err := pool.Exec(ctx, s); err != nil {
			t.Fatalf("setup: %v", err)
		}
	}
	return pool, ctx
}

func insertTrade(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id int, v string) {
	t.Helper()
	if _, err := pool.Exec(ctx, `INSERT INTO public.t_trade (id, v) VALUES ($1, $2)`, id, v); err != nil {
		t.Fatalf("insert trade: %v", err)
	}
}

func insertCatalog(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id int, v string) {
	t.Helper()
	if _, err := pool.Exec(ctx, `INSERT INTO public.t_catalog (id, v) VALUES ($1, $2)`, id, v); err != nil {
		t.Fatalf("insert catalog: %v", err)
	}
}

func readBatch(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id uuid.UUID) (status string, attempts int, lastError string) {
	t.Helper()
	err := pool.QueryRow(ctx,
		`SELECT status, attempts, coalesce(last_error, '') FROM hs_batch WHERE batch_id = $1`, id).
		Scan(&status, &attempts, &lastError)
	if err != nil {
		t.Fatalf("read batch %s: %v", id, err)
	}
	return status, attempts, lastError
}

func readCursor(t *testing.T, ctx context.Context, pool *pgxpool.Pool, peer, channel string) (ackedNo int64, updatedAt time.Time) {
	t.Helper()
	err := pool.QueryRow(ctx,
		`SELECT acked_no, updated_at FROM hs_cursor WHERE peer = $1 AND channel = $2`, peer, channel).
		Scan(&ackedNo, &updatedAt)
	if err != nil {
		t.Fatalf("read cursor %s/%s: %v", peer, channel, err)
	}
	return ackedNo, updatedAt
}

func TestTCHAN1_FailedBatchBlocksOnlyItsChannel(t *testing.T) {
	pool, ctx := newBatchTestDB(t)
	insertTrade(t, ctx, pool, 1, "a")

	c := outbox.New(outbox.Options{Pool: pool, MaxAttempts: 1})
	bA, err := c.Next(ctx, "hub", "trading")
	if err != nil || bA == nil {
		t.Fatalf("Next(trading) = %+v, %v; want a batch", bA, err)
	}
	if err := c.Fail(ctx, bA.ID, errors.New("boom-1")); err != nil {
		t.Fatalf("first Fail: %v", err)
	}
	if err := c.Fail(ctx, bA.ID, errors.New("boom-2")); !errors.Is(err, outbox.ErrBatchBlocked) {
		t.Fatalf("second Fail err = %v, want ErrBatchBlocked", err)
	}

	again, err := c.Next(ctx, "hub", "trading")
	if err != nil {
		t.Fatalf("Next(trading) after failure: %v", err)
	}
	if again == nil || again.ID != bA.ID {
		t.Fatalf("Next(trading) after failure = %+v, want the failed batch %s again", again, bA.ID)
	}
	if again.Status != "failed" {
		t.Errorf("returned batch status = %q, want failed", again.Status)
	}
	if again.FromNo != bA.FromNo || again.ToNo != bA.ToNo {
		t.Errorf("returned batch range = (%d,%d], want unchanged (%d,%d]",
			again.FromNo, again.ToNo, bA.FromNo, bA.ToNo)
	}

	// Another channel still cuts new batches.
	insertCatalog(t, ctx, pool, 1, "cat")
	bB, err := c.Next(ctx, "hub", "catalog")
	if err != nil || bB == nil {
		t.Fatalf("Next(catalog) = %+v, %v; want a new batch", bB, err)
	}
	if bB.Channel != "catalog" || bB.Status != "ready" {
		t.Errorf("catalog batch = channel %q status %q, want catalog/ready", bB.Channel, bB.Status)
	}

	// A new trading transaction still waits behind the failed batch.
	insertTrade(t, ctx, pool, 2, "b")
	still, err := c.Next(ctx, "hub", "trading")
	if err != nil {
		t.Fatalf("Next(trading) with new txn: %v", err)
	}
	if still == nil || still.ID != bA.ID {
		t.Fatalf("Next(trading) with new txn = %+v, want failed batch %s", still, bA.ID)
	}
}

func TestTAPPLY5_RetryAndSkip(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{name: "retry flips failed to ready and clears attempts/error", run: func(t *testing.T) {
			pool, ctx := newBatchTestDB(t)
			insertTrade(t, ctx, pool, 1, "secret-value")
			c := outbox.New(outbox.Options{Pool: pool, MaxAttempts: 1})
			b, err := c.Next(ctx, "hub", "trading")
			if err != nil || b == nil {
				t.Fatalf("Next: %+v, %v", b, err)
			}
			if err := c.Fail(ctx, b.ID, errors.New("apply_failed: boom")); err != nil {
				t.Fatalf("Fail: %v", err)
			}
			var buf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&buf, nil))
			ops := admin.NewBatchOps(pool, admin.WithBatchLogger(logger), admin.WithBatchClock(clock.Real{}))

			if err := ops.Retry(ctx, b.ID, "alice"); err != nil {
				t.Fatalf("Retry: %v", err)
			}
			status, attempts, lastErr := readBatch(t, ctx, pool, b.ID)
			if status != "ready" || attempts != 0 || lastErr != "" {
				t.Errorf("after retry: status=%q attempts=%d last_error=%q, want ready/0/empty", status, attempts, lastErr)
			}
			next, err := c.Next(ctx, "hub", "trading")
			if err != nil {
				t.Fatalf("Next after retry: %v", err)
			}
			if next == nil || next.ID != b.ID || next.Status != "ready" {
				t.Errorf("Next after retry = %+v, want ready batch %s", next, b.ID)
			}
			if err := ops.Retry(ctx, b.ID, "alice"); !errors.Is(err, admin.ErrBatchNotFailed) {
				t.Errorf("second Retry err = %v, want ErrBatchNotFailed", err)
			}
			if err := ops.Retry(ctx, uuid.New(), "alice"); !errors.Is(err, admin.ErrBatchNotFound) {
				t.Errorf("Retry unknown err = %v, want ErrBatchNotFound", err)
			}
			out := buf.String()
			for _, want := range []string{`"level":"INFO"`, "alice", b.ID.String(), `"peer":"hub"`, `"channel":"trading"`} {
				if !strings.Contains(out, want) {
					t.Errorf("retry log missing %q in %s", want, out)
				}
			}
			if strings.Contains(out, "secret-value") {
				t.Errorf("retry log contains row data: %s", out)
			}
		}},
		{name: "skip acks and advances cursor, next range is continuous", run: func(t *testing.T) {
			pool, ctx := newBatchTestDB(t)
			insertTrade(t, ctx, pool, 1, "secret-value")
			c := outbox.New(outbox.Options{Pool: pool, MaxAttempts: 1})
			b1, err := c.Next(ctx, "hub", "trading")
			if err != nil || b1 == nil {
				t.Fatalf("Next: %+v, %v", b1, err)
			}
			if b1.FromNo != 0 || b1.ToNo <= 0 {
				t.Fatalf("b1 range = (%d,%d], want (0,positive]", b1.FromNo, b1.ToNo)
			}
			if err := c.Fail(ctx, b1.ID, errors.New("apply_failed: poison")); err != nil {
				t.Fatalf("Fail: %v", err)
			}

			fakeTime := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
			var buf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&buf, nil))
			ops := admin.NewBatchOps(pool,
				admin.WithBatchLogger(logger),
				admin.WithBatchClock(&clock.Fake{T: fakeTime}))

			if err := ops.Skip(ctx, b1.ID, "bob"); err != nil {
				t.Fatalf("Skip: %v", err)
			}
			status, _, _ := readBatch(t, ctx, pool, b1.ID)
			if status != "acked" {
				t.Errorf("status after skip = %q, want acked", status)
			}
			var ackedAt time.Time
			if err := pool.QueryRow(ctx, `SELECT acked_at FROM hs_batch WHERE batch_id = $1`, b1.ID).Scan(&ackedAt); err != nil {
				t.Fatalf("read acked_at: %v", err)
			}
			if !ackedAt.Equal(fakeTime) {
				t.Errorf("acked_at = %v, want %v", ackedAt, fakeTime)
			}
			ackedNo, updatedAt := readCursor(t, ctx, pool, "hub", "trading")
			if ackedNo != b1.ToNo {
				t.Errorf("cursor acked_no = %d, want %d", ackedNo, b1.ToNo)
			}
			if !updatedAt.Equal(fakeTime) {
				t.Errorf("cursor updated_at = %v, want %v", updatedAt, fakeTime)
			}

			// Second skip is refused and leaves the cursor unchanged.
			if err := ops.Skip(ctx, b1.ID, "bob"); !errors.Is(err, admin.ErrBatchNotFailed) {
				t.Errorf("second Skip err = %v, want ErrBatchNotFailed", err)
			}
			ackedNo2, _ := readCursor(t, ctx, pool, "hub", "trading")
			if ackedNo2 != b1.ToNo {
				t.Errorf("cursor after second skip = %d, want unchanged %d", ackedNo2, b1.ToNo)
			}

			// The next batch starts exactly where the skipped one ended.
			insertTrade(t, ctx, pool, 2, "second")
			b2, err := c.Next(ctx, "hub", "trading")
			if err != nil || b2 == nil {
				t.Fatalf("Next after skip: %+v, %v", b2, err)
			}
			if b2.FromNo != b1.ToNo {
				t.Errorf("b2 from_no = %d, want previous to_no %d (continuity)", b2.FromNo, b1.ToNo)
			}
			if b2.ToNo <= b2.FromNo {
				t.Errorf("b2 range = (%d,%d], want to_no > from_no", b2.FromNo, b2.ToNo)
			}
			if err := ops.Skip(ctx, b2.ID, "bob"); !errors.Is(err, admin.ErrBatchNotFailed) {
				t.Errorf("Skip ready batch err = %v, want ErrBatchNotFailed", err)
			}
			ackedNo3, _ := readCursor(t, ctx, pool, "hub", "trading")
			if ackedNo3 != b1.ToNo {
				t.Errorf("cursor after refused ready skip = %d, want %d", ackedNo3, b1.ToNo)
			}
			if err := ops.Skip(ctx, uuid.New(), "bob"); !errors.Is(err, admin.ErrBatchNotFound) {
				t.Errorf("Skip unknown err = %v, want ErrBatchNotFound", err)
			}

			out := buf.String()
			for _, want := range []string{
				`"level":"WARN"`,
				`"msg":"batch skipped, data loss by operator"`,
				`"by":"bob"`,
				b1.ID.String(),
				`"peer":"hub"`,
				`"channel":"trading"`,
				`"row_count":1`,
			} {
				if !strings.Contains(out, want) {
					t.Errorf("skip log missing %q in %s", want, out)
				}
			}
			if strings.Contains(out, "secret-value") {
				t.Errorf("skip log contains row data: %s", out)
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, tc.run)
	}
}

func TestAdminBatchList_FiltersAndOrder(t *testing.T) {
	pool, ctx := newBatchTestDB(t)
	base := time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)
	ids := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
	inserts := []struct {
		id        uuid.UUID
		peer      string
		channel   string
		status    string
		lastError string
		createdAt time.Time
		acked     bool
	}{
		{id: ids[0], peer: "hub", channel: "trading", status: "failed", lastError: "err-a", createdAt: base},
		{id: ids[1], peer: "hub", channel: "catalog", status: "acked", createdAt: base.Add(time.Minute), acked: true},
		{id: ids[2], peer: "store-2", channel: "trading", status: "ready", createdAt: base.Add(2 * time.Minute)},
	}
	for _, in := range inserts {
		var ackedAt *time.Time
		if in.acked {
			t := in.createdAt
			ackedAt = &t
		}
		var lastErr *string
		if in.lastError != "" {
			s := in.lastError
			lastErr = &s
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO hs_batch
			  (batch_id, peer, channel, from_no, to_no, txn_count, row_count,
			   status, attempts, last_error, created_at, acked_at)
			VALUES ($1,$2,$3,0,1,1,1,$4,2,$5,$6,$7)`,
			in.id, in.peer, in.channel, in.status, lastErr, in.createdAt, ackedAt); err != nil {
			t.Fatalf("insert batch: %v", err)
		}
	}
	ops := admin.NewBatchOps(pool)

	all, err := ops.List(ctx, admin.BatchFilter{Limit: 10})
	if err != nil {
		t.Fatalf("List all: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("List all len = %d, want 3", len(all))
	}
	for i, want := range []uuid.UUID{ids[2], ids[1], ids[0]} {
		if all[i].ID != want {
			t.Errorf("all[%d].ID = %s, want %s (created_at DESC)", i, all[i].ID, want)
		}
	}
	if all[2].LastError == nil || *all[2].LastError != "err-a" {
		t.Errorf("all[2].LastError = %v, want err-a", all[2].LastError)
	}
	if all[1].AckedAt == nil || !all[1].AckedAt.Equal(base.Add(time.Minute)) {
		t.Errorf("all[1].AckedAt = %v, want %v", all[1].AckedAt, base.Add(time.Minute))
	}
	if all[0].AckedAt != nil {
		t.Errorf("all[0].AckedAt = %v, want nil", all[0].AckedAt)
	}

	cases := []struct {
		name   string
		filter admin.BatchFilter
		want   []uuid.UUID
	}{
		{name: "status failed", filter: admin.BatchFilter{Status: "failed", Limit: 10}, want: []uuid.UUID{ids[0]}},
		{name: "peer store-2", filter: admin.BatchFilter{Peer: "store-2", Limit: 10}, want: []uuid.UUID{ids[2]}},
		{name: "channel trading", filter: admin.BatchFilter{Channel: "trading", Limit: 10}, want: []uuid.UUID{ids[2], ids[0]}},
		{name: "limit 1", filter: admin.BatchFilter{Limit: 1}, want: []uuid.UUID{ids[2]}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ops.List(ctx, tc.filter)
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("len = %d, want %d", len(got), len(tc.want))
			}
			for i := range tc.want {
				if got[i].ID != tc.want[i] {
					t.Errorf("got[%d].ID = %s, want %s", i, got[i].ID, tc.want[i])
				}
			}
		})
	}
}

func TestTAPPLY5_DeadLetterRecordListAndOnRowError(t *testing.T) {
	pool, ctx := newBatchTestDB(t)
	batchID := uuid.New()
	if _, err := pool.Exec(ctx, `
		INSERT INTO hs_channel (channel) VALUES ('trading') ON CONFLICT DO NOTHING`); err != nil {
		t.Fatalf("insert hs_channel: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.t_trade', 'trading', 'row', ARRAY['id'])`); err != nil {
		t.Fatalf("insert hs_table: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO hs_applied_batch (peer, batch_id)
		VALUES ('store-1', $1)`, batchID); err != nil {
		t.Fatalf("insert hs_applied_batch: %v", err)
	}

	rows := []json.RawMessage{
		json.RawMessage(`{"c":7,"seq":1,"origin":"store-1","t":"public.t_trade","op":"I","pk":{"id":1},"row":{"id":1,"v":"a"}}`),
		json.RawMessage(`{"c":7,"seq":2,"origin":"store-1","t":"public.t_trade","op":"U","pk":{"id":2},"row":{"id":2,"v":"b"}}`),
	}
	dl := admin.DeadLetter{BatchID: batchID, CommitNo: 7, Rows: rows, Error: "apply_failed: boom"}
	if err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		return admin.Record(ctx, tx, dl)
	}); err != nil {
		t.Fatalf("Record: %v", err)
	}

	list, err := admin.List(ctx, pool, 50)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list) != 1 {
		t.Fatalf("List len = %d, want 1", len(list))
	}
	got := list[0]
	if got.ID <= 0 || got.At.IsZero() || got.BatchID != batchID || got.CommitNo != 7 || got.Error != "apply_failed: boom" {
		t.Errorf("dead letter row = %+v", got)
	}
	if got.Peer != "store-1" || got.Channel != "trading" {
		t.Errorf("peer/channel = %q/%q, want store-1/trading (join hs_applied_batch/hs_table)", got.Peer, got.Channel)
	}
	if got.RowCount != 2 {
		t.Errorf("RowCount = %d, want 2", got.RowCount)
	}
	if len(got.Tables) != 1 || got.Tables[0] != "public.t_trade" {
		t.Errorf("Tables = %v, want [public.t_trade]", got.Tables)
	}
	if !json.Valid(got.Rows) || !strings.Contains(string(got.Rows), `"seq": 1`) && !strings.Contains(string(got.Rows), `"seq":1`) {
		t.Errorf("Rows = %s, want valid JSON array with the recorded rows", got.Rows)
	}

	detail, err := admin.Get(ctx, pool, got.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if detail.ID != got.ID || detail.BatchID != batchID || detail.RowCount != 2 {
		t.Errorf("Get = %+v, want same row as list", detail)
	}
	if _, err := admin.Get(ctx, pool, got.ID+10000); !errors.Is(err, admin.ErrDeadLetterNotFound) {
		t.Errorf("Get unknown err = %v, want ErrDeadLetterNotFound", err)
	}

	// A dead letter whose hs_applied_batch row is gone still lists, with empty peer
	// (and empty channel when its table is unregistered).
	orphanRows := []json.RawMessage{
		json.RawMessage(`{"c":8,"seq":1,"origin":"store-1","t":"public.unregistered","op":"I","pk":{"id":1},"row":{"id":1}}`),
	}
	orphan := admin.DeadLetter{BatchID: uuid.New(), CommitNo: 8, Rows: orphanRows, Error: strings.Repeat("e", 1200)}
	if err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		return admin.Record(ctx, tx, orphan)
	}); err != nil {
		t.Fatalf("Record orphan: %v", err)
	}
	top, err := admin.List(ctx, pool, 1)
	if err != nil {
		t.Fatalf("List limit 1: %v", err)
	}
	if len(top) != 1 || top[0].BatchID != orphan.BatchID {
		t.Fatalf("List limit 1 = %+v, want newest orphan", top)
	}
	if top[0].Peer != "" || top[0].Channel != "" {
		t.Errorf("orphan peer/channel = %q/%q, want empty strings", top[0].Peer, top[0].Channel)
	}
	if len([]rune(top[0].Error)) != 1000 {
		t.Errorf("stored error rune length = %d, want 1000", len([]rune(top[0].Error)))
	}

	// Invalid row shapes are refused before any insert.
	before := countDeadLetters(t, ctx, pool)
	if err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		return admin.Record(ctx, tx, admin.DeadLetter{BatchID: uuid.New(), CommitNo: 9, Rows: []json.RawMessage{json.RawMessage(`[1,2]`)}})
	}); err == nil {
		t.Fatal("Record with non-object row: want error")
	}
	if after := countDeadLetters(t, ctx, pool); after != before {
		t.Errorf("dead letter count after invalid Record = %d, want %d", after, before)
	}

	// A failure after Record inside one transaction rolls the whole Record back.
	err = db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if err := admin.Record(ctx, tx, admin.DeadLetter{
			BatchID: uuid.New(), CommitNo: 10, Rows: rows, Error: "later rollback",
		}); err != nil {
			return err
		}
		return errors.New("abort after record")
	})
	if err == nil {
		t.Fatal("InTx returning error: want error")
	}
	if after := countDeadLetters(t, ctx, pool); after != before {
		t.Errorf("dead letter count after rollback = %d, want %d", after, before)
	}

	// on_row_error defaults to block, accepts block/dead_letter and rejects others.
	mode, err := admin.OnRowError(ctx, pool)
	if err != nil || mode != "block" {
		t.Errorf("OnRowError default = %q, %v; want block, nil", mode, err)
	}
	for _, v := range []string{"dead_letter", "block"} {
		if _, err := pool.Exec(ctx, `
			INSERT INTO hs_meta (key, value) VALUES ('on_row_error', $1)
			ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`, v); err != nil {
			t.Fatalf("set on_row_error: %v", err)
		}
		mode, err := admin.OnRowError(ctx, pool)
		if err != nil || mode != v {
			t.Errorf("OnRowError = %q, %v; want %q, nil", mode, err, v)
		}
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO hs_meta (key, value) VALUES ('on_row_error', 'skip')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`); err != nil {
		t.Fatalf("set invalid on_row_error: %v", err)
	}
	if _, err := admin.OnRowError(ctx, pool); !errors.Is(err, admin.ErrOnRowErrorInvalid) {
		t.Errorf("OnRowError invalid err = %v, want ErrOnRowErrorInvalid", err)
	}
	// pgx.Tx satisfies the querier too.
	if _, err := pool.Exec(ctx, `UPDATE hs_meta SET value = 'dead_letter' WHERE key = 'on_row_error'`); err != nil {
		t.Fatalf("reset on_row_error: %v", err)
	}
	err = db.InTx(ctx, pool, func(tx pgx.Tx) error {
		mode, err := admin.OnRowError(ctx, tx)
		if err == nil && mode != "dead_letter" {
			t.Errorf("OnRowError(tx) = %q, want dead_letter", mode)
		}
		return err
	})
	if err != nil {
		t.Fatalf("OnRowError(tx): %v", err)
	}
}

func countDeadLetters(t *testing.T, ctx context.Context, pool *pgxpool.Pool) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_dead_letter`).Scan(&n); err != nil {
		t.Fatalf("count hs_dead_letter: %v", err)
	}
	return n
}
