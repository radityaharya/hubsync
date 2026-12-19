//go:build integration

package store_test

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"hubsync/internal/clock"
	"hubsync/internal/console/store"
)

// The Errors page and the spoke detail event log used to load every historical
// dead letter, failed batch and batch of a spoke with no upper bound. These
// tests pin the limits so a large dead-letter table or a long-lived spoke's
// batch history cannot make one console request grow without bound.
func TestConsoleBounds_ErrorsDeadLettersLimited(t *testing.T) {
	pool, ctx := setupStoreDB(t)
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}

	const total = 205
	for i := 1; i <= total; i++ {
		execSQL(t, ctx, pool, `INSERT INTO hs_dead_letter (at, batch_id, commit_no, error, rows)
			VALUES ($1, $2, $3, $4, '[{"t":"public.sale"}]'::jsonb)`,
			t0.Add(-time.Duration(total-i)*time.Second), uuid.New(), i,
			"apply: postgres 23505 constraint sale_pkey")
	}

	st := store.New(pool, store.Options{Clock: fc})
	page, err := st.Errors(ctx)
	if err != nil {
		t.Fatalf("Errors: %v", err)
	}
	if len(page.DeadLetters) != 200 {
		t.Fatalf("dead letters = %d, want newest 200 cap", len(page.DeadLetters))
	}
	if page.DeadLetters[0].CommitNo != total {
		t.Errorf("newest dead letter commit_no = %d, want %d", page.DeadLetters[0].CommitNo, total)
	}
	if got, want := page.DeadLetters[len(page.DeadLetters)-1].CommitNo, int64(total-200+1); got != want {
		t.Errorf("oldest kept dead letter commit_no = %d, want %d", got, want)
	}
}

func TestConsoleBounds_ErrorsFailedBatchesLimited(t *testing.T) {
	pool, ctx := setupStoreDB(t)
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}

	// One open failed batch per peer/channel is allowed by the unique index;
	// use enough distinct peers to cross the cap.
	execSQL(t, ctx, pool, `
		INSERT INTO hs_node (node_id, node_group, status, created_at)
		SELECT 'fb-' || lpad(g::text, 4, '0'), 'store', 'active', $1
		FROM generate_series(1, 1001) g`, t0)
	execSQL(t, ctx, pool, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count,
		                      status, attempts, last_error, created_at)
		SELECT gen_random_uuid(), 'fb-' || lpad(g::text, 4, '0'), 'trading', 0, 1, 1, 1,
		       'failed', 1, 'apply: postgres 23505 constraint sale_pkey',
		       $1::timestamptz + (g || ' seconds')::interval
		FROM generate_series(1, 1001) g`, t0)

	st := store.New(pool, store.Options{Clock: fc})
	page, err := st.Errors(ctx)
	if err != nil {
		t.Fatalf("Errors: %v", err)
	}
	var count int
	for i := range page.Groups {
		if page.Groups[i].Kind == "apply_failed" && page.Groups[i].Channel == "trading" {
			count = page.Groups[i].Count
		}
	}
	if count == 0 {
		t.Fatalf("no apply_failed group in %+v", page.Groups)
	}
	if count != 1000 {
		t.Errorf("failed batch group count = %d, want newest 1000 cap", count)
	}
	if !page.FailedBatchesTruncated {
		t.Error("FailedBatchesTruncated = false, want true when more than 1000 failed batches exist")
	}
}

func TestConsoleBounds_SpokeDetailEventsLimited(t *testing.T) {
	pool, ctx := setupStoreDB(t)
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	recent := t0.Add(-5 * time.Second)

	addStoreNode(t, ctx, pool, "store1", "active", 13, &recent)
	// Keep the base "spoke registered" event older than every batch event.
	execSQL(t, ctx, pool, `UPDATE hs_node SET created_at = $1 WHERE node_id = 'store1'`,
		t0.Add(-100*time.Hour))

	const total = 250
	ids := make([]uuid.UUID, total)
	for i := 0; i < total; i++ {
		ids[i] = uuid.New()
		created := t0.Add(-time.Duration(i) * time.Minute)
		acked := created.Add(30 * time.Second)
		execSQL(t, ctx, pool, `INSERT INTO hs_batch
			(batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, created_at, acked_at)
			VALUES ($1, 'store1', 'trading', 0, 1, 1, 1, 'acked', 1, $2, $3)`,
			ids[i], created, acked)
	}
	// A healthy acked batch (attempts = 0) is newer but never produces an event.
	healthy := uuid.New()
	execSQL(t, ctx, pool, `INSERT INTO hs_batch
		(batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, created_at, acked_at)
		VALUES ($1, 'store1', 'trading', 0, 1, 1, 1, 'acked', 0, $2, $2)`,
		healthy, t0.Add(time.Hour))

	st := store.New(pool, store.Options{Clock: fc})
	detail, err := st.SpokeDetail(ctx, "store1")
	if err != nil {
		t.Fatalf("SpokeDetail: %v", err)
	}
	if len(detail.Events) != 200 {
		t.Fatalf("events = %d, want newest 200 cap", len(detail.Events))
	}
	if !strings.Contains(detail.Events[0].Message, ids[0].String()) {
		t.Errorf("newest event = %q, want batch %s", detail.Events[0].Message, ids[0])
	}
	for _, ev := range detail.Events {
		if strings.Contains(ev.Message, ids[total-1].String()) {
			t.Errorf("oldest batch event %s survived the cap: %q", ids[total-1], ev.Message)
		}
		if strings.Contains(ev.Message, healthy.String()) {
			t.Errorf("healthy acked batch produced an event: %q", ev.Message)
		}
	}
}

func TestConsoleBounds_SpokeDetailRecentAckKept(t *testing.T) {
	pool, ctx := setupStoreDB(t)
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	recent := t0.Add(-5 * time.Second)

	addStoreNode(t, ctx, pool, "store1", "active", 13, &recent)
	execSQL(t, ctx, pool, `UPDATE hs_node SET created_at = $1 WHERE node_id = 'store1'`,
		t0.Add(-100*time.Hour))

	// This batch was created long before the window of newer failed batches but
	// acked just now, so its event is the newest one and must be kept.
	oldAck := uuid.New()
	execSQL(t, ctx, pool, `INSERT INTO hs_batch
		(batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, created_at, acked_at)
		VALUES ($1, 'store1', 'trading', 0, 1, 1, 1, 'acked', 1, $2, $3)`,
		oldAck, t0.Add(-500*time.Minute), t0.Add(-1*time.Second))

	const newer = 200
	ids := make([]uuid.UUID, newer)
	for i := 0; i < newer; i++ {
		ids[i] = uuid.New()
		created := t0.Add(-time.Duration(i+2) * time.Minute)
		execSQL(t, ctx, pool, `INSERT INTO hs_batch
			(batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, created_at, acked_at)
			VALUES ($1, 'store1', 'trading', 0, 1, 1, 1, 'acked', 1, $2, $3)`,
			ids[i], created, created.Add(30*time.Second))
	}

	st := store.New(pool, store.Options{Clock: fc})
	detail, err := st.SpokeDetail(ctx, "store1")
	if err != nil {
		t.Fatalf("SpokeDetail: %v", err)
	}
	if len(detail.Events) != 200 {
		t.Fatalf("events = %d, want newest 200 cap", len(detail.Events))
	}
	if !strings.Contains(detail.Events[0].Message, oldAck.String()) ||
		!strings.Contains(detail.Events[0].Message, "acked after 1 failed attempts") {
		t.Errorf("newest event = %q, want recently acked batch %s", detail.Events[0].Message, oldAck)
	}
	if strings.Contains(detail.Events[len(detail.Events)-1].Message, ids[newer-1].String()) {
		t.Errorf("oldest batch event %s survived the cap: %q", ids[newer-1], detail.Events[len(detail.Events)-1].Message)
	}
}
