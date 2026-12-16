//go:build integration

package admin_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"hubsync/internal/admin"
	tokenauth "hubsync/internal/auth"
	"hubsync/internal/testutil"
)

func TestPollCover_BatchConvenienceWrappers(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()

	failedID := uuid.New()
	if _, err := pool.Exec(ctx, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status, attempts, last_error)
		VALUES ($1, 'store-1', 'trading', 0, 4, 1, 3, 'failed', 2, 'apply: boom')`, failedID); err != nil {
		t.Fatalf("insert failed batch: %v", err)
	}
	readyID := uuid.New()
	if _, err := pool.Exec(ctx, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status)
		VALUES ($1, 'store-1', 'catalog', 0, 2, 1, 1, 'ready')`, readyID); err != nil {
		t.Fatalf("insert ready batch: %v", err)
	}

	rows, err := admin.ListBatches(ctx, pool, admin.BatchFilter{Status: "failed", Peer: "store-1", Limit: 10})
	if err != nil {
		t.Fatalf("ListBatches: %v", err)
	}
	if len(rows) != 1 || rows[0].ID != failedID || rows[0].LastError == nil || *rows[0].LastError != "apply: boom" {
		t.Fatalf("ListBatches failed = %+v", rows)
	}

	if err := admin.RetryBatch(ctx, pool, failedID, "alice"); err != nil {
		t.Fatalf("RetryBatch: %v", err)
	}
	var status string
	var attempts int
	if err := pool.QueryRow(ctx, `SELECT status, attempts FROM hs_batch WHERE batch_id = $1`, failedID).Scan(&status, &attempts); err != nil {
		t.Fatalf("read retried batch: %v", err)
	}
	if status != "ready" || attempts != 0 {
		t.Errorf("retried batch = %s/%d, want ready/0", status, attempts)
	}
	if err := admin.RetryBatch(ctx, pool, failedID, "alice"); !errors.Is(err, admin.ErrBatchNotFailed) {
		t.Errorf("RetryBatch non-failed err = %v, want ErrBatchNotFailed", err)
	}
	if err := admin.RetryBatch(ctx, pool, uuid.New(), "alice"); !errors.Is(err, admin.ErrBatchNotFound) {
		t.Errorf("RetryBatch unknown err = %v, want ErrBatchNotFound", err)
	}

	skipID := uuid.New()
	if _, err := pool.Exec(ctx, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status)
		VALUES ($1, 'store-1', 'pricing', 4, 9, 1, 5, 'failed')`, skipID); err != nil {
		t.Fatalf("insert skip batch: %v", err)
	}
	if err := admin.SkipBatch(ctx, pool, skipID, "bob"); err != nil {
		t.Fatalf("SkipBatch: %v", err)
	}
	var ackedNo int64
	if err := pool.QueryRow(ctx, `SELECT acked_no FROM hs_cursor WHERE peer = 'store-1' AND channel = 'pricing'`).Scan(&ackedNo); err != nil {
		t.Fatalf("read cursor: %v", err)
	}
	if ackedNo != 9 {
		t.Errorf("cursor after skip = %d, want 9", ackedNo)
	}
	if err := admin.SkipBatch(ctx, pool, uuid.New(), "bob"); !errors.Is(err, admin.ErrBatchNotFound) {
		t.Errorf("SkipBatch unknown err = %v, want ErrBatchNotFound", err)
	}

	// Dead letter list/get through the package helpers.
	if _, err := pool.Exec(ctx, `
		INSERT INTO hs_dead_letter (batch_id, commit_no, error, rows)
		VALUES ($1, 4, 'whole txn failed', '[{"t":"public.t"}]'::jsonb)`, failedID); err != nil {
		t.Fatalf("insert dead letter: %v", err)
	}
	dl, err := admin.List(ctx, pool, 5)
	if err != nil {
		t.Fatalf("List dead letters: %v", err)
	}
	if len(dl) != 1 || dl[0].Rows == nil || len(dl[0].Tables) != 1 || dl[0].Tables[0] != "public.t" {
		t.Fatalf("dead letters = %+v", dl)
	}
	one, err := admin.Get(ctx, pool, dl[0].ID)
	if err != nil {
		t.Fatalf("Get dead letter: %v", err)
	}
	if one.ID != dl[0].ID || one.CommitNo != 4 {
		t.Errorf("Get dead letter = %+v, want id %d commit 4", one, dl[0].ID)
	}
	if _, err := admin.Get(ctx, pool, dl[0].ID+999); !errors.Is(err, admin.ErrDeadLetterNotFound) {
		t.Errorf("Get missing dead letter err = %v, want ErrDeadLetterNotFound", err)
	}
}

func TestPollCover_TokenStatusMalformedAndDefaults(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	if _, err := admin.RegisterNode(ctx, pool, "store1", "store", seqReader(0)); err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}

	st, err := admin.GetTokenStatus(ctx, pool, "store1", nil)
	if err != nil {
		t.Fatalf("GetTokenStatus no previous: %v", err)
	}
	if st.NodeID != "store1" || st.PreviousPresent || st.PreviousValid || st.PreviousMalformed {
		t.Errorf("GetTokenStatus no previous = %+v, want node only", st)
	}

	if _, err := pool.Exec(ctx,
		`INSERT INTO hs_meta (key, value) VALUES ($1, 'garbage')`,
		tokenauth.PrevKey("store1")); err != nil {
		t.Fatalf("insert malformed previous: %v", err)
	}
	st, err = admin.GetTokenStatus(ctx, pool, "store1", nil)
	if err != nil {
		t.Fatalf("GetTokenStatus malformed: %v", err)
	}
	if !st.PreviousPresent || !st.PreviousMalformed || st.PreviousValid {
		t.Errorf("GetTokenStatus malformed = %+v, want present+malformed", st)
	}

	expiry := time.Now().UTC().Add(time.Hour)
	if _, err := pool.Exec(ctx,
		`UPDATE hs_meta SET value = $2 WHERE key = $1`,
		tokenauth.PrevKey("store1"), tokenauth.FormatPrevious(make([]byte, 32), expiry)); err != nil {
		t.Fatalf("write valid previous: %v", err)
	}
	st, err = admin.GetTokenStatus(ctx, pool, "store1", nil)
	if err != nil {
		t.Fatalf("GetTokenStatus valid with nil clock: %v", err)
	}
	if !st.PreviousPresent || st.PreviousMalformed || !st.PreviousValid {
		t.Errorf("GetTokenStatus valid = %+v, want valid previous", st)
	}
}

func TestPollCover_RegisterNodeValidationEdgeCases(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()

	if err := admin.RegisterNodeWithToken(ctx, pool, "store1", "store", ""); err == nil ||
		!strings.Contains(err.Error(), "token is required") {
		t.Errorf("RegisterNodeWithToken empty token err = %v", err)
	}
	if err := admin.RegisterNodeWithToken(ctx, pool, "hub", "hub", "ignored-token"); err != nil {
		t.Fatalf("RegisterNodeWithToken hub: %v", err)
	}
	row, err := readNode(t, pool, "hub")
	if err != nil {
		t.Fatalf("read hub node: %v", err)
	}
	if row.hash != nil || row.status != "active" {
		t.Errorf("hub node = %+v, want nil hash and active", row)
	}
	if err := admin.RegisterNodeWithToken(ctx, pool, "hub", "hub", "again"); !errors.Is(err, admin.ErrNodeExists) {
		t.Errorf("duplicate hub RegisterNodeWithToken err = %v, want ErrNodeExists", err)
	}

	if _, err := admin.RegisterNode(ctx, pool, "store-nil-rand", "store", nil); err == nil {
		t.Error("RegisterNode nil rand = nil error, want error")
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_node WHERE node_id = 'store-nil-rand'`).Scan(&n); err != nil {
		t.Fatalf("count node: %v", err)
	}
	if n != 0 {
		t.Errorf("failed RegisterNode left %d node rows", n)
	}
}

func TestPollCover_BackfillConfigErrors(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()
	bfExec(t, pool, `CREATE TABLE public.bf_cover (id int PRIMARY KEY, v text)`)

	// Unregistered table.
	if _, err := admin.Backfill(ctx, pool, admin.BackfillOptions{Table: "public.bf_cover"}); err == nil ||
		!strings.Contains(err.Error(), "not registered") {
		t.Errorf("Backfill unregistered err = %v", err)
	}

	// Registered table with no pk_cols.
	bfRegisterTable(t, pool, "public.bf_cover", "trading", "row", []string{"id"})
	bfExec(t, pool, `UPDATE hs_table SET pk_cols = '{}' WHERE table_name = 'public.bf_cover'`)
	if _, err := admin.Backfill(ctx, pool, admin.BackfillOptions{Table: "public.bf_cover"}); err == nil ||
		!strings.Contains(err.Error(), "no pk_cols") {
		t.Errorf("Backfill no pk_cols err = %v", err)
	}

	// Restore pk_cols and ask for more rows per chunk than max_txn_rows allows.
	bfExec(t, pool, `UPDATE hs_table SET pk_cols = ARRAY['id'] WHERE table_name = 'public.bf_cover'`)
	if _, err := admin.Backfill(ctx, pool, admin.BackfillOptions{
		Table: "public.bf_cover", ChunkRows: 500001,
	}); err == nil || !strings.Contains(err.Error(), "exceeds hubsync.max_txn_rows") {
		t.Errorf("Backfill oversized chunk err = %v", err)
	}
}

func TestPollCover_RewindAfterLatestTransactionIsNoOp(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	const peer = "store-017"
	rewindRegisterNode(t, ctx, pool, peer)
	if _, err := pool.Exec(ctx, `INSERT INTO hs_channel (channel, max_rows) VALUES ('trading', 1)`); err != nil {
		t.Fatalf("insert channel: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	rewindSeedTxn(t, ctx, pool, "trading", 1, 1, "one", now.Add(-48*time.Hour))
	batchID := uuid.New()
	if _, err := pool.Exec(ctx, `
		INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status)
		VALUES ($1, $2, 'trading', 0, 1, 1, 1, 'ready')`, batchID, peer); err != nil {
		t.Fatalf("insert batch: %v", err)
	}

	// Target is after the only transaction but still in the past: no channel
	// candidates, so the cursor and batch are untouched.
	res, err := admin.Rewind(ctx, pool, peer, now.Add(-time.Hour), "tester")
	if err != nil {
		t.Fatalf("Rewind: %v", err)
	}
	if res.BatchesReset != 0 || len(res.Channels) != 0 {
		t.Errorf("Rewind result = %+v, want no changes", res)
	}
	if ids := rewindBatchIDs(t, ctx, pool, peer, "trading"); len(ids) != 1 || ids[0] != batchID {
		t.Errorf("batches after no-op rewind = %v, want [%s]", ids, batchID)
	}
}
