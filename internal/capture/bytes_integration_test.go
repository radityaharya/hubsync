//go:build integration

package capture_test

import (
	"context"
	"testing"

	"hubsync/internal/capture"
	"hubsync/internal/testutil"
)

// TestCapture_ByteCountMatchesOutbox: both capture modes record the byte total
// of the rows they inserted into hs_outbox on hs_txn.byte_count at commit, so
// the batch cutter's max_bytes limit has a real per-transaction size.
func TestCapture_ByteCountMatchesOutbox(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"row", "statement"} {
		t.Run(mode, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, "store1")
			if _, err := pool.Exec(ctx, `CREATE TABLE public.bytes_t (id int PRIMARY KEY, v text)`); err != nil {
				t.Fatalf("create table: %v", err)
			}
			installCaptureForTest(t, pool, capture.Table{
				Schema: "public", Name: "bytes_t", Channel: "trading",
				PKCols: []string{"id"}, Mode: mode,
			})

			check := func(label string, wantRows int64) {
				t.Helper()
				var rows, bytes, outboxBytes int64
				err := pool.QueryRow(ctx, `SELECT t.row_count, t.byte_count,
					coalesce((SELECT sum(pg_column_size(o.row_data))
					            FROM hs_outbox o
					           WHERE o.day = t.day AND o.txid = t.txid AND o.channel = t.channel), 0)
					  FROM hs_txn t
					 WHERE t.channel = 'trading' AND t.commit_no IS NOT NULL
					 ORDER BY t.commit_no DESC
					 LIMIT 1`).Scan(&rows, &bytes, &outboxBytes)
				if err != nil {
					t.Fatalf("%s: read hs_txn: %v", label, err)
				}
				if rows != wantRows {
					t.Fatalf("%s: row_count = %d, want %d", label, rows, wantRows)
				}
				// byte_count is the computed jsonb row image size; the stored
				// outbox column can use a shorter varlena header, so allow it to
				// differ slightly while requiring both to track the same rows.
				if bytes <= 0 || outboxBytes <= 0 || bytes < outboxBytes/2 || bytes > outboxBytes*2 {
					t.Fatalf("%s: byte_count = %d, outbox bytes = %d (want both > 0 and within 2x)", label, bytes, outboxBytes)
				}
			}

			if _, err := pool.Exec(ctx, `INSERT INTO public.bytes_t VALUES (1, 'a'), (2, 'bb')`); err != nil {
				t.Fatalf("insert: %v", err)
			}
			check("insert 2", 2)

			if _, err := pool.Exec(ctx, `UPDATE public.bytes_t SET v = 'ccc' WHERE id = 1`); err != nil {
				t.Fatalf("update: %v", err)
			}
			check("update 1", 1)

			if _, err := pool.Exec(ctx, `DELETE FROM public.bytes_t WHERE id = 2`); err != nil {
				t.Fatalf("delete: %v", err)
			}
			check("delete 1", 1)

			if mode == "row" {
				if _, err := pool.Exec(ctx, `UPDATE public.bytes_t SET id = 3 WHERE id = 1`); err != nil {
					t.Fatalf("pk change: %v", err)
				}
				check("pk change 2 rows", 2)
			}
		})
	}
}
