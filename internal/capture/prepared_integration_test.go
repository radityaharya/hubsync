//go:build integration

package capture_test

import (
	"context"
	"testing"
	"time"

	"hubsync/internal/testutil"
)

// TestPreparedTransaction_HoldsCommitTicket checks the documented limit
// (docs/runbooks/limits.md): a prepared transaction that wrote a captured
// table keeps the commit ticket until COMMIT PREPARED, so other capturing
// commits wait, and they proceed once it is resolved. It needs a server with
// max_prepared_transactions > 0 (the default test container has 0), for
// example HS_PG_DSN pointing at a container started with
// -c max_prepared_transactions=5; otherwise it skips.
func TestPreparedTransaction_HoldsCommitTicket(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "store-2pc")
	ctx := context.Background()
	var maxPrepared int
	if err := pool.QueryRow(ctx, `SELECT current_setting('max_prepared_transactions')::int`).Scan(&maxPrepared); err != nil {
		t.Fatalf("max_prepared_transactions: %v", err)
	}
	if maxPrepared == 0 {
		t.Skip("max_prepared_transactions=0 on this server; set HS_PG_DSN to a server with prepared transactions enabled")
	}
	touchExec(t, pool, `CREATE TABLE public.twopc (id int PRIMARY KEY, v text NOT NULL)`)
	touchExec(t, pool, `INSERT INTO hs_channel (channel, priority, max_rows) VALUES ('trading', 100, 10000)
		ON CONFLICT (channel) DO NOTHING`)
	touchExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.twopc', 'trading', 'row', ARRAY['id'])`)
	touchExec(t, pool, `CREATE TRIGGER hs_cap_row AFTER INSERT OR UPDATE OR DELETE ON public.twopc
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading', 'id')`)

	gid := "hs-2pc-test"
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), `ROLLBACK PREPARED '`+gid+`'`) })
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer conn.Release()
	for _, q := range []string{`BEGIN`, `INSERT INTO public.twopc VALUES (1, 'prepared')`, `PREPARE TRANSACTION '` + gid + `'`} {
		if _, err := conn.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	var prepared int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_prepared_xacts WHERE gid = $1`, gid).Scan(&prepared); err != nil || prepared != 1 {
		t.Fatalf("pg_prepared_xacts rows for %s = %d, %v; want 1 (what doctor's prepared_transactions check reads)", gid, prepared, err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := pool.Exec(ctx, `INSERT INTO public.twopc VALUES (2, 'waiting')`)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("capturing commit finished while a prepared transaction holds the ticket (err=%v)", err)
	case <-time.After(2 * time.Second):
	}
	if _, err := pool.Exec(ctx, `COMMIT PREPARED '`+gid+`'`); err != nil {
		t.Fatalf("COMMIT PREPARED: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("waiting insert: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("capturing commit still blocked after COMMIT PREPARED")
	}
	var rows, txns int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_outbox WHERE table_name = 'public.twopc'`).Scan(&rows); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(DISTINCT commit_no) FROM hs_txn WHERE channel = 'trading' AND commit_no IS NOT NULL`).Scan(&txns); err != nil {
		t.Fatalf("count txns: %v", err)
	}
	if rows != 2 || txns != 2 {
		t.Fatalf("outbox rows = %d, committed txns = %d; want 2 and 2", rows, txns)
	}
}
