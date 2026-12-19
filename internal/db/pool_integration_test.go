//go:build integration

package db_test

import (
	"context"
	"net/url"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

// TestNewPool_StageExists asserts hs_stage exists on every pooled connection
// from db.NewPool, is emptied at commit (ON COMMIT DELETE ROWS), and accepts a
// pgx CopyFrom inside db.InTx.
func TestNewPool_StageExists(t *testing.T) {
	ctx := context.Background()
	base := testutil.NewDB(t)
	dsn := testutil.DSN(t, base)

	pool, err := db.NewPool(ctx, dsn, db.PoolOptions{MaxConns: 2})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	t.Cleanup(pool.Close)
	if got := pool.Config().MaxConns; got != 2 {
		t.Errorf("pool MaxConns = %d, want 2", got)
	}

	// Two simultaneously acquired connections are two distinct backends.
	c1, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire 1: %v", err)
	}
	defer c1.Release()
	c2, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire 2: %v", err)
	}
	defer c2.Release()

	var pid1, pid2 int32
	if err := c1.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid1); err != nil {
		t.Fatalf("pid 1: %v", err)
	}
	if err := c2.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid2); err != nil {
		t.Fatalf("pid 2: %v", err)
	}
	if pid1 == pid2 {
		t.Fatalf("acquired two pool conns with the same backend pid %d", pid1)
	}
	for i, c := range []*pgxpool.Conn{c1, c2} {
		var exists bool
		if err := c.QueryRow(ctx, `SELECT to_regclass('pg_temp.hs_stage') IS NOT NULL`).Scan(&exists); err != nil {
			t.Fatalf("conn %d to_regclass: %v", i+1, err)
		}
		if !exists {
			t.Errorf("conn %d (pid %d): temp table hs_stage missing after NewPool", i+1, []int32{pid1, pid2}[i])
		}
	}

	// COPY into hs_stage inside InTx on c1's backend.
	cols := []string{"commit_no", "seq", "origin", "table_name", "op", "pk", "row_data"}
	rows := [][]any{
		{int64(1), int64(1), "store1", "public.items", "I", `{"id":1}`, `{"id":1,"name":"alpha"}`},
		{int64(1), int64(2), "store1", "public.items", "U", `{"id":2}`, `{"id":2,"name":"beta"}`},
	}
	err = db.InTx(ctx, c1, func(tx pgx.Tx) error {
		n, err := tx.CopyFrom(ctx, pgx.Identifier{"hs_stage"}, cols, pgx.CopyFromRows(rows))
		if err != nil {
			return err
		}
		if n != int64(len(rows)) {
			t.Errorf("CopyFrom copied %d rows, want %d", n, len(rows))
		}
		var count int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM hs_stage`).Scan(&count); err != nil {
			return err
		}
		if count != len(rows) {
			t.Errorf("hs_stage rows inside tx = %d, want %d", count, len(rows))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("InTx CopyFrom: %v", err)
	}

	// ON COMMIT DELETE ROWS: the same connection sees an empty hs_stage after commit.
	var after int
	if err := c1.QueryRow(ctx, `SELECT count(*) FROM hs_stage`).Scan(&after); err != nil {
		t.Fatalf("count hs_stage after commit: %v", err)
	}
	if after != 0 {
		t.Errorf("hs_stage rows after commit = %d, want 0", after)
	}

	// A COPY into hs_stage that rolls back also leaves nothing behind.
	err = db.InTx(ctx, c1, func(tx pgx.Tx) error {
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"hs_stage"}, cols, pgx.CopyFromRows(rows[:1])); err != nil {
			return err
		}
		return context.Canceled
	})
	if err != context.Canceled {
		t.Fatalf("rollback InTx error = %v, want context.Canceled", err)
	}
	if err := c1.QueryRow(ctx, `SELECT count(*) FROM hs_stage`).Scan(&after); err != nil {
		t.Fatalf("count hs_stage after rollback: %v", err)
	}
	if after != 0 {
		t.Errorf("hs_stage rows after rollback = %d, want 0", after)
	}
}

// TestNewPool_WithoutStageOnReadOnlyConnection covers commands that only read:
// the default pool creates hs_stage on every connection, which PostgreSQL
// refuses in a read-only transaction (a read-only role or a standby). Without
// the stage the same pool connects and answers queries without creating it.
func TestNewPool_WithoutStageOnReadOnlyConnection(t *testing.T) {
	ctx := context.Background()
	base := testutil.NewMigratedDB(t, "hub")
	u, err := url.Parse(testutil.DSN(t, base))
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	q := u.Query()
	q.Set("options", "-c default_transaction_read_only=on")
	u.RawQuery = strings.ReplaceAll(q.Encode(), "+", "%20")
	roDSN := u.String()

	if _, err := db.NewPool(ctx, roDSN, db.PoolOptions{MaxConns: 1}); err == nil {
		t.Fatal("default NewPool succeeded on a read-only connection, want create hs_stage failure")
	}

	pool, err := db.NewPool(ctx, roDSN, db.PoolOptions{MaxConns: 1, WithoutStage: true})
	if err != nil {
		t.Fatalf("NewPool WithoutStage on read-only connection: %v", err)
	}
	t.Cleanup(pool.Close)
	var stage bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('pg_temp.hs_stage') IS NOT NULL`).Scan(&stage); err != nil {
		t.Fatalf("to_regclass: %v", err)
	}
	if stage {
		t.Error("pg_temp.hs_stage exists on a WithoutStage pool")
	}
	var one int
	if err := pool.QueryRow(ctx, `SELECT 1`).Scan(&one); err != nil || one != 1 {
		t.Fatalf("SELECT 1 on read-only pool = %d, %v", one, err)
	}
}
