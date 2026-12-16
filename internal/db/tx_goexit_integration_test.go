//go:build integration

package db_test

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

// runtime.Goexit inside fn is what t.Fatal and t.FailNow do. recover() returns
// nil during Goexit, so a recover-only defer leaks the transaction and its
// pooled connection. With MaxConns 1 the next InTx then cannot get a connection.
func TestInTx_RollbackOnGoexit(t *testing.T) {
	ctx := context.Background()
	base := testutil.NewDB(t)
	createTxProbe(t, base)

	pool, err := db.NewPool(ctx, testutil.DSN(t, base), db.PoolOptions{MaxConns: 1})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	t.Cleanup(pool.Close)

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = db.InTx(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO public.tx_probe (id, name) VALUES (7, 'goexit')`); err != nil {
				return err
			}
			runtime.Goexit()
			return nil
		})
	}()
	<-done

	short, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err = db.InTx(short, pool, func(tx pgx.Tx) error {
		var n int
		return tx.QueryRow(short, `SELECT count(*) FROM public.tx_probe WHERE id = 7`).Scan(&n)
	})
	if err != nil {
		t.Fatalf("second InTx after Goexit (connection leaked?): %v", err)
	}
	assertCount(t, base, `SELECT count(*) FROM public.tx_probe WHERE id = 7`, 0)
}

// If fn already closed the transaction itself, the rollback failure is noise.
func TestInTx_ErrorAfterTxClosedNotDoubleReported(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)

	sentinel := errors.New("boom")
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if err := tx.Rollback(ctx); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("sentinel lost: %v", err)
	}
	if strings.Contains(err.Error(), "rollback") {
		t.Fatalf("tx-closed rollback error should not be joined: %q", err.Error())
	}
}
