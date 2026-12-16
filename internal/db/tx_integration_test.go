//go:build integration

package db_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

func createTxProbe(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	mustExec(t, pool, `CREATE TABLE public.tx_probe (id int PRIMARY KEY, name text NOT NULL)`)
}

func TestInTx_Commit(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)
	createTxProbe(t, pool)

	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO public.tx_probe (id, name) VALUES (1, 'alpha')`)
		return err
	})
	if err != nil {
		t.Fatalf("InTx: %v", err)
	}
	assertCount(t, pool, `SELECT count(*) FROM public.tx_probe WHERE id = 1 AND name = 'alpha'`, 1)
}

func TestInTxOpts_Serializable(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)
	createTxProbe(t, pool)

	var iso string
	err := db.InTxOpts(ctx, pool, pgx.TxOptions{IsoLevel: pgx.Serializable}, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SHOW transaction_isolation`).Scan(&iso); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO public.tx_probe (id, name) VALUES (2, 'beta')`)
		return err
	})
	if err != nil {
		t.Fatalf("InTxOpts: %v", err)
	}
	if iso != "serializable" {
		t.Errorf("transaction_isolation = %q, want serializable", iso)
	}
	assertCount(t, pool, `SELECT count(*) FROM public.tx_probe WHERE id = 2`, 1)
}

func TestInTx_RollbackOnError(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)
	createTxProbe(t, pool)

	sentinel := errors.New("abort this transaction")
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO public.tx_probe (id, name) VALUES (10, 'rolled-back')`); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("InTx error = %v, want errors.Is(_, sentinel)", err)
	}
	if err != sentinel {
		t.Errorf("InTx returned %T %v, want the fn error unwrapped (%v)", err, err, sentinel)
	}
	assertCount(t, pool, `SELECT count(*) FROM public.tx_probe`, 0)

	// Pool is still usable after the rollback.
	if err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO public.tx_probe (id, name) VALUES (11, 'ok')`)
		return err
	}); err != nil {
		t.Fatalf("InTx after rollback: %v", err)
	}
	assertCount(t, pool, `SELECT count(*) FROM public.tx_probe WHERE id = 11`, 1)
}

func TestInTx_RollbackOnPanic(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewDB(t)
	createTxProbe(t, pool)

	func() {
		defer func() {
			r := recover()
			if r == nil {
				t.Fatal("InTx swallowed the panic")
			}
			if r != "boom" {
				t.Fatalf("recovered %v (%T), want \"boom\"", r, r)
			}
		}()
		_ = db.InTx(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO public.tx_probe (id, name) VALUES (20, 'panicked')`); err != nil {
				return err
			}
			panic("boom")
		})
		t.Fatal("InTx returned normally after panic")
	}()

	assertCount(t, pool, `SELECT count(*) FROM public.tx_probe`, 0)

	// Pool is still usable after the panic rollback.
	if err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO public.tx_probe (id, name) VALUES (21, 'ok')`)
		return err
	}); err != nil {
		t.Fatalf("InTx after panic: %v", err)
	}
	assertCount(t, pool, `SELECT count(*) FROM public.tx_probe WHERE id = 21`, 1)
}

func TestInTx_CtxCancelled(t *testing.T) {
	t.Run("rollback uses a non-cancelled context", func(t *testing.T) {
		pool := testutil.NewDB(t)
		createTxProbe(t, pool)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var fnErr error
		err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO public.tx_probe (id, name) VALUES (30, 'cancelled')`); err != nil {
				return err
			}
			cancel()
			fnErr = ctx.Err()
			return fnErr
		})
		if fnErr == nil {
			t.Fatal("ctx.Err() inside fn is nil")
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("InTx error = %v, want context.Canceled", err)
		}
		if err != fnErr {
			t.Errorf("InTx returned %v, want fn error unchanged (rollback must not be joined on a cancelled ctx)", err)
		}
		assertCount(t, pool, `SELECT count(*) FROM public.tx_probe`, 0)

		// Pool is still usable.
		ctx2 := context.Background()
		if err := db.InTx(ctx2, pool, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx2, `INSERT INTO public.tx_probe (id, name) VALUES (31, 'ok')`)
			return err
		}); err != nil {
			t.Fatalf("InTx with fresh ctx: %v", err)
		}
		assertCount(t, pool, `SELECT count(*) FROM public.tx_probe WHERE id = 31`, 1)
	})

	t.Run("commit on cancelled context fails wrapped", func(t *testing.T) {
		pool := testutil.NewDB(t)
		createTxProbe(t, pool)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO public.tx_probe (id, name) VALUES (40, 'no-commit')`); err != nil {
				return err
			}
			cancel()
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("InTx error = %v, want context.Canceled", err)
		}
		if !strings.HasPrefix(err.Error(), "db: commit: ") {
			t.Errorf("InTx commit error = %q, want prefix \"db: commit: \"", err.Error())
		}
		assertCount(t, pool, `SELECT count(*) FROM public.tx_probe`, 0)
	})
}
