package db

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// TxBeginner is implemented by *pgxpool.Pool and *pgx.Conn.
type TxBeginner interface {
	BeginTx(ctx context.Context, o pgx.TxOptions) (pgx.Tx, error)
}

// InTx runs fn inside a transaction with default options.
func InTx(ctx context.Context, b TxBeginner, fn func(tx pgx.Tx) error) error {
	return InTxOpts(ctx, b, pgx.TxOptions{}, fn)
}

// InTxOpts runs fn inside one transaction. It commits when fn returns nil,
// rolls back when fn returns an error or panics, and never retries.
func InTxOpts(ctx context.Context, b TxBeginner, o pgx.TxOptions, fn func(tx pgx.Tx) error) error {
	tx, err := b.BeginTx(ctx, o)
	if err != nil {
		return fmt.Errorf("db: begin: %w", err)
	}

	// finished is set once fn has returned normally and the error path or the
	// commit owns the transaction. If the deferred func runs while it is still
	// false, fn panicked or called runtime.Goexit (t.Fatal and t.FailNow do).
	// recover() returns nil during Goexit, so roll back unconditionally and only
	// re-panic when there is a panic value; otherwise the transaction and its
	// pooled connection leak.
	finished := false
	defer func() {
		if finished {
			return
		}
		r := recover()
		_ = tx.Rollback(context.WithoutCancel(ctx))
		if r != nil {
			panic(r)
		}
	}()

	if err := fn(tx); err != nil {
		// finished is set after Rollback returns: if Rollback itself panicked,
		// the deferred func must still try to release the connection.
		rbErr := tx.Rollback(context.WithoutCancel(ctx))
		finished = true
		if rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			return errors.Join(err, fmt.Errorf("db: rollback: %w", rbErr))
		}
		return err
	}

	// finished is set after Commit returns: a panic inside Commit would skip
	// pgxpool's connection release, so the deferred Rollback must still run.
	commitErr := tx.Commit(ctx)
	finished = true
	if err := commitErr; err != nil {
		return fmt.Errorf("db: commit: %w", err)
	}
	return nil
}
