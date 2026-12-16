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

	defer func() {
		if r := recover(); r != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
			panic(r)
		}
	}()

	if err := fn(tx); err != nil {
		if rbErr := tx.Rollback(context.WithoutCancel(ctx)); rbErr != nil {
			return errors.Join(err, fmt.Errorf("db: rollback: %w", rbErr))
		}
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("db: commit: %w", err)
	}
	return nil
}
