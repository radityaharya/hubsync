package db

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	sqlfs "hubsync/sql"
)

var hsStageSQL = sqlfs.Must("db_hs_stage.sql")

// PoolOptions configures NewPool.
type PoolOptions struct {
	MaxConns int32        // 0 = pgxpool default
	Logger   *slog.Logger // nil = slog.Default()
}

// NewPool parses dsn, sets AfterConnect = CreateStage, pings once. Caller closes.
func NewPool(ctx context.Context, dsn string, opt PoolOptions) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("db: parse dsn: %w", err)
	}
	if opt.MaxConns > 0 {
		cfg.MaxConns = opt.MaxConns
	}
	// pgx v5 has no slog hook on ConnConfig; Logger is resolved for callers
	// that share it with the rest of the process and reserved for tracer wiring.
	logger := opt.Logger
	if logger == nil {
		logger = slog.Default()
	}
	_ = logger
	cfg.AfterConnect = CreateStage

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("db: new pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("db: ping: %w", err)
	}
	return pool, nil
}

// CreateStage runs sql/db_hs_stage.sql on one connection.
func CreateStage(ctx context.Context, conn *pgx.Conn) error {
	if _, err := conn.Exec(ctx, hsStageSQL); err != nil {
		return fmt.Errorf("db: create hs_stage: %w", err)
	}
	return nil
}
