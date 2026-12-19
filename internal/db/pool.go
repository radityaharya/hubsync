package db

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	sqlfs "hubsync/sql"
)

var hsStageSQL = sqlfs.Must("db_hs_stage.sql")

// PoolOptions configures NewPool.
type PoolOptions struct {
	MaxConns     int32        // 0 = pgxpool default
	Logger       *slog.Logger // nil = slog.Default()
	WithoutStage bool         // skip the session temp table: for read-only commands and connections
}

// NewPool parses dsn, sets AfterConnect = CreateStage unless WithoutStage is
// set, pings once. Caller closes.
func NewPool(ctx context.Context, dsn string, opt PoolOptions) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("db: parse dsn: %w", err)
	}
	if opt.MaxConns > 0 {
		cfg.MaxConns = opt.MaxConns
	}
	applyPoolDefaults(cfg)
	// pgx tracing is intentionally not wired: tracelog logs query args, and
	// those are row contents (spec section 10, Security). Any future tracer
	// must drop args. Logger stays in PoolOptions for callers that share it.
	if !opt.WithoutStage {
		cfg.AfterConnect = CreateStage
	}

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

// Pool lifetime defaults. Connections are recycled so a pooler restart, a
// failover that kept the TCP session half open, or per-session memory growth
// in the server cannot pin a long-running hub or agent forever; the jitter
// keeps a pool that was filled at once from reconnecting at once. A DSN that
// sets connect_timeout keeps its own value.
const (
	defaultMaxConnLifetime       = time.Hour
	defaultMaxConnLifetimeJitter = 5 * time.Minute
	defaultMaxConnIdleTime       = 15 * time.Minute
	defaultHealthCheckPeriod     = 30 * time.Second
	defaultConnectTimeout        = 10 * time.Second
)

func applyPoolDefaults(cfg *pgxpool.Config) {
	cfg.MaxConnLifetime = defaultMaxConnLifetime
	cfg.MaxConnLifetimeJitter = defaultMaxConnLifetimeJitter
	cfg.MaxConnIdleTime = defaultMaxConnIdleTime
	cfg.HealthCheckPeriod = defaultHealthCheckPeriod
	if cfg.ConnConfig.ConnectTimeout == 0 {
		cfg.ConnConfig.ConnectTimeout = defaultConnectTimeout
	}
}

// CreateStage runs sql/db_hs_stage.sql on one connection.
func CreateStage(ctx context.Context, conn *pgx.Conn) error {
	if _, err := conn.Exec(ctx, hsStageSQL); err != nil {
		return fmt.Errorf("db: create hs_stage: %w", err)
	}
	return nil
}
