//go:build integration && bench

package bench_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	"hubsync/internal/testutil"
	"hubsync/internal/wire"
	bench "hubsync/test/bench"
)

// fullRun reports whether the large, stocktake-night-sized run was requested.
func fullRun() bool {
	return os.Getenv("HS_BENCH_FULL") == "1"
}

// envCount returns the parsed integer count in env var name, or def when unset.
func envCount(tb testing.TB, name string, def int64) int64 {
	tb.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return def
	}
	n, err := bench.ParseCount(raw)
	if err != nil {
		tb.Fatalf("test/bench: %s: %v", name, err)
	}
	return n
}

// envInt returns envCount converted to int.
func envInt(tb testing.TB, name string, def int) int {
	tb.Helper()
	return int(envCount(tb, name, int64(def)))
}

// newNamedMigratedPool creates a fresh migrated database for nodeID and reopens
// it with maxConns connections when maxConns > 0.
func newNamedMigratedPool(tb testing.TB, nodeID string, maxConns int32) *pgxpool.Pool {
	tb.Helper()
	base := testutil.NewMigratedDB(tb, nodeID)
	if maxConns <= 0 {
		return base
	}
	dsn := testutil.DSN(tb, base)
	base.Close()
	pool, err := db.NewPool(context.Background(), dsn, db.PoolOptions{MaxConns: maxConns})
	if err != nil {
		tb.Fatalf("test/bench: open pool: %v", err)
	}
	tb.Cleanup(pool.Close)
	return pool
}

var pgSettingNames = []string{
	"server_version",
	"shared_buffers",
	"work_mem",
	"max_wal_size",
	"min_wal_size",
	"synchronous_commit",
	"fsync",
	"full_page_writes",
	"wal_compression",
	"checkpoint_timeout",
	"max_connections",
}

// postgresSettings returns the current values of the settings the benchmarks
// care about as a one-line string.
func postgresSettings(ctx context.Context, pool *pgxpool.Pool) (string, error) {
	rows, err := pool.Query(ctx,
		`SELECT t.name, current_setting(t.name)
		   FROM unnest($1::text[]) AS t(name)
		  ORDER BY t.name`, pgSettingNames)
	if err != nil {
		return "", fmt.Errorf("read pg_settings: %w", err)
	}
	defer rows.Close()
	var parts []string
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return "", fmt.Errorf("scan pg_settings: %w", err)
		}
		parts = append(parts, name+"="+value)
	}
	if err := rows.Err(); err != nil {
		return "", fmt.Errorf("pg_settings rows: %w", err)
	}
	return strings.Join(parts, ", "), nil
}

// benchSettingsLine is the Settings column value stored in results.
func benchSettingsLine(pgSettings string) string {
	return "host[" + bench.MachineInfo() + "]; pg[" + pgSettings + "]"
}

// todayUTC returns the benchmark result date.
func todayUTC() string {
	return time.Now().UTC().Format("2006-01-02")
}

// recordBenchResult appends r to HS_BENCH_RESULTS_JSON when that path is set.
func recordBenchResult(tb testing.TB, r bench.Result) {
	tb.Helper()
	path := os.Getenv("HS_BENCH_RESULTS_JSON")
	if path == "" {
		return
	}
	if r.Date == "" {
		r.Date = todayUTC()
	}
	if err := bench.AppendResult(path, r); err != nil {
		tb.Fatalf("test/bench: record result: %v", err)
	}
}

// discardRowWriter consumes streamed rows without keeping them.
type discardRowWriter struct {
	n int
}

func (w *discardRowWriter) WriteRow(r *wire.Row) error {
	if r == nil {
		return fmt.Errorf("discard writer: nil row")
	}
	w.n++
	return nil
}

// execOneTxOn runs one statement in its own transaction on a pool or a single
// pgx connection, wrapping errors with %w.
func execOneTxOn(ctx context.Context, beginner db.TxBeginner, query string, args ...any) error {
	return db.InTx(ctx, beginner, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, query, args...); err != nil {
			return fmt.Errorf("exec: %w", err)
		}
		return nil
	})
}

// truncateTables truncates the named schema-qualified tables outside any
// benchmark timer. RESTART IDENTITY keeps generated ids small.
func truncateTables(ctx context.Context, pool *pgxpool.Pool, qualified ...string) error {
	quoted := make([]string, len(qualified))
	for i, q := range qualified {
		parts := strings.SplitN(q, ".", 2)
		if len(parts) != 2 {
			return fmt.Errorf("truncate: table %q is not schema-qualified", q)
		}
		quoted[i] = pgx.Identifier{parts[0], parts[1]}.Sanitize()
	}
	if _, err := pool.Exec(ctx, "TRUNCATE TABLE "+strings.Join(quoted, ", ")+" RESTART IDENTITY"); err != nil {
		return fmt.Errorf("truncate: %w", err)
	}
	return nil
}
