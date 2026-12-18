//go:build integration && bench

package bench_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

const (
	benchNodeID = "bench-store"
	benchSchema = "public"
)

// newBenchPool returns a pool on a fresh migrated database. maxConns <= 0
// keeps the default pool size; larger values reopen the pool with that limit
// so parallel commit-ticket workers do not queue on the pool.
func newBenchPool(tb testing.TB, maxConns int32) *pgxpool.Pool {
	tb.Helper()
	base := testutil.NewMigratedDB(tb, benchNodeID)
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

// qualifiedTable returns a schema-qualified identifier safe for generated SQL.
func qualifiedTable(name string) string {
	return pgx.Identifier{benchSchema, name}.Sanitize()
}

// createCaptureTable creates a 10-column table. When captured is true it also
// installs the row-mode AFTER INSERT OR UPDATE OR DELETE trigger using
// hs_capture_row on channel trading with primary key column id.
func createCaptureTable(tb testing.TB, pool *pgxpool.Pool, name string, captured bool) {
	tb.Helper()
	ctx := context.Background()
	tbl := qualifiedTable(name)
	ddl := fmt.Sprintf(`CREATE TABLE %s (
		id         bigint GENERATED ALWAYS AS IDENTITY (CACHE 1000) PRIMARY KEY,
		store_id   int NOT NULL,
		sku        text NOT NULL,
		qty        int NOT NULL,
		amount     bigint NOT NULL,
		note1      text NOT NULL,
		note2      text NOT NULL,
		note3      text NOT NULL,
		flag       boolean NOT NULL,
		created_at timestamptz NOT NULL DEFAULT '2026-12-16 00:00:00+00'
	)`, tbl)
	if _, err := pool.Exec(ctx, ddl); err != nil {
		tb.Fatalf("test/bench: create table %s: %v", name, err)
	}
	if !captured {
		return
	}
	trig := fmt.Sprintf(`CREATE TRIGGER hs_cap_row
		AFTER INSERT OR UPDATE OR DELETE ON %s
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading', 'id')`, tbl)
	if _, err := pool.Exec(ctx, trig); err != nil {
		tb.Fatalf("test/bench: create capture trigger on %s: %v", name, err)
	}
}

// singleRowArgs returns the 8 bind values for the 8 non-generated columns.
func singleRowArgs() []any {
	return []any{
		int64(17),
		"SKU-0001",
		int32(2),
		int64(12500000),
		"note one",
		"note two",
		"note three",
		true,
	}
}

// singleInsertSQL builds the single-row INSERT query for a capture table.
func singleInsertSQL(table string) string {
	return fmt.Sprintf(`INSERT INTO %s
		(store_id, sku, qty, amount, note1, note2, note3, flag)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`, qualifiedTable(table))
}

// batchInsertSQL builds one multi-row INSERT with rows*8 bind parameters.
func batchInsertSQL(table string, rows int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "INSERT INTO %s (store_id, sku, qty, amount, note1, note2, note3, flag) VALUES ",
		qualifiedTable(table))
	for i := 0; i < rows; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		base := i * 8
		fmt.Fprintf(&b, "($%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d)",
			base+1, base+2, base+3, base+4, base+5, base+6, base+7, base+8)
	}
	return b.String()
}

// repeatArgs returns rows copies of the 8 bind values.
func repeatArgs(row []any, rows int) []any {
	out := make([]any, 0, len(row)*rows)
	for i := 0; i < rows; i++ {
		out = append(out, row...)
	}
	return out
}

// execOneTx runs one statement in its own transaction and wraps errors with %w.
func execOneTx(ctx context.Context, pool *pgxpool.Pool, query string, args ...any) error {
	return db.InTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, query, args...); err != nil {
			return fmt.Errorf("exec: %w", err)
		}
		return nil
	})
}

const (
	lowerIsBetter  = "lower"
	higherIsBetter = "higher"
)

// perfMetric logs one tracked measurement in the line format that
// test/bench/cmd/perfreport reads from go test -v output. gate marks metrics
// that fail CI when they regress against the main history; the others are shown
// for context only.
func perfMetric(tb testing.TB, name string, value float64, unit, better string, gate bool) {
	tb.Helper()
	tb.Logf("PERF name=%s value=%.6g unit=%s better=%s gate=%t", name, value, unit, better, gate)
}
