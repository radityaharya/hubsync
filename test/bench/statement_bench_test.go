//go:build integration

package bench_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	statementRows          = 30000
	statementTableBare     = "bench_stmt_bare"
	statementTableCaptured = "bench_stmt_cap"
)

// installStatementCapture is the statement-mode hook. The per-table trigger
// generator lands with internal/capture (M1-capgen); until then it skips so the
// statement benchmarks compile and stay skipped.
func installStatementCapture(tb testing.TB, pool *pgxpool.Pool, table string) bool {
	tb.Helper()
	tb.Skip("statement-mode generator lands with internal/capture (M1-capgen)")
	return false
}

func createStatementTable(tb testing.TB, pool *pgxpool.Pool, name string) {
	tb.Helper()
	tbl := qualifiedTable(name)
	ddl := fmt.Sprintf(`CREATE TABLE %s (
		id         bigint PRIMARY KEY,
		store_id   int NOT NULL,
		sku        text NOT NULL,
		qty        int NOT NULL,
		amount     bigint NOT NULL,
		counted_at timestamptz NOT NULL DEFAULT '2026-12-16 00:00:00+00'
	)`, tbl)
	if _, err := pool.Exec(context.Background(), ddl); err != nil {
		tb.Fatalf("test/bench: create statement table %s: %v", name, err)
	}
}

func seedStatementTable(tb testing.TB, pool *pgxpool.Pool, name string) {
	tb.Helper()
	tbl := qualifiedTable(name)
	seed := fmt.Sprintf(`INSERT INTO %s (id, store_id, sku, qty, amount)
		SELECT g, 17, 'SKU-' || g, 1, g * 100
		FROM generate_series(1, %d) AS g`, tbl, statementRows)
	if _, err := pool.Exec(context.Background(), seed); err != nil {
		tb.Fatalf("test/bench: seed statement table %s: %v", name, err)
	}
}

// BenchmarkCaptureStatement_Update30k compares a 30,000-row UPDATE on a bare
// table with the same UPDATE on a table using statement-mode capture. The
// target is under 2x bare statement time. It is skipped until the statement
// generator in internal/capture (M1-capgen) lands.
func BenchmarkCaptureStatement_Update30k(b *testing.B) {
	b.Helper()
	ctx := context.Background()
	pool := newBenchPool(b, 0)
	createStatementTable(b, pool, statementTableBare)
	createStatementTable(b, pool, statementTableCaptured)
	if !installStatementCapture(b, pool, statementTableCaptured) {
		return
	}
	seedStatementTable(b, pool, statementTableBare)
	seedStatementTable(b, pool, statementTableCaptured)

	update := func(b *testing.B, table string) {
		b.Helper()
		query := fmt.Sprintf("UPDATE %s SET qty = qty + 1, amount = amount + 1", qualifiedTable(table))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := execOneTx(ctx, pool, query); err != nil {
				b.Fatalf("update %s iteration %d: %v", table, i, err)
			}
		}
	}

	b.Run("Bare", func(b *testing.B) {
		update(b, statementTableBare)
	})
	b.Run("Captured", func(b *testing.B) {
		update(b, statementTableCaptured)
	})
}
