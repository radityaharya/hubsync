//go:build integration && bench

package profile_test

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/capture"
	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

const (
	profileRows    = 30000
	profileBare    = "prof_stmt_bare"
	profileCap     = "prof_stmt_cap"
	profileChannel = "stocktake"
)

// profilePool returns a pool on a fresh migrated database, using HS_PG_DSN when
// set (the shared throwaway container) and testcontainers otherwise.
func profilePool(tb testing.TB) *pgxpool.Pool {
	tb.Helper()
	return testutil.NewMigratedDB(tb, "bench-store")
}

func mustExec(tb testing.TB, pool *pgxpool.Pool, sql string, args ...any) {
	tb.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		tb.Fatalf("profile: exec %q: %v", truncateSQL(sql), err)
	}
}

func truncateSQL(sql string) string {
	sql = strings.Join(strings.Fields(sql), " ")
	if len(sql) > 120 {
		return sql[:120] + "..."
	}
	return sql
}

// createProfileTable creates the same 6-column table shape as
// test/bench/statement_bench_test.go.
func createProfileTable(tb testing.TB, pool *pgxpool.Pool, name string) {
	tb.Helper()
	ddl := fmt.Sprintf(`CREATE TABLE %s (
		id         bigint PRIMARY KEY,
		store_id   int NOT NULL,
		sku        text NOT NULL,
		qty        int NOT NULL,
		amount     bigint NOT NULL,
		counted_at timestamptz NOT NULL DEFAULT '2026-12-16 00:00:00+00'
	)`, quoteIdent(name))
	mustExec(tb, pool, ddl)
}

func seedProfileTable(tb testing.TB, pool *pgxpool.Pool, name string) {
	tb.Helper()
	seed := fmt.Sprintf(`INSERT INTO %s (id, store_id, sku, qty, amount)
		SELECT g, 17, 'SKU-' || g, 1, g * 100
		FROM generate_series(1, %d) AS g`, quoteIdent(name), profileRows)
	mustExec(tb, pool, seed)
}

func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// installStatementCapture installs the generated statement-mode triggers from
// internal/capture (the product generator) on name.
func installStatementCapture(tb testing.TB, pool *pgxpool.Pool, name string) {
	tb.Helper()
	script, err := capture.Install(capture.Table{
		Schema:  "public",
		Name:    name,
		Channel: profileChannel,
		PKCols:  []string{"id"},
		Mode:    "statement",
	})
	if err != nil {
		tb.Fatalf("profile: capture.Install(%s): %v", name, err)
	}
	for _, fn := range script.Functions {
		mustExec(tb, pool, fn)
	}
	for _, trig := range script.Triggers {
		mustExec(tb, pool, trig)
	}
	mustExec(tb, pool, script.NoTruncate)
}

// workloadSQL returns the three statement shapes:
//
//	all  - the benchmark UPDATE, all 30,000 rows change value
//	some - 30,000 rows updated, 3,000 change value (id % 10 = 0)
//	none - 30,000 rows updated, no value changes
func workloadSQL(table, kind string) string {
	tbl := quoteIdent(table)
	switch kind {
	case "all":
		return fmt.Sprintf("UPDATE %s SET qty = qty + 1, amount = amount + 1", tbl)
	case "some":
		return fmt.Sprintf("UPDATE %s SET qty = qty, amount = amount + CASE WHEN id %% 10 = 0 THEN 1 ELSE 0 END", tbl)
	case "none":
		return fmt.Sprintf("UPDATE %s SET qty = qty, amount = amount", tbl)
	default:
		panic("profile: unknown workload kind " + kind)
	}
}

// sample is one timed UPDATE with the host load at the time it ran.
type sample struct {
	ms      float64
	walByte int64
	l1      float64
	l5      float64
	l15     float64
}

func loadavg() (l1, l5, l15 float64) {
	b, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return 0, 0, 0
	}
	fields := strings.Fields(string(b))
	if len(fields) < 3 {
		return 0, 0, 0
	}
	l1, _ = strconv.ParseFloat(fields[0], 64)
	l5, _ = strconv.ParseFloat(fields[1], 64)
	l15, _ = strconv.ParseFloat(fields[2], 64)
	return l1, l5, l15
}

// currentLSN uses the WAL insert location, not the write location: the shared
// test server runs with synchronous_commit=off, so the write LSN lags.
// lsnQuerier is implemented by *pgxpool.Pool and *pgxpool.Conn.
type lsnQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// currentLSN uses the WAL insert location, not the write location: the shared
// test server runs with synchronous_commit=off, so the write LSN lags.
func currentLSN(q lsnQuerier) (string, error) {
	var lsn string
	err := q.QueryRow(context.Background(), "SELECT pg_current_wal_insert_lsn()::text").Scan(&lsn)
	return lsn, err
}

func walBytes(q lsnQuerier, before, after string) (int64, error) {
	var n int64
	err := q.QueryRow(context.Background(),
		"SELECT pg_wal_lsn_diff($1::pg_lsn, $2::pg_lsn)", after, before).Scan(&n)
	return n, err
}

// timeUpdate runs query in one transaction and records wall time and WAL bytes.
func timeUpdate(tb testing.TB, pool *pgxpool.Pool, query string) sample {
	tb.Helper()
	before, err := currentLSN(pool)
	if err != nil {
		tb.Fatalf("profile: current_wal_lsn before: %v", err)
	}
	l1, l5, l15 := loadavg()
	start := time.Now()
	err = db.InTx(context.Background(), pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(context.Background(), query); err != nil {
			return fmt.Errorf("profile: exec: %w", err)
		}
		return nil
	})
	elapsed := time.Since(start)
	if err != nil {
		tb.Fatalf("profile: update %q: %v", truncateSQL(query), err)
	}
	after, err := currentLSN(pool)
	if err != nil {
		tb.Fatalf("profile: current_wal_lsn after: %v", err)
	}
	wal, err := walBytes(pool, before, after)
	if err != nil {
		tb.Fatalf("profile: pg_wal_lsn_diff: %v", err)
	}
	return sample{ms: float64(elapsed) / float64(time.Millisecond), walByte: wal, l1: l1, l5: l5, l15: l15}
}

// timeUpdateConn is timeUpdate on one dedicated connection, for session GUC
// experiments (for example SET jit = off).
func timeUpdateConn(tb testing.TB, conn *pgxpool.Conn, query string) sample {
	tb.Helper()
	before, err := currentLSN(conn)
	if err != nil {
		tb.Fatalf("profile: current_wal_insert_lsn before: %v", err)
	}
	l1, l5, l15 := loadavg()
	start := time.Now()
	tx, err := conn.Begin(context.Background())
	if err != nil {
		tb.Fatalf("profile: begin: %v", err)
	}
	if _, err := tx.Exec(context.Background(), query); err != nil {
		tb.Fatalf("profile: exec %q: %v", truncateSQL(query), err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		tb.Fatalf("profile: commit: %v", err)
	}
	elapsed := time.Since(start)
	after, err := currentLSN(conn)
	if err != nil {
		tb.Fatalf("profile: current_wal_insert_lsn after: %v", err)
	}
	wal, err := walBytes(conn, before, after)
	if err != nil {
		tb.Fatalf("profile: pg_wal_lsn_diff: %v", err)
	}
	return sample{ms: float64(elapsed) / float64(time.Millisecond), walByte: wal, l1: l1, l5: l5, l15: l15}
}

func medianMS(samples []sample) float64 {
	if len(samples) == 0 {
		return 0
	}
	xs := make([]float64, len(samples))
	for i, s := range samples {
		xs[i] = s.ms
	}
	sort.Float64s(xs)
	n := len(xs)
	if n%2 == 1 {
		return xs[n/2]
	}
	return (xs[n/2-1] + xs[n/2]) / 2
}

func minMS(samples []sample) float64 {
	if len(samples) == 0 {
		return 0
	}
	m := samples[0].ms
	for _, s := range samples[1:] {
		if s.ms < m {
			m = s.ms
		}
	}
	return m
}

func medianWAL(samples []sample) int64 {
	if len(samples) == 0 {
		return 0
	}
	xs := make([]int64, len(samples))
	for i, s := range samples {
		xs[i] = s.walByte
	}
	sort.Slice(xs, func(i, j int) bool { return xs[i] < xs[j] })
	return xs[len(xs)/2]
}

func minWAL(samples []sample) int64 {
	if len(samples) == 0 {
		return 0
	}
	m := samples[0].walByte
	for _, s := range samples[1:] {
		if s.walByte < m {
			m = s.walByte
		}
	}
	return m
}

func logSamples(tb testing.TB, label string, samples []sample) {
	tb.Helper()
	for i, s := range samples {
		tb.Logf("%s rep %d: %.3f ms wal=%dB load1=%.1f load5=%.1f load15=%.1f",
			label, i+1, s.ms, s.walByte, s.l1, s.l5, s.l15)
	}
	tb.Logf("%s summary: median=%.3f ms min=%.3f ms median_wal=%dB min_wal=%dB",
		label, medianMS(samples), minMS(samples), medianWAL(samples), minWAL(samples))
}

// lowLoad returns samples whose 1-minute load average is at most 20.
func lowLoad(samples []sample) []sample {
	out := make([]sample, 0, len(samples))
	for _, s := range samples {
		if s.l1 <= 20 {
			out = append(out, s)
		}
	}
	return out
}

func outboxCount(tb testing.TB, pool *pgxpool.Pool) int64 {
	tb.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM hs_outbox").Scan(&n); err != nil {
		tb.Fatalf("profile: count hs_outbox: %v", err)
	}
	return n
}
