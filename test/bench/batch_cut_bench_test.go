//go:build integration && bench

package bench_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	"hubsync/internal/outbox"
	bench "hubsync/test/bench"
)

const (
	outboxBenchBatchRows   = 20000
	outboxBenchReps        = 20
	outboxBenchChunkRows   = 10000
	outboxBenchPeer        = "bench-peer"
	outboxBenchChannel     = "trading"
	outboxBenchThresholdMS = 1000.0
	outboxBenchDefaultSize = int64(1_000_000)
	outboxBenchFullSize    = int64(10_000_000)
	outboxBenchDays        = 4
)

var outboxBenchChannels = []string{"trading", "catalog", "shared", "stocktake"}

// BenchmarkBatchCut20k_Outbox10M builds an outbox with HS_BENCH_OUTBOX_ROWS rows
// (default 1,000,000; 10,000,000 when HS_BENCH_FULL=1) across four channels
// and four daily partitions, then measures Next + CountRows + Stream of a
// 20,000-row batch to a discard writer over 20 repetitions. Threshold: under
// 1 s (spec section 12). The setup time is logged separately.
func BenchmarkBatchCut20k_Outbox10M(b *testing.B) {
	ctx := context.Background()
	size := outboxBenchDefaultSize
	if fullRun() {
		size = outboxBenchFullSize
	}
	size = envCount(b, "HS_BENCH_OUTBOX_ROWS", size)
	b.Logf("machine: %s", bench.MachineInfo())

	pool := newNamedMigratedPool(b, benchNodeID, 4)
	pgSettings, err := postgresSettings(ctx, pool)
	if err != nil {
		b.Fatalf("read postgres settings: %v", err)
	}
	b.Logf("pg settings: %s", pgSettings)

	setupStart := time.Now()
	if err := seedOutboxBench(ctx, pool, size); err != nil {
		b.Fatalf("seed outbox: %v", err)
	}
	setupDur := time.Since(setupStart)
	b.Logf("outbox setup: rows=%d setup_s=%.2f", size, setupDur.Seconds())

	cutter := outbox.New(outbox.Options{Pool: pool})
	durations := make([]time.Duration, outboxBenchReps)
	for rep := 0; rep < outboxBenchReps; rep++ {
		if _, err := pool.Exec(ctx, `DELETE FROM hs_batch WHERE peer = $1 AND channel = $2`,
			outboxBenchPeer, outboxBenchChannel); err != nil {
			b.Fatalf("reset hs_batch rep %d: %v", rep, err)
		}
		if _, err := pool.Exec(ctx, `DELETE FROM hs_cursor WHERE peer = $1 AND channel = $2`,
			outboxBenchPeer, outboxBenchChannel); err != nil {
			b.Fatalf("reset hs_cursor rep %d: %v", rep, err)
		}

		start := time.Now()
		batch, err := cutter.Next(ctx, outboxBenchPeer, outboxBenchChannel)
		if err != nil {
			b.Fatalf("Next rep %d: %v", rep, err)
		}
		if batch == nil {
			b.Fatalf("Next rep %d returned nil batch", rep)
		}
		count, err := outbox.CountRows(ctx, cutter, batch)
		if err != nil {
			b.Fatalf("CountRows rep %d: %v", rep, err)
		}
		writer := &discardRowWriter{}
		written, err := cutter.Stream(ctx, batch, writer)
		elapsed := time.Since(start)
		if err != nil {
			b.Fatalf("Stream rep %d: %v", rep, err)
		}
		if count != outboxBenchBatchRows || written != outboxBenchBatchRows || writer.n != outboxBenchBatchRows {
			b.Fatalf("rep %d: batch from_no=%d to_no=%d txn_count=%d row_count=%d; count=%d written=%d writer=%d, want %d",
				rep, batch.FromNo, batch.ToNo, batch.TxnCount, batch.RowCount,
				count, written, writer.n, outboxBenchBatchRows)
		}
		durations[rep] = elapsed
	}

	p50 := bench.Percentile(durations, 50)
	p95 := bench.Percentile(durations, 95)
	minDur := bench.Percentile(durations, 0)
	maxDur := bench.Percentile(durations, 100)
	verdict := bench.VerdictPass
	if p95 >= time.Duration(outboxBenchThresholdMS)*time.Millisecond {
		verdict = bench.VerdictMiss
	}
	b.ReportMetric(float64(p50.Microseconds())/1000, "p50-ms")
	b.ReportMetric(float64(p95.Microseconds())/1000, "p95-ms")
	b.Logf("OUTBOX_CUT size_rows=%d reps=%d batch_rows=%d setup_s=%.2f p50_ms=%.2f p95_ms=%.2f min_ms=%.2f max_ms=%.2f threshold_ms=%.0f verdict=%s",
		size, outboxBenchReps, outboxBenchBatchRows, setupDur.Seconds(),
		float64(p50.Microseconds())/1000, float64(p95.Microseconds())/1000,
		float64(minDur.Microseconds())/1000, float64(maxDur.Microseconds())/1000,
		outboxBenchThresholdMS, verdict)

	measured := fmt.Sprintf("p50 %.2f ms, p95 %.2f ms (min %.2f, max %.2f) over %d reps; 20,000 rows Next+CountRows+Stream to discard writer; setup %.1f s",
		float64(p50.Microseconds())/1000, float64(p95.Microseconds())/1000,
		float64(minDur.Microseconds())/1000, float64(maxDur.Microseconds())/1000,
		outboxBenchReps, setupDur.Seconds())
	recordBenchResult(b, bench.Result{
		Threshold: "Batch cut + stream: 20,000 rows in under 1 s on an outbox holding 10 million rows",
		Measured:  measured,
		Verdict:   verdict,
		Size:      fmt.Sprintf("outbox_rows=%d (HS_BENCH_FULL=%t)", size, fullRun()),
		Settings:  benchSettingsLine(pgSettings),
		Date:      todayUTC(),
	})
}

// seedOutboxBench fills hs_txn and hs_outbox with rows spread over four
// channels and four daily partitions, using chunked INSERT ... SELECT and
// synthetic commit numbers. Each chunk is one transaction of 10,000 rows, so a
// channel's 20,000-row batch is two whole transactions.
func seedOutboxBench(ctx context.Context, pool *pgxpool.Pool, rows int64) error {
	if rows <= 0 {
		return fmt.Errorf("seed outbox: rows must be positive, got %d", rows)
	}
	var dayText string
	if err := pool.QueryRow(ctx,
		`SELECT ((now() AT TIME ZONE 'UTC')::date)::text`).Scan(&dayText); err != nil {
		return fmt.Errorf("seed outbox: current UTC date: %w", err)
	}
	baseDay, err := time.Parse("2006-01-02", dayText)
	if err != nil {
		return fmt.Errorf("seed outbox: parse current date %q: %w", dayText, err)
	}
	if _, err := pool.Exec(ctx, `SELECT hs_ensure_partitions($1::date, $2)`, dayText, outboxBenchDays); err != nil {
		return fmt.Errorf("seed outbox: ensure partitions: %w", err)
	}
	for i, ch := range outboxBenchChannels {
		if _, err := pool.Exec(ctx,
			`INSERT INTO hs_channel (channel, priority, max_rows)
			 VALUES ($1, $2, $3)
			 ON CONFLICT (channel) DO UPDATE SET priority = EXCLUDED.priority, max_rows = EXCLUDED.max_rows`,
			ch, 10*(i+1), outboxBenchBatchRows); err != nil {
			return fmt.Errorf("seed outbox: insert channel %s: %w", ch, err)
		}
	}

	chunks := (rows + outboxBenchChunkRows - 1) / outboxBenchChunkRows
	for i := int64(0); i < chunks; i++ {
		ch := outboxBenchChannels[i%int64(len(outboxBenchChannels))]
		day := baseDay.AddDate(0, 0, int((i/int64(len(outboxBenchChannels)))%outboxBenchDays)).Format("2006-01-02")
		base := i * outboxBenchChunkRows
		rowCount := int64(outboxBenchChunkRows)
		if remain := rows - base; remain < rowCount {
			rowCount = remain
		}
		commitNo := i + 1
		err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
			// The deferred hs_commit_ticket trigger reads these per-transaction
			// settings at commit, exactly as hs_register would have set them.
			if _, err := tx.Exec(ctx,
				`SELECT set_config('hubsync.commit_no', $1, true),
				        set_config($2, $3, true)`,
				strconv.FormatInt(commitNo, 10),
				"hubsync.rows_"+ch, strconv.FormatInt(rowCount, 10)); err != nil {
				return fmt.Errorf("set capture settings: %w", err)
			}
			if _, err := tx.Exec(ctx,
				`INSERT INTO hs_txn (day, channel, commit_no, row_count)
				 VALUES ($1::date, $2, $3, $4)`,
				day, ch, commitNo, rowCount); err != nil {
				return fmt.Errorf("insert hs_txn: %w", err)
			}
			if _, err := tx.Exec(ctx,
				`INSERT INTO hs_outbox (day, channel, origin, table_name, op, pk, row_data)
				 SELECT $1::date, $2, $3, 'public.stocktake_line', 'I',
				        jsonb_build_object(
				          'store_id', (g % 500)::int + 1,
				          'stocktake_id', (g / 100000) + 1,
				          'line_no', (g % 100000)::int + 1),
				        jsonb_build_object(
				          'store_id', (g % 500)::int + 1,
				          'stocktake_id', (g / 100000) + 1,
				          'line_no', (g % 100000)::int + 1,
				          'item_id', (g % 10000) + 1,
				          'sku', 'SKU-' || ((g % 10000) + 1),
				          'counted_qty', 1,
				          'counted_at', '2026-12-16T00:00:00Z',
				          'counted_by', 'store',
				          'note', 'count',
				          'updated_at', '2026-12-16T00:00:00Z')
				   FROM generate_series($4::bigint, $5::bigint) AS g`,
				day, ch, benchNodeID, base+1, base+rowCount); err != nil {
				return fmt.Errorf("insert hs_outbox: %w", err)
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("seed outbox chunk %d (channel %s day %s): %w", i, ch, day, err)
		}
	}
	if _, err := pool.Exec(ctx, `ANALYZE hs_txn`); err != nil {
		return fmt.Errorf("analyze hs_txn: %w", err)
	}
	if _, err := pool.Exec(ctx, `ANALYZE hs_outbox`); err != nil {
		return fmt.Errorf("analyze hs_outbox: %w", err)
	}
	return nil
}
