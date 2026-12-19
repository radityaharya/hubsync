package insight

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/console/dto"
)

type failedBatch struct {
	peer      string
	batchID   string
	channel   string
	lastError string
	createdAt time.Time
}

type hourAgg struct {
	channel string
	bucket  time.Time
	rows    int64
}

type tableAgg struct {
	table string
	rows  int64
}

type conflictAgg struct {
	table  string
	origin string
	count  int64
}

type dbActivity struct {
	connections    int
	maxConnections int
	lockWaiters    int
}

func (i *Insight) queryWarn(name string, err error) {
	if err == nil {
		return
	}
	i.log.Warn("console: insight query failed", "query", name, "error", err)
}

func (i *Insight) oldestUnsynced(ctx context.Context, now time.Time) dto.OldestUnsynced {
	var out dto.OldestUnsynced
	if i.pool == nil {
		return out
	}
	var nodeID string
	var startedAt time.Time
	var lastSeen *time.Time
	err := i.pool.QueryRow(ctx, sqlOldestUnsynced).Scan(&nodeID, &startedAt, &lastSeen)
	if errors.Is(err, pgx.ErrNoRows) {
		return out
	}
	if err != nil {
		i.queryWarn("oldest_unsynced", err)
		return out
	}
	seconds := now.Sub(startedAt).Seconds()
	if seconds < 0 {
		seconds = 0
	}
	offline := lastSeen == nil || now.Sub(*lastSeen) > 60*time.Second
	return dto.OldestUnsynced{Seconds: seconds, Spoke: nodeID, Offline: offline}
}

func (i *Insight) failingSince(ctx context.Context) *time.Time {
	if i.pool == nil {
		return nil
	}
	var since *time.Time
	if err := i.pool.QueryRow(ctx, sqlFailingSince).Scan(&since); err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			i.queryWarn("failing_since", err)
		}
		return nil
	}
	return since
}

const maxFailedBatches = 1000

// failedBatches returns the newest maxFailedBatches failed batches and whether
// older failed batches exist beyond that cap.
func (i *Insight) failedBatches(ctx context.Context) ([]failedBatch, bool) {
	if i.pool == nil {
		return nil, false
	}
	rows, err := i.pool.Query(ctx, sqlFailedBatches, maxFailedBatches+1)
	if err != nil {
		i.queryWarn("failed_batches", err)
		return nil, false
	}
	defer rows.Close()
	var out []failedBatch
	for rows.Next() {
		var b failedBatch
		if err := rows.Scan(&b.peer, &b.batchID, &b.channel, &b.lastError, &b.createdAt); err != nil {
			i.queryWarn("failed_batches", err)
			return nil, false
		}
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		i.queryWarn("failed_batches", err)
		return nil, false
	}
	if len(out) > maxFailedBatches {
		return out[:maxFailedBatches], true
	}
	return out, false
}

func (i *Insight) nodeZones(ctx context.Context) map[string]string {
	out := map[string]string{}
	if i.pool == nil {
		return out
	}
	rows, err := i.pool.Query(ctx, sqlNodeMeta)
	if err != nil {
		i.queryWarn("node_meta", err)
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			i.queryWarn("node_meta", err)
			return out
		}
		node := strings.TrimPrefix(key, "node_meta:")
		if zone := parseZone(value); zone != "" {
			out[node] = zone
		}
	}
	if err := rows.Err(); err != nil {
		i.queryWarn("node_meta", err)
	}
	return out
}

func parseZone(raw string) string {
	var meta struct {
		Zone string `json:"zone"`
	}
	if err := json.Unmarshal([]byte(raw), &meta); err != nil {
		return ""
	}
	return strings.TrimSpace(meta.Zone)
}

func (i *Insight) changesByHour(ctx context.Context, start, end time.Time) []hourAgg {
	if i.pool == nil {
		return nil
	}
	rows, err := i.pool.Query(ctx, sqlChangesByHour, start, end)
	if err != nil {
		i.queryWarn("changes_by_hour", err)
		return nil
	}
	defer rows.Close()
	var out []hourAgg
	for rows.Next() {
		var a hourAgg
		if err := rows.Scan(&a.channel, &a.bucket, &a.rows); err != nil {
			i.queryWarn("changes_by_hour", err)
			return nil
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		i.queryWarn("changes_by_hour", err)
		return nil
	}
	return out
}

func (i *Insight) changesByTable(ctx context.Context, start, end time.Time) []tableAgg {
	if i.pool == nil {
		return nil
	}
	rows, err := i.pool.Query(ctx, sqlChangesByTable, start, end)
	if err != nil {
		i.queryWarn("changes_by_table", err)
		return nil
	}
	defer rows.Close()
	var out []tableAgg
	for rows.Next() {
		var a tableAgg
		if err := rows.Scan(&a.table, &a.rows); err != nil {
			i.queryWarn("changes_by_table", err)
			return nil
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		i.queryWarn("changes_by_table", err)
		return nil
	}
	return out
}

func (i *Insight) conflictCounts(ctx context.Context, start, end time.Time) []conflictAgg {
	if i.pool == nil {
		return nil
	}
	rows, err := i.pool.Query(ctx, sqlConflicts, start, end)
	if err != nil {
		i.queryWarn("conflicts", err)
		return nil
	}
	defer rows.Close()
	var out []conflictAgg
	for rows.Next() {
		var a conflictAgg
		if err := rows.Scan(&a.table, &a.origin, &a.count); err != nil {
			i.queryWarn("conflicts", err)
			return nil
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		i.queryWarn("conflicts", err)
		return nil
	}
	return out
}

func (i *Insight) rateSums(ctx context.Context, start, end time.Time, stepSeconds int64) (inRows, outRows map[int64]int64, inOK, outOK bool) {
	if i.pool == nil {
		return nil, nil, false, false
	}
	scan := func(query, name string) (map[int64]int64, bool) {
		rows, err := i.pool.Query(ctx, query, start, end, float64(stepSeconds))
		if err != nil {
			i.queryWarn(name, err)
			return nil, false
		}
		defer rows.Close()
		out := map[int64]int64{}
		for rows.Next() {
			var bucket, n int64
			if err := rows.Scan(&bucket, &n); err != nil {
				i.queryWarn(name, err)
				return nil, false
			}
			out[bucket] = n
		}
		if err := rows.Err(); err != nil {
			i.queryWarn(name, err)
			return nil, false
		}
		return out, true
	}
	inRows, inOK = scan(sqlRatesIn, "rates_in")
	outRows, outOK = scan(sqlRatesOut, "rates_out")
	return inRows, outRows, inOK, outOK
}

func (i *Insight) dbStats(ctx context.Context) (hit, read int64, ok bool) {
	if i.pool == nil {
		return 0, 0, false
	}
	if err := i.pool.QueryRow(ctx, sqlDBStats).Scan(&hit, &read); err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			i.queryWarn("db_stats", err)
		}
		return 0, 0, false
	}
	return hit, read, true
}

func (i *Insight) dbActivityStats(ctx context.Context) (dbActivity, bool) {
	if i.pool == nil {
		return dbActivity{}, false
	}
	var a dbActivity
	if err := i.pool.QueryRow(ctx, sqlDBActivity).Scan(&a.connections, &a.maxConnections, &a.lockWaiters); err != nil {
		i.queryWarn("db_activity", err)
		return dbActivity{}, false
	}
	return a, true
}

func (i *Insight) hasPgStatStatements(ctx context.Context) (bool, error) {
	if i.pool == nil {
		return false, errors.New("no database pool")
	}
	var n int
	if err := i.pool.QueryRow(ctx, sqlHasPgStatStatements).Scan(&n); err != nil {
		return false, err
	}
	return n > 0, nil
}

func (i *Insight) slowStatements(ctx context.Context) []dto.StatementStat {
	out := []dto.StatementStat{}
	if i.pool == nil {
		return out
	}
	rows, err := i.pool.Query(ctx, sqlSlowStatements)
	if err != nil {
		i.queryWarn("pg_stat_statements", err)
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var query string
		var calls int64
		var meanMs, totalMs float64
		if err := rows.Scan(&query, &calls, &meanMs, &totalMs); err != nil {
			i.queryWarn("pg_stat_statements", err)
			return out
		}
		out = append(out, dto.StatementStat{
			Text:      truncateNormalisedSQL(query, 200),
			Calls:     calls,
			MeanMs:    meanMs,
			TotalSecs: totalMs / 1000,
		})
	}
	if err := rows.Err(); err != nil {
		i.queryWarn("pg_stat_statements", err)
		return []dto.StatementStat{}
	}
	return out
}

func (i *Insight) hubStorage(ctx context.Context) (bytes int64, days int, ok bool) {
	if i.pool == nil {
		return 0, 0, false
	}
	var d int64
	if err := i.pool.QueryRow(ctx, sqlHubStorage).Scan(&bytes, &d); err != nil {
		i.queryWarn("hub_storage", err)
		return 0, 0, false
	}
	return bytes, int(d), true
}

func truncateNormalisedSQL(s string, maxRunes int) string {
	cleaned := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
	cleaned = strings.TrimSpace(cleaned)
	if utf8.RuneCountInString(cleaned) <= maxRunes {
		return cleaned
	}
	return string([]rune(cleaned)[:maxRunes]) + "..."
}
