package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	sqlfs "hubsync/sql"
)

var (
	sqlTelemetryRead  = sqlfs.Must("hub_telemetry_read.sql")
	sqlTelemetryFleet = sqlfs.Must("hub_telemetry_fleet.sql")
)

const storeTelemetryKeyPrefix = "telemetry:"

// LagInfo is the per-channel spoke-to-hub lag stored with the telemetry
// report (the existing hello lag object).
type LagInfo struct {
	PendingTxns int64 `json:"pending_txns"`
	OldestAgeS  int64 `json:"oldest_age_s"`
}

// Telemetry is the latest agent gauge report stored by the hub in hs_meta
// under key telemetry:<node_id> (D-027). Absent pointer fields mean unknown.
type Telemetry struct {
	At               *time.Time `json:"at,omitempty"`
	UptimeS          *int64     `json:"uptime_s,omitempty"`
	DiskFreeBytes    *int64     `json:"disk_free_bytes,omitempty"`
	DiskTotalBytes   *int64     `json:"disk_total_bytes,omitempty"`
	DBBytes          *int64     `json:"db_bytes,omitempty"`
	OutboxRows       *int64     `json:"outbox_rows,omitempty"`
	OutboxOldestAgeS *int64     `json:"outbox_oldest_age_s,omitempty"`
	// CaptureMeanMs is the mean time per call of the capture functions
	// since PostgreSQL last reset the function statistics, available when
	// track_functions allows it; omitted otherwise. No percentiles exist.
	CaptureMeanMs     *float64           `json:"capture_mean_ms,omitempty"`
	MemoryBytes       *int64             `json:"memory_bytes,omitempty"`
	Goroutines        *int64             `json:"goroutines,omitempty"`
	OldestOpenTxnAgeS *int64             `json:"oldest_open_txn_age_s,omitempty"`
	Compression       string             `json:"compression,omitempty"`
	RTTMs             *float64           `json:"rtt_ms,omitempty"`
	Retries           *int64             `json:"retries,omitempty"`
	Timeouts          *int64             `json:"timeouts,omitempty"`
	SentTodayRows     *int64             `json:"sent_today_rows,omitempty"`
	ReceivedTodayRows *int64             `json:"received_today_rows,omitempty"`
	BacklogRows       *int64             `json:"backlog_rows,omitempty"`
	BacklogTxns       *int64             `json:"backlog_txns,omitempty"`
	Lag               map[string]LagInfo `json:"lag,omitempty"`
	// Agent-side call gauges and the hub-measured clock offset (D-037).
	PushMeanMs    *float64 `json:"push_mean_ms,omitempty"`
	PullMeanMs    *float64 `json:"pull_mean_ms,omitempty"`
	ApplyMeanMs   *float64 `json:"apply_mean_ms,omitempty"`
	AttemptsTotal *int64   `json:"attempts_total,omitempty"`
	RetriesTotal  *int64   `json:"retries_total,omitempty"`
	PacedSeconds  *float64 `json:"paced_seconds,omitempty"`
	ClockOffsetMs *int64   `json:"clock_offset_ms,omitempty"`
}

// Fresh reports whether the report is present and no older than staleAfter
// relative to now. Stale or undated reports must not look current.
func (t Telemetry) Fresh(now time.Time, staleAfter time.Duration) bool {
	return t.At != nil && now.Sub(*t.At) <= staleAfter
}

// RetryRate returns retries_total / attempts_total for the report, clamped to
// 0..1, or nil when either count is absent or no attempt was made yet.
func (t Telemetry) RetryRate() *float64 {
	return retryRate(t.AttemptsTotal, t.RetriesTotal)
}

func decodeTelemetry(raw []byte) (Telemetry, error) {
	var t Telemetry
	if err := json.Unmarshal(raw, &t); err != nil {
		return Telemetry{}, fmt.Errorf("console/store: decode telemetry: %w", err)
	}
	return t, nil
}

// ReadTelemetry returns the latest telemetry reported by nodeID. A missing
// entry returns the zero Telemetry and a nil error.
func ReadTelemetry(ctx context.Context, pool *pgxpool.Pool, nodeID string) (Telemetry, error) {
	if pool == nil {
		return Telemetry{}, errors.New("console/store: nil pool")
	}
	var raw string
	err := pool.QueryRow(ctx, sqlTelemetryRead, storeTelemetryKeyPrefix+nodeID).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return Telemetry{}, nil
	}
	if err != nil {
		return Telemetry{}, fmt.Errorf("console/store: read telemetry %s: %w", nodeID, err)
	}
	return decodeTelemetry([]byte(raw))
}

// ReadFleetTelemetry returns the latest telemetry for every node that has
// reported it, keyed by node id, in one query. Malformed entries are skipped.
func ReadFleetTelemetry(ctx context.Context, pool *pgxpool.Pool) (map[string]Telemetry, error) {
	if pool == nil {
		return nil, errors.New("console/store: nil pool")
	}
	rows, err := pool.Query(ctx, sqlTelemetryFleet)
	if err != nil {
		return nil, fmt.Errorf("console/store: read fleet telemetry: %w", err)
	}
	defer rows.Close()
	out := make(map[string]Telemetry)
	for rows.Next() {
		var key, raw string
		if err := rows.Scan(&key, &raw); err != nil {
			return nil, fmt.Errorf("console/store: scan fleet telemetry: %w", err)
		}
		t, err := decodeTelemetry([]byte(raw))
		if err != nil {
			continue
		}
		out[strings.TrimPrefix(key, storeTelemetryKeyPrefix)] = t
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("console/store: read fleet telemetry rows: %w", err)
	}
	return out, nil
}
