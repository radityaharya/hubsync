package hub

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	tokenauth "hubsync/internal/auth"
	sqlfs "hubsync/sql"
)

var (
	hubAuthLookupSQL       = sqlfs.Must("hub_auth_lookup.sql")
	authTokenUsedUpsertSQL = sqlfs.Must("auth_token_used_upsert.sql")
)

// TokenUsageRecorder is implemented by NodeLookup values that record the last
// successful token authentication time, throttled to at most once per minute
// per node per hub process.
type TokenUsageRecorder interface {
	RecordTokenUse(ctx context.Context, nodeID string, at time.Time)
}

// PoolNodeLookup implements NodeLookup on the hub's Postgres pool.
type PoolNodeLookup struct {
	pool *pgxpool.Pool

	mu        sync.Mutex
	lastTouch map[string]time.Time
}

// NewPoolNodeLookup returns a NodeLookup backed by pool.
func NewPoolNodeLookup(pool *pgxpool.Pool) *PoolNodeLookup {
	return &PoolNodeLookup{pool: pool}
}

// TokenHash reads token_hash and status from hs_node. A missing node returns
// an error wrapping pgx.ErrNoRows.
func (l *PoolNodeLookup) TokenHash(ctx context.Context, nodeID string) ([]byte, string, error) {
	if l == nil || l.pool == nil {
		return nil, "", errors.New("hub: nil pool")
	}
	var hash []byte
	var status string
	if err := l.pool.QueryRow(ctx, hubAuthLookupSQL, nodeID).Scan(&hash, &status); err != nil {
		return nil, "", fmt.Errorf("hub: lookup node: %w", err)
	}
	return hash, status, nil
}

// recordInterval bounds how often last_used is written per node per process.
const recordInterval = time.Minute

// dueForRecord reports whether RecordTokenUse would attempt a DB write for
// nodeID at at, without claiming the throttle window.
func (l *PoolNodeLookup) dueForRecord(nodeID string, at time.Time) bool {
	if l == nil || l.pool == nil || nodeID == "" {
		return false
	}
	at = at.UTC()
	l.mu.Lock()
	defer l.mu.Unlock()
	prev, ok := l.lastTouch[nodeID]
	return !ok || at.Sub(prev) >= recordInterval
}

// RecordTokenUse records that nodeID authenticated successfully at at, writing
// hs_meta token_last_used:<node_id>. It writes at most once per minute per node
// per PoolNodeLookup (and therefore per hub process); failures are ignored so
// authentication is never failed by telemetry.
func (l *PoolNodeLookup) RecordTokenUse(ctx context.Context, nodeID string, at time.Time) {
	if l == nil || l.pool == nil || nodeID == "" {
		return
	}
	at = at.UTC()
	l.mu.Lock()
	if l.lastTouch == nil {
		l.lastTouch = make(map[string]time.Time)
	}
	if prev, ok := l.lastTouch[nodeID]; ok && at.Sub(prev) < recordInterval {
		l.mu.Unlock()
		return
	}
	l.lastTouch[nodeID] = at
	l.mu.Unlock()

	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	_, _ = l.pool.Exec(writeCtx, authTokenUsedUpsertSQL, tokenauth.LastUsedKey(nodeID), at.Format(time.RFC3339Nano))
}
