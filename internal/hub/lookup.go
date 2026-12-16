package hub

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	sqlfs "hubsync/sql"
)

var hubAuthLookupSQL = sqlfs.Must("hub_auth_lookup.sql")

// PoolNodeLookup implements NodeLookup on the hub's Postgres pool.
type PoolNodeLookup struct {
	pool *pgxpool.Pool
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
