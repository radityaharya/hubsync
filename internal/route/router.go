package route

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	sqlfs "hubsync/sql"
)

// ErrUnknownPeer is returned by Router.Predicate when the peer is not in
// hs_node.
var ErrUnknownPeer = errors.New("route: unknown peer")

var (
	sqlLoadRoutes = sqlfs.Must("route_load_routes.sql")
	sqlLoadTables = sqlfs.Must("route_load_tables.sql")
	sqlRefresh    = sqlfs.Must("route_refresh.sql")
)

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// Router caches enabled routes, table->channel and node->group, keyed by
// hs_meta config_version. It is safe for concurrent use.
type Router struct {
	pool *pgxpool.Pool

	mu            sync.RWMutex
	loaded        bool
	configVersion int64
	routes        []Rule
	tableChannel  map[string]string
	nodeGroup     map[string]string
}

// NewRouter returns a Router reading from pool. Call Refresh before Predicate.
func NewRouter(pool *pgxpool.Pool) *Router {
	return &Router{pool: pool}
}

// Refresh reloads hs_node every call and hs_route/hs_table only when
// hs_meta.config_version moved (or on the first call).
func (r *Router) Refresh(ctx context.Context) error {
	if r.pool == nil {
		return errors.New("route: refresh: nil pool")
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	// config_version and hs_node come back in one statement
	// (sql/route_refresh.sql): Refresh runs on every pull.
	version, nodes, err := loadVersionAndNodes(ctx, r.pool)
	if err != nil {
		return err
	}

	reload := !r.loaded || version != r.configVersion
	routes := r.routes
	tableChannel := r.tableChannel
	if reload {
		routes, err = loadRoutes(ctx, r.pool)
		if err != nil {
			return err
		}
		tableChannel, err = loadTables(ctx, r.pool)
		if err != nil {
			return err
		}
	}

	r.routes = routes
	r.tableChannel = tableChannel
	r.nodeGroup = nodes
	r.configVersion = version
	r.loaded = true
	return nil
}

// Predicate implements outbox.Predicate. peer is the target node id.
func (r *Router) Predicate(peer, channel string) (sql string, args []any, err error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	group, ok := r.nodeGroup[peer]
	if !ok {
		return "", nil, fmt.Errorf("%w: %s", ErrUnknownPeer, peer)
	}

	channelTables := make([]string, 0)
	for table, ch := range r.tableChannel {
		if ch == channel {
			channelTables = append(channelTables, table)
		}
	}
	sort.Strings(channelTables)

	pred, nargs, err := BuildPredicate(r.routes, channelTables, group)
	if err != nil {
		return "", nil, fmt.Errorf("route: predicate for peer %q channel %q: %w", peer, channel, err)
	}
	if nargs == 0 {
		return pred, nil, nil
	}
	return pred, []any{peer}, nil
}

func loadVersionAndNodes(ctx context.Context, q querier) (int64, map[string]string, error) {
	rows, err := q.Query(ctx, sqlRefresh)
	if err != nil {
		return 0, nil, fmt.Errorf("route: load config_version and hs_node: %w", err)
	}
	defer rows.Close()
	var version int64
	nodes := make(map[string]string)
	for rows.Next() {
		var nodeID, group *string
		if err := rows.Scan(&version, &nodeID, &group); err != nil {
			return 0, nil, fmt.Errorf("route: scan hs_node: %w", err)
		}
		if nodeID != nil && group != nil {
			nodes[*nodeID] = *group
		}
	}
	if err := rows.Err(); err != nil {
		return 0, nil, fmt.Errorf("route: read hs_node: %w", err)
	}
	return version, nodes, nil
}

func loadRoutes(ctx context.Context, q querier) ([]Rule, error) {
	rows, err := q.Query(ctx, sqlLoadRoutes)
	if err != nil {
		return nil, fmt.Errorf("route: load hs_route: %w", err)
	}
	defer rows.Close()
	var rules []Rule
	for rows.Next() {
		var r Rule
		if err := rows.Scan(&r.Table, &r.FromGroup, &r.ToGroup, &r.Filter, &r.LWW); err != nil {
			return nil, fmt.Errorf("route: scan hs_route: %w", err)
		}
		rules = append(rules, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("route: read hs_route: %w", err)
	}
	return rules, nil
}

func loadTables(ctx context.Context, q querier) (map[string]string, error) {
	rows, err := q.Query(ctx, sqlLoadTables)
	if err != nil {
		return nil, fmt.Errorf("route: load hs_table: %w", err)
	}
	defer rows.Close()
	tables := make(map[string]string)
	for rows.Next() {
		var table, channel string
		if err := rows.Scan(&table, &channel); err != nil {
			return nil, fmt.Errorf("route: scan hs_table: %w", err)
		}
		tables[table] = channel
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("route: read hs_table: %w", err)
	}
	return tables, nil
}
