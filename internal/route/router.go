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
// hs_meta.config_version moved (or on the first call). Database reads run
// without holding r.mu so concurrent Predicate calls do not stall on I/O, and
// full reloads run inside one REPEATABLE READ READ ONLY transaction so
// config_version, hs_node, hs_route, and hs_table come from a single snapshot.
func (r *Router) Refresh(ctx context.Context) error {
	if r.pool == nil {
		return errors.New("route: refresh: nil pool")
	}

	r.mu.RLock()
	loaded := r.loaded
	r.mu.RUnlock()

	if loaded {
		// Fast path: config_version and hs_node come back in one statement
		// (sql/route_refresh.sql): Refresh runs on every pull.
		version, nodes, err := loadVersionAndNodes(ctx, r.pool)
		if err != nil {
			return err
		}

		r.mu.Lock()
		if r.loaded && version <= r.configVersion {
			if version == r.configVersion {
				r.nodeGroup = nodes
			}
			r.mu.Unlock()
			return nil
		}
		r.mu.Unlock()
	}

	snap, err := loadSnapshot(ctx, r.pool)
	if err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.loaded && snap.version < r.configVersion {
		return nil
	}
	if r.loaded && snap.version == r.configVersion {
		// Another refresh already installed this config_version; keep the
		// fresh node map without replacing routes/tableChannel or regressing
		// a newer snapshot.
		r.nodeGroup = snap.nodes
		return nil
	}
	r.routes = snap.routes
	r.tableChannel = snap.tableChannel
	r.nodeGroup = snap.nodes
	r.configVersion = snap.version
	r.loaded = true
	return nil
}

type snapshot struct {
	version      int64
	nodes        map[string]string
	routes       []Rule
	tableChannel map[string]string
}

func loadSnapshot(ctx context.Context, pool *pgxpool.Pool) (snapshot, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return snapshot{}, fmt.Errorf("route: begin snapshot: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.WithoutCancel(ctx))
	}()

	version, nodes, err := loadVersionAndNodes(ctx, tx)
	if err != nil {
		return snapshot{}, err
	}
	routes, err := loadRoutes(ctx, tx)
	if err != nil {
		return snapshot{}, err
	}
	tableChannel, err := loadTables(ctx, tx)
	if err != nil {
		return snapshot{}, err
	}
	return snapshot{
		version:      version,
		nodes:        nodes,
		routes:       routes,
		tableChannel: tableChannel,
	}, nil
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
