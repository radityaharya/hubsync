package agent

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/admin"
	"hubsync/internal/db"
	"hubsync/internal/logging"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

var (
	agentConfigReadTablesSQL       = sqlfs.Must("agent_config_read_tables.sql")
	agentConfigUpsertChannelSQL    = sqlfs.Must("agent_config_upsert_channel.sql")
	agentConfigUpsertTableSQL      = sqlfs.Must("agent_config_upsert_table.sql")
	agentConfigUpsertRouteSQL      = sqlfs.Must("agent_config_upsert_route.sql")
	agentConfigDeleteRoutesSQL     = sqlfs.Must("agent_config_delete_routes.sql")
	agentConfigDeleteTablesSQL     = sqlfs.Must("agent_config_delete_tables.sql")
	agentConfigDeleteChannelsSQL   = sqlfs.Must("agent_config_delete_channels.sql")
	agentConfigSetConfigVersionSQL = sqlfs.Must("agent_config_set_version.sql")
)

// captureReconciler is the subset of admin.CaptureInstaller the agent uses to
// install and remove capture triggers after a config sync.
type captureReconciler interface {
	Install(ctx context.Context, table string) error
	Remove(ctx context.Context, table string) error
}

type tableRow struct {
	Table       string
	Channel     string
	CaptureMode string
	PKCols      []string
	OwnerKey    string
	LWW         bool
}

// configStore replaces the agent's local channel, table and route rows in one
// transaction and returns the previous hs_table snapshot.
type configStore interface {
	applyConfig(ctx context.Context, cfg *wire.ConfigResponse) ([]tableRow, error)
}

type driftOp int

const (
	driftInstall driftOp = iota + 1
	driftRemove
)

type driftedTable struct {
	table string
	op    driftOp
}

type configState struct {
	store   configStore
	capture captureReconciler
	drift   *prometheus.GaugeVec

	mu          sync.Mutex
	driftTables map[string]driftOp
}

type pgConfigStore struct {
	pool *pgxpool.Pool
}

func newConfigState(o Options, reg *prometheus.Registry) (*configState, error) {
	st := &configState{
		driftTables: map[string]driftOp{},
	}
	if o.Pool != nil {
		st.store = pgConfigStore{pool: o.Pool}
	}
	if o.Capture != nil {
		st.capture = o.Capture
	} else if o.Pool != nil {
		st.capture = admin.NewCaptureInstaller(o.Pool)
	}
	gauge, err := registerGaugeVec(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hubsync_capture_drift",
		Help: "1 when capture trigger reconciliation failed for a table, else 0.",
	}, []string{"table"}))
	if err != nil {
		return nil, err
	}
	st.drift = gauge
	return st, nil
}

func registerGaugeVec(reg *prometheus.Registry, gv *prometheus.GaugeVec) (*prometheus.GaugeVec, error) {
	if err := reg.Register(gv); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			if existing, ok := are.ExistingCollector.(*prometheus.GaugeVec); ok {
				return existing, nil
			}
		}
		return nil, fmt.Errorf("agent: register metric: %w", err)
	}
	return gv, nil
}

func (s *configState) noteFailure(table string, op driftOp) {
	s.mu.Lock()
	if s.driftTables == nil {
		s.driftTables = make(map[string]driftOp)
	}
	s.driftTables[table] = op
	s.mu.Unlock()
	if s.drift != nil {
		s.drift.WithLabelValues(table).Set(1)
	}
}

func (s *configState) noteSuccess(table string) {
	s.mu.Lock()
	delete(s.driftTables, table)
	s.mu.Unlock()
	if s.drift != nil {
		s.drift.WithLabelValues(table).Set(0)
	}
}

func (s *configState) hasDrift() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.driftTables) > 0
}

func (s *configState) hasInstallDrift() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, op := range s.driftTables {
		if op == driftInstall {
			return true
		}
	}
	return false
}

func (s *configState) driftedOps() []driftedTable {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]driftedTable, 0, len(s.driftTables))
	for table, op := range s.driftTables {
		out = append(out, driftedTable{table: table, op: op})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].table < out[j].table })
	return out
}

// SyncConfig fetches GET /v1/config?since=<local config_version> and, on 200,
// replaces local hs_channel, hs_table and hs_route in one transaction. A 304
// response skips the config transaction and retries any previously drifted
// capture operations. Capture reconciliation runs after the config commit;
// failures keep the config and set the hubsync_capture_drift gauge.
func (a *Agent) SyncConfig(ctx context.Context) error {
	if a.config == nil {
		return errors.New("agent: config not initialized")
	}
	_, localVersion, err := a.metaVersions(ctx)
	if err != nil {
		return fmt.Errorf("agent: sync config: %w", err)
	}
	reqURL := a.baseURL + "/v1/config?since=" + strconv.FormatInt(localVersion, 10)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return fmt.Errorf("agent: build config request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+a.token)
	req.Header.Set("X-Node-Id", a.nodeID)
	req.Header.Set("User-Agent", "hubsync/"+a.version)

	resp, err := a.client.Do(req)
	if err != nil {
		return fmt.Errorf("agent: sync config: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusNotModified:
		if a.config.hasDrift() {
			a.reconcileDrifted(ctx)
		}
		return nil
	case http.StatusOK:
	default:
		derr := wire.DecodeError(resp)
		if derr == nil {
			derr = wire.Errorf(wire.ErrUnavailable, 0, "unexpected status %d", resp.StatusCode)
		}
		return fmt.Errorf("agent: sync config: %w", derr)
	}

	cfg, err := wire.DecodeConfig(resp.Body)
	if err != nil {
		return fmt.Errorf("agent: sync config: %w", err)
	}
	if a.config.store == nil {
		return errors.New("agent: sync config: no database configured")
	}
	old, err := a.config.store.applyConfig(ctx, cfg)
	if err != nil {
		return fmt.Errorf("agent: sync config: apply: %w", err)
	}
	// Trigger DDL runs after commit so we never hold control-table locks across
	// DROP TRIGGER, never drop live triggers on rollback, and never deadlock a
	// MaxConns=1 pool. PGCaptureInstaller.Remove cleans up unregistered tables
	// and generated statement-mode functions.
	removed := computeRemoved(old, cfg.Tables)
	currentTables := make(map[string]bool, len(cfg.Tables))
	for _, t := range cfg.Tables {
		currentTables[t.Table] = true
	}
	a.reconcileRemoved(ctx, removed, currentTables)
	a.reconcileInstalled(ctx, old, cfg)
	return nil
}

// shouldSyncConfig reports whether a successful hello calls for a config sync.
func (a *Agent) shouldSyncConfig(ctx context.Context, resp *wire.HelloResponse) bool {
	if resp == nil || a.config == nil || a.config.store == nil {
		return false
	}
	for _, d := range resp.Directives {
		if d == "config_changed" {
			return true
		}
	}
	_, localVersion, err := a.metaVersions(ctx)
	if err != nil {
		a.logger.Warn("read local config_version failed",
			logging.KeyNodeID, a.nodeID,
			"error", err,
		)
		return false
	}
	return resp.ConfigVersion > localVersion
}

func computeRemoved(old []tableRow, tables []wire.TableConfig) []tableRow {
	current := make(map[string]bool, len(tables))
	for _, t := range tables {
		current[t.Table] = true
	}
	var removed []tableRow
	for _, row := range old {
		if !current[row.Table] {
			removed = append(removed, row)
		}
	}
	sort.Slice(removed, func(i, j int) bool { return removed[i].Table < removed[j].Table })
	return removed
}

func (s pgConfigStore) applyConfig(ctx context.Context, cfg *wire.ConfigResponse) ([]tableRow, error) {
	var old []tableRow
	err := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, agentConfigReadTablesSQL)
		if err != nil {
			return fmt.Errorf("read hs_table: %w", err)
		}
		oldRows := make([]tableRow, 0)
		for rows.Next() {
			var r tableRow
			if err := rows.Scan(&r.Table, &r.Channel, &r.CaptureMode, &r.PKCols, &r.OwnerKey, &r.LWW); err != nil {
				rows.Close()
				return fmt.Errorf("scan hs_table: %w", err)
			}
			if r.PKCols == nil {
				r.PKCols = []string{}
			}
			oldRows = append(oldRows, r)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("read hs_table: %w", err)
		}
		rows.Close()
		old = oldRows

		for _, c := range cfg.Channels {
			if _, err := tx.Exec(ctx, agentConfigUpsertChannelSQL,
				c.Channel, c.Priority, c.MaxRows, c.MaxBytes, c.ReservedWorkers, c.Enabled); err != nil {
				return fmt.Errorf("upsert channel %s: %w", c.Channel, err)
			}
		}
		for _, t := range cfg.Tables {
			pk := t.PKCols
			if pk == nil {
				pk = []string{}
			}
			if _, err := tx.Exec(ctx, agentConfigUpsertTableSQL,
				t.Table, t.Channel, t.CaptureMode, pk, t.OwnerKey); err != nil {
				return fmt.Errorf("upsert table %s: %w", t.Table, err)
			}
		}
		for _, r := range cfg.Routes {
			if _, err := tx.Exec(ctx, agentConfigUpsertRouteSQL,
				r.Table, r.FromGroup, r.ToGroup, r.Filter, r.LWW, r.Enabled); err != nil {
				return fmt.Errorf("upsert route %s:%s->%s: %w", r.Table, r.FromGroup, r.ToGroup, err)
			}
		}

		routeTables := make([]string, 0, len(cfg.Routes))
		routeFrom := make([]string, 0, len(cfg.Routes))
		routeTo := make([]string, 0, len(cfg.Routes))
		for _, r := range cfg.Routes {
			routeTables = append(routeTables, r.Table)
			routeFrom = append(routeFrom, r.FromGroup)
			routeTo = append(routeTo, r.ToGroup)
		}
		if _, err := tx.Exec(ctx, agentConfigDeleteRoutesSQL, routeTables, routeFrom, routeTo); err != nil {
			return fmt.Errorf("delete removed routes: %w", err)
		}
		tableNames := make([]string, 0, len(cfg.Tables))
		for _, t := range cfg.Tables {
			tableNames = append(tableNames, t.Table)
		}
		if _, err := tx.Exec(ctx, agentConfigDeleteTablesSQL, tableNames); err != nil {
			return fmt.Errorf("delete removed tables: %w", err)
		}
		channelNames := make([]string, 0, len(cfg.Channels))
		for _, c := range cfg.Channels {
			channelNames = append(channelNames, c.Channel)
		}
		if _, err := tx.Exec(ctx, agentConfigDeleteChannelsSQL, channelNames); err != nil {
			return fmt.Errorf("delete removed channels: %w", err)
		}
		if _, err := tx.Exec(ctx, agentConfigSetConfigVersionSQL, cfg.ConfigVersion); err != nil {
			return fmt.Errorf("set config_version: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return old, nil
}

func (a *Agent) hasCaptureDrift() bool {
	return a.config != nil && a.config.capture != nil && a.config.hasDrift()
}

func (a *Agent) reconcileDrifted(ctx context.Context) {
	if a.config == nil || a.config.capture == nil {
		return
	}
	for _, d := range a.config.driftedOps() {
		switch d.op {
		case driftRemove:
			if err := a.config.capture.Remove(ctx, d.table); err != nil {
				a.logger.Error("capture remove failed",
					logging.KeyNodeID, a.nodeID,
					logging.KeyTable, d.table,
					"error", err,
				)
				a.config.noteFailure(d.table, driftRemove)
				continue
			}
			a.config.noteSuccess(d.table)
		case driftInstall:
			if err := a.config.capture.Install(ctx, d.table); err != nil {
				a.logger.Error("capture install failed",
					logging.KeyNodeID, a.nodeID,
					logging.KeyTable, d.table,
					"error", err,
				)
				a.config.noteFailure(d.table, driftInstall)
				continue
			}
			a.config.noteSuccess(d.table)
		}
	}
}

func (a *Agent) reconcileRemoved(ctx context.Context, removed []tableRow, currentTables map[string]bool) {
	if a.config == nil || a.config.capture == nil {
		return
	}
	targets := make(map[string]struct{}, len(removed))
	for _, row := range removed {
		targets[row.Table] = struct{}{}
	}
	for _, d := range a.config.driftedOps() {
		if d.op == driftRemove && !currentTables[d.table] {
			targets[d.table] = struct{}{}
		}
	}
	tables := make([]string, 0, len(targets))
	for table := range targets {
		tables = append(tables, table)
	}
	sort.Strings(tables)
	for _, table := range tables {
		if err := a.config.capture.Remove(ctx, table); err != nil {
			a.logger.Error("capture remove failed",
				logging.KeyNodeID, a.nodeID,
				logging.KeyTable, table,
				"error", err,
			)
			a.config.noteFailure(table, driftRemove)
			continue
		}
		a.config.noteSuccess(table)
	}
}

func (a *Agent) reconcileInstalled(ctx context.Context, old []tableRow, cfg *wire.ConfigResponse) {
	if a.config == nil || a.config.capture == nil {
		return
	}
	oldByTable := make(map[string]tableRow, len(old))
	for _, r := range old {
		oldByTable[r.Table] = r
	}
	tables := make([]wire.TableConfig, len(cfg.Tables))
	copy(tables, cfg.Tables)
	sort.Slice(tables, func(i, j int) bool { return tables[i].Table < tables[j].Table })
	lwwTables := make(map[string]bool, len(cfg.Routes))
	for _, r := range cfg.Routes {
		if r.Enabled && r.LWW {
			lwwTables[r.Table] = true
		}
	}
	full := a.config.hasInstallDrift()
	for _, t := range tables {
		prev, existed := oldByTable[t.Table]
		changed := !existed ||
			prev.Channel != t.Channel ||
			prev.CaptureMode != t.CaptureMode ||
			!slices.Equal(prev.PKCols, t.PKCols) ||
			prev.LWW != lwwTables[t.Table]
		if !changed && !full {
			continue
		}
		if err := a.config.capture.Install(ctx, t.Table); err != nil {
			a.logger.Error("capture install failed",
				logging.KeyNodeID, a.nodeID,
				logging.KeyTable, t.Table,
				"error", err,
			)
			a.config.noteFailure(t.Table, driftInstall)
			continue
		}
		a.config.noteSuccess(t.Table)
	}
}
