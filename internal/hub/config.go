package hub

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/db"
	"hubsync/internal/logging"
	"hubsync/internal/wire"
	sqlfs "hubsync/sql"
)

var (
	hubConfigVersionSQL  = sqlfs.Must("hub_config_version.sql")
	hubConfigChannelsSQL = sqlfs.Must("hub_config_channels.sql")
	hubConfigTablesSQL   = sqlfs.Must("hub_config_tables.sql")
	hubConfigRoutesSQL   = sqlfs.Must("hub_config_routes.sql")
)

func (s *Server) handleConfig(w http.ResponseWriter, r *http.Request) {
	nodeID, ok := NodeFromContext(r.Context())
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrUnauthorized, 0, "unauthorized"))
		return
	}

	// A paused or blocked node gets no configuration. needs_load and loading
	// nodes still read it: they need the config to bootstrap.
	status, haveStatus := nodeStatusFromContext(r.Context())
	if !haveStatus && s.lookup != nil {
		if _, readStatus, err := s.controlLookup().TokenHash(r.Context(), nodeID); err == nil {
			status = readStatus
		} else if wireStatus, _ := wire.Status(err); wireStatus == http.StatusTooManyRequests {
			wire.WriteError(w, err)
			return
		}
	}
	if status == "blocked" || status == "disabled" {
		wire.WriteError(w, wire.Errorf(wire.ErrNodeBlocked, 0, "node is blocked"))
		return
	}

	since, err := parseConfigSince(r)
	if err != nil {
		wire.WriteError(w, wire.Errorf(wire.ErrBadBatch, 0, "invalid since"))
		return
	}

	releaseDB, ok := s.pools.tryAcquire(classControl)
	if !ok {
		wire.WriteError(w, wire.Errorf(wire.ErrChannelBusy, dbClassBusyRetry, "hub busy"))
		return
	}
	defer releaseDB()
	ctx := r.Context()
	var resp *wire.ConfigResponse
	notModified := false
	err = db.InTxOpts(ctx, s.pool, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	}, func(tx pgx.Tx) error {
		var rawVersion string
		if err := tx.QueryRow(ctx, hubConfigVersionSQL).Scan(&rawVersion); err != nil {
			return fmt.Errorf("read config_version: %w", err)
		}
		version, err := strconv.ParseInt(rawVersion, 10, 64)
		if err != nil {
			return fmt.Errorf("parse config_version: %w", err)
		}
		if since == version {
			notModified = true
			return nil
		}
		channels, err := loadConfigChannels(ctx, tx)
		if err != nil {
			return err
		}
		tables, err := loadConfigTables(ctx, tx)
		if err != nil {
			return err
		}
		routes, err := loadConfigRoutes(ctx, tx)
		if err != nil {
			return err
		}
		resp = &wire.ConfigResponse{
			ConfigVersion: version,
			Channels:      channels,
			Tables:        tables,
			Routes:        routes,
		}
		return nil
	})
	if err != nil {
		s.log.Error("config query failed", logging.KeyNodeID, nodeID, "error", err)
		wire.WriteError(w, fmt.Errorf("hub: config: %w", err))
		return
	}
	if notModified {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := wire.EncodeConfig(w, resp); err != nil {
		s.log.Warn("write config response failed", logging.KeyNodeID, nodeID, "error", err)
	}
}

func parseConfigSince(r *http.Request) (int64, error) {
	q := r.URL.Query()
	if !q.Has("since") {
		return 0, nil
	}
	v, err := strconv.ParseInt(q.Get("since"), 10, 64)
	if err != nil || v < 0 {
		return 0, errors.New("invalid since")
	}
	return v, nil
}

func loadConfigChannels(ctx context.Context, tx pgx.Tx) ([]wire.ChannelConfig, error) {
	rows, err := tx.Query(ctx, hubConfigChannelsSQL)
	if err != nil {
		return nil, fmt.Errorf("read hs_channel: %w", err)
	}
	defer rows.Close()
	out := make([]wire.ChannelConfig, 0)
	for rows.Next() {
		var c wire.ChannelConfig
		if err := rows.Scan(&c.Channel, &c.Priority, &c.MaxRows, &c.MaxBytes, &c.ReservedWorkers, &c.Enabled); err != nil {
			return nil, fmt.Errorf("scan hs_channel: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read hs_channel: %w", err)
	}
	return out, nil
}

func loadConfigTables(ctx context.Context, tx pgx.Tx) ([]wire.TableConfig, error) {
	rows, err := tx.Query(ctx, hubConfigTablesSQL)
	if err != nil {
		return nil, fmt.Errorf("read hs_table: %w", err)
	}
	defer rows.Close()
	out := make([]wire.TableConfig, 0)
	for rows.Next() {
		var t wire.TableConfig
		if err := rows.Scan(&t.Table, &t.Channel, &t.CaptureMode, &t.PKCols, &t.OwnerKey); err != nil {
			return nil, fmt.Errorf("scan hs_table: %w", err)
		}
		if t.PKCols == nil {
			t.PKCols = []string{}
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read hs_table: %w", err)
	}
	return out, nil
}

func loadConfigRoutes(ctx context.Context, tx pgx.Tx) ([]wire.RouteConfig, error) {
	rows, err := tx.Query(ctx, hubConfigRoutesSQL)
	if err != nil {
		return nil, fmt.Errorf("read hs_route: %w", err)
	}
	defer rows.Close()
	out := make([]wire.RouteConfig, 0)
	for rows.Next() {
		var r wire.RouteConfig
		if err := rows.Scan(&r.Table, &r.FromGroup, &r.ToGroup, &r.Filter, &r.LWW, &r.Enabled); err != nil {
			return nil, fmt.Errorf("scan hs_route: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read hs_route: %w", err)
	}
	return out, nil
}

// defaultLWWMaxFutureSkew is the default hub.lww_max_future_skew when the
// option is not configured.
const defaultLWWMaxFutureSkew = 5 * time.Minute

// resolveLWWMaxFutureSkew validates the configured future timestamp bound.
// A nil option selects the 5m default; a non-nil zero disables the guard.
func resolveLWWMaxFutureSkew(v *time.Duration) (time.Duration, error) {
	if v == nil {
		return defaultLWWMaxFutureSkew, nil
	}
	if *v < 0 {
		return 0, fmt.Errorf("hub: lww_max_future_skew must not be negative (got %s; 0 disables)", *v)
	}
	return *v, nil
}
