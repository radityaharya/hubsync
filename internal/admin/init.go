package admin

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	sqlfs "hubsync/sql"
)

// ErrNodeIDMismatch is returned when admin init is run with a node_id other
// than the one already recorded for this database.
var ErrNodeIDMismatch = errors.New("admin: node id mismatch")

const (
	defaultMaxTxnRows = int64(500000)
	minMaxTxnRows     = int64(1)
	maxMaxTxnRows     = int64(10_000_000)
)

var (
	adminInitContextSQL  = sqlfs.Must("admin_init_context.sql")
	adminInitSettingsSQL = sqlfs.Must("admin_init_settings.sql")
	adminInitMetaNodeSQL = sqlfs.Must("admin_init_meta_node.sql")
	adminInitMetaSQL     = sqlfs.Must("admin_init_meta.sql")
)

// InitOptions are the inputs to Init. Zero values for MaxTxnRows and
// CrossChannel select the defaults (500000 and "reject").
type InitOptions struct {
	NodeID       string
	NodeGroup    string // hub | store
	MaxTxnRows   int64  // default 500000
	CrossChannel string // reject | split, default reject
}

func normalizeInitOptions(o InitOptions) InitOptions {
	if o.MaxTxnRows == 0 {
		o.MaxTxnRows = defaultMaxTxnRows
	}
	if o.CrossChannel == "" {
		o.CrossChannel = "reject"
	}
	return o
}

func validateInitOptions(o InitOptions) error {
	if err := validateNode(o.NodeID, o.NodeGroup); err != nil {
		return err
	}
	if o.MaxTxnRows < minMaxTxnRows || o.MaxTxnRows > maxMaxTxnRows {
		return fmt.Errorf("admin: max_txn_rows must be between %d and %d, got %d",
			minMaxTxnRows, maxMaxTxnRows, o.MaxTxnRows)
	}
	switch o.CrossChannel {
	case "reject", "split":
	default:
		return fmt.Errorf("admin: cross_channel must be reject or split, got %q", o.CrossChannel)
	}
	return nil
}

// Init sets the database-level hubsync settings, records node_id and the
// goose schema version in hs_meta, and inserts this node's own hs_node row.
// Migrations must already have been applied by the caller. Init is idempotent
// for the same values; a different node_id for an initialised database returns
// ErrNodeIDMismatch.
func Init(ctx context.Context, pool *pgxpool.Pool, o InitOptions) error {
	o = normalizeInitOptions(o)
	if err := validateInitOptions(o); err != nil {
		return err
	}
	version, err := db.MigrationVersion(ctx, pool)
	if err != nil {
		return fmt.Errorf("admin: init: schema version: %w", err)
	}
	status := "needs_load"
	if o.NodeGroup == "hub" {
		status = "active"
	}

	err = db.InTx(ctx, pool, func(tx pgx.Tx) error {
		var existing string
		err := tx.QueryRow(ctx, adminInitMetaNodeSQL).Scan(&existing)
		switch {
		case err == nil:
			if existing != o.NodeID {
				return fmt.Errorf("%w: database node_id is %q, got %q", ErrNodeIDMismatch, existing, o.NodeID)
			}
		case errors.Is(err, pgx.ErrNoRows):
		default:
			return fmt.Errorf("read hs_meta node_id: %w", err)
		}
		if _, err := tx.Exec(ctx, adminInitContextSQL,
			o.NodeID, strconv.FormatInt(o.MaxTxnRows, 10), o.CrossChannel); err != nil {
			return fmt.Errorf("set init settings: %w", err)
		}
		if _, err := tx.Exec(ctx, adminInitSettingsSQL); err != nil {
			return fmt.Errorf("alter database settings: %w", err)
		}
		if _, err := tx.Exec(ctx, adminInitMetaSQL,
			o.NodeID, strconv.FormatInt(version, 10)); err != nil {
			return fmt.Errorf("upsert hs_meta: %w", err)
		}
		if _, err := tx.Exec(ctx, adminInsertNodeSQL,
			o.NodeID, o.NodeGroup, nil, status); err != nil {
			return fmt.Errorf("insert hs_node: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("admin: init: %w", err)
	}
	// Existing idle connections were opened before ALTER DATABASE, so they do
	// not see the new settings. Reset the pool so later work on it does.
	pool.Reset()
	return nil
}
