package admin

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	"hubsync/internal/nodestate"
	sqlfs "hubsync/sql"
)

var (
	// ErrNodeNotFound is returned when the node named by an admin command is
	// not present in hs_node.
	ErrNodeNotFound = errors.New("admin: node not found")
	// ErrReloadHub is returned when ReloadNode targets the hub itself.
	ErrReloadHub = errors.New("admin: cannot reload the hub node")

	adminReloadNodeSelectSQL           = sqlfs.Must("admin_reload_node_select.sql")
	adminReloadNodeStatusSQL           = sqlfs.Must("admin_reload_node_status.sql")
	adminReloadDeleteCursSQL           = sqlfs.Must("admin_reload_delete_cursors.sql")
	adminReloadDeleteBatcSQL           = sqlfs.Must("admin_reload_delete_batches.sql")
	adminReloadSkipOutboxDrainSetSQL   = sqlfs.Must("admin_reload_skip_outbox_drain_set.sql")
	adminReloadSkipOutboxDrainClearSQL = sqlfs.Must("admin_reload_skip_outbox_drain_clear.sql")
)

// SkipOutboxDrainKey is the hs_meta key holding a node's skip-outbox-drain
// override.
func SkipOutboxDrainKey(nodeID string) string {
	return "reload_skip_outbox_drain:" + nodeID
}

// ReloadOptions configures ReloadNodeWithOptions.
type ReloadOptions struct {
	// SkipOutboxDrain asks the agent to load without draining its local
	// outbox first, for a node stuck on a permanently failing local batch.
	// /v1/hello advertises it until the load finishes; a normal reload clears
	// any stale override.
	SkipOutboxDrain bool
}

// ReloadNode forces a node back to needs_load on the hub so its next /hello
// runs a snapshot load. It must not target the hub itself.
//
// It deletes the node's hs_cursor rows and its unacked hs_batch rows (ready,
// sent, failed) in the same transaction. The load finish upserts acked_no = K
// with GREATEST(hs_cursor.acked_no, EXCLUDED.acked_no), which can never move a
// cursor backwards; after a hub restore a reload may need a lower commit
// number, so removing the cursor rows lets the load finish insert fresh
// cursors. Removing unacked batches clears the stop-and-wait slot and any
// stale commit range before the new load starts; acked batches are kept.
func ReloadNode(ctx context.Context, pool *pgxpool.Pool, node string) error {
	return ReloadNodeWithOptions(ctx, pool, node, ReloadOptions{})
}

// ReloadNodeWithOptions is ReloadNode with optional operator overrides.
func ReloadNodeWithOptions(ctx context.Context, pool *pgxpool.Pool, node string, opts ReloadOptions) error {
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		var group, status string
		err := tx.QueryRow(ctx, adminReloadNodeSelectSQL, node).Scan(&group, &status)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: %s", ErrNodeNotFound, node)
		}
		if err != nil {
			return fmt.Errorf("read hs_node: %w", err)
		}
		if node == "hub" || group == "hub" {
			return fmt.Errorf("%w: %s", ErrReloadHub, node)
		}
		from, err := nodestate.Parse(status)
		if err != nil {
			return fmt.Errorf("node %q has %v", node, err)
		}
		if err := nodestate.Transition(from, nodestate.NeedsLoad); err != nil {
			return fmt.Errorf("node %q: %w", node, err)
		}
		if _, err := tx.Exec(ctx, adminReloadNodeStatusSQL, node); err != nil {
			return fmt.Errorf("set status: %w", err)
		}
		if _, err := tx.Exec(ctx, adminReloadDeleteCursSQL, node); err != nil {
			return fmt.Errorf("delete cursors: %w", err)
		}
		if _, err := tx.Exec(ctx, adminReloadDeleteBatcSQL, node); err != nil {
			return fmt.Errorf("delete unacked batches: %w", err)
		}
		if opts.SkipOutboxDrain {
			if _, err := tx.Exec(ctx, adminReloadSkipOutboxDrainSetSQL, node); err != nil {
				return fmt.Errorf("set skip outbox drain: %w", err)
			}
		} else if _, err := tx.Exec(ctx, adminReloadSkipOutboxDrainClearSQL, node); err != nil {
			return fmt.Errorf("clear skip outbox drain: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("admin: reload node %q: %w", node, err)
	}
	return nil
}
