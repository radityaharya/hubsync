package hub

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/db"
	sqlfs "hubsync/sql"
)

var (
	failoverTimelineSQL = sqlfs.Must("hub_failover_timeline.sql")
	failoverFloorSQL    = sqlfs.Must("hub_failover_epoch_floor.sql")
	failoverBumpSQL     = sqlfs.Must("hub_failover_bump_epochs.sql")
	failoverBatchesSQL  = sqlfs.Must("hub_failover_bump_batches.sql")
)

const (
	failoverMetaKey  = "hub_timeline"
	failoverLockSQL  = `SELECT pg_advisory_xact_lock(hashtext('hubsync:failover_fence'))`
	failoverRecovery = `SELECT pg_is_in_recovery()`
)

// ErrInRecovery is returned when the database is a standby that has not been
// promoted: its timeline is not final and it cannot be written.
var ErrInRecovery = errors.New("hub: database is in recovery (not promoted)")

// FenceFailover detects that this database runs on a new WAL timeline and, if
// so, moves every send epoch above everything sent before. It returns whether
// it did.
//
// A promotion or a point-in-time restore starts a new timeline. In both cases
// the database can number new commits below ranges the spokes already applied
// (an asynchronous standby missed the last records; a restore went back in
// time), so their position guard (spec section 8) would refuse every batch as
// a re-cut range. The new epoch tells them the re-send is deliberate. The epoch
// moves in three places so no sender state keeps the old one: every cursor row,
// every unacked batch (it is re-served with its old batch id, so a spoke that
// already applied it still answers duplicate), and hs_meta.epoch_floor, which
// new batches take when their (peer, channel) has no cursor row yet. The last
// timeline seen lives in hs_meta, which replicates with the database, so the
// first hub to start on the new timeline does this and every later one finds it
// recorded.
func FenceFailover(ctx context.Context, pool *pgxpool.Pool) (bool, error) {
	var bumped bool
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		// The lock is its own statement: in READ COMMITTED a statement keeps the
		// snapshot it started with, so reading hs_meta in the same statement
		// as the lock would still see the value from before the wait.
		if _, err := tx.Exec(ctx, failoverLockSQL); err != nil {
			return fmt.Errorf("lock: %w", err)
		}
		var inRecovery bool
		if err := tx.QueryRow(ctx, failoverRecovery).Scan(&inRecovery); err != nil {
			return fmt.Errorf("read recovery state: %w", err)
		}
		if inRecovery {
			return ErrInRecovery
		}
		var timeline, stored string
		var hasStored bool
		if err := tx.QueryRow(ctx, failoverTimelineSQL, failoverMetaKey).Scan(&timeline, &stored, &hasStored); err != nil {
			return fmt.Errorf("read timeline: %w", err)
		}
		if hasStored && stored == timeline {
			return nil
		}
		if hasStored {
			var floor int64
			if err := tx.QueryRow(ctx, failoverFloorSQL).Scan(&floor); err != nil {
				return fmt.Errorf("raise epoch floor: %w", err)
			}
			if _, err := tx.Exec(ctx, failoverBumpSQL); err != nil {
				return fmt.Errorf("bump cursor epochs: %w", err)
			}
			if _, err := tx.Exec(ctx, failoverBatchesSQL, floor); err != nil {
				return fmt.Errorf("bump open batch epochs: %w", err)
			}
			bumped = true
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO hs_meta (key, value) VALUES ($1, $2)
			 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`,
			failoverMetaKey, timeline); err != nil {
			return fmt.Errorf("record timeline: %w", err)
		}
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("hub: failover fence: %w", err)
	}
	return bumped, nil
}
