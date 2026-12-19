package apply

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/wire"

	sqlfs "hubsync/sql"
)

// Reasons of hubsync_rows_rejected_total.
const (
	ReasonOriginMismatch = "origin_mismatch"
	ReasonOwnerViolation = "owner_violation"
	// ReasonPositionMismatch counts one batch (at least one row) refused by the
	// position guard: it re-sends a range the receiver already applied.
	ReasonPositionMismatch = "position_mismatch"
)

// ErrPositionMismatch is returned for a batch the position guard refused. It
// wraps wire.ErrBadBatch, so a receiver that maps bad_batch keeps working, and
// lets the agent report the refusal to the hub as a failed batch.
var ErrPositionMismatch = fmt.Errorf("%w: position mismatch", wire.ErrBadBatch)

var (
	checkOriginSQL = sqlfs.Must("apply_check_origin.sql")
	checkOwnerSQL  = sqlfs.Must("apply_check_owner.sql")
)

// checkOriginalOrigin counts staged rows whose origin is not the authenticated
// pushing node. A mismatch rejects the whole batch before any apply step.
func checkOriginalOrigin(ctx context.Context, tx pgx.Tx, peer string) (int64, error) {
	var n int64
	if err := tx.QueryRow(ctx, checkOriginSQL, peer).Scan(&n); err != nil {
		return 0, fmt.Errorf("apply: check row origins: %w", err)
	}
	return n, nil
}

// checkOwnerKey counts staged rows whose table has owner_key configured and
// whose row_data or pk owner_key value differs from the pushing node's
// owner_id. Checking both prevents a forged delete (which targets s.pk) or
// forged pk in a relayed/conflict-logged row from touching another owner's key
// space. A mismatch rejects the whole batch, before unrouted rows are skipped,
// so an ownership violation is never silently acknowledged.
func checkOwnerKey(ctx context.Context, tx pgx.Tx, peer string) (int64, error) {
	var n int64
	if err := tx.QueryRow(ctx, checkOwnerSQL, peer).Scan(&n); err != nil {
		return 0, fmt.Errorf("apply: check owner_key: %w", err)
	}
	return n, nil
}

func (a *Applier) recordRejected(channel, reason string, rows int64) {
	if a.spec == nil || rows <= 0 {
		return
	}
	a.spec.rejected.WithLabelValues(a.spec.channel(channel), reason).Add(float64(rows))
}
