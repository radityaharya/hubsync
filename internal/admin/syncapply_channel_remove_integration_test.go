//go:build integration

package admin_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/syncconf"
)

const channelOnlyConfig = `version: 1
channels:
  c: {}
`

func syncExec(t *testing.T, pool *pgxpool.Pool, q string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), q, args...); err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
}

// syncSeedTxn inserts one visible hs_txn row with a chosen commit_no and
// row_count; the commit ticket trigger takes commit_no from the transaction
// setting.
func syncSeedTxn(t *testing.T, pool *pgxpool.Pool, channel string, commitNo, rowCount int64) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed txn: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', $1, true)`, strconv.FormatInt(commitNo, 10)); err != nil {
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.rows_' || $1, $2, true)`, channel, strconv.FormatInt(rowCount, 10)); err != nil {
		t.Fatalf("set rows setting: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO hs_txn (channel) VALUES ($1)`, channel); err != nil {
		t.Fatalf("insert hs_txn: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed txn: %v", err)
	}
}

func TestAdminSync_ChannelRemove_NoBacklogConfirmAndApply(t *testing.T) {
	t.Run("empty channel", func(t *testing.T) {
		pool := syncPool(t)
		ctx := context.Background()
		if _, err := admin.Apply(ctx, pool, syncParse(t, channelOnlyConfig), admin.ApplyOptions{}); err != nil {
			t.Fatalf("Apply channel: %v", err)
		}

		desired := syncParse(t, "version: 1\n")
		plan, err := admin.Plan(ctx, pool, desired)
		if err != nil {
			t.Fatalf("Plan channel remove: %v", err)
		}
		if plan.Blocked || !plan.NeedsConfirm {
			t.Errorf("Plan Blocked/NeedsConfirm = %v/%v, want false/true", plan.Blocked, plan.NeedsConfirm)
		}
		if len(plan.Changes) != 1 {
			t.Fatalf("Plan changes = %+v, want one channel remove", plan.Changes)
		}
		c := plan.Changes[0]
		if c.Kind != syncconf.Remove || c.Object != "channel" || c.Key != "c" || c.Risk != syncconf.RiskConfirm {
			t.Errorf("channel remove change = %+v, want remove channel c confirm", c)
		}

		if _, err := admin.Apply(ctx, pool, desired, admin.ApplyOptions{}); !errors.Is(err, admin.ErrNeedsConfirm) {
			t.Fatalf("Apply without confirm err = %v, want ErrNeedsConfirm", err)
		}
		res, err := admin.Apply(ctx, pool, desired, admin.ApplyOptions{Confirm: true})
		if err != nil {
			t.Fatalf("Apply with confirm: %v", err)
		}
		if res.NoChange || res.Removed != 1 || res.ConfigVersion != 2 {
			t.Errorf("Apply result = %+v, want removed 1 at version 2", res)
		}
		if cur := syncReadCurrent(t, pool); len(cur.Channels) != 0 {
			t.Errorf("channels after removal = %+v, want empty", cur.Channels)
		}
	})

	t.Run("delivered but unpurged history", func(t *testing.T) {
		pool := syncPool(t)
		ctx := context.Background()
		if _, err := admin.Apply(ctx, pool, syncParse(t, channelOnlyConfig), admin.ApplyOptions{}); err != nil {
			t.Fatalf("Apply channel: %v", err)
		}
		plancheckExec(t, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('store-1', 'store', 'active')`)
		syncSeedTxn(t, pool, "c", 5, 1)
		plancheckExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store-1', 'c', 5)`)
		syncExec(t, pool, `INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status)
			VALUES ($1, 'store-1', 'c', 0, 5, 1, 1, 'acked')`, uuid.New())

		desired := syncParse(t, "version: 1\n")
		plan, err := admin.Plan(ctx, pool, desired)
		if err != nil {
			t.Fatalf("Plan channel remove: %v", err)
		}
		if plan.Blocked || !plan.NeedsConfirm {
			t.Errorf("Plan Blocked/NeedsConfirm = %v/%v, want false/true (delivered history must not block)", plan.Blocked, plan.NeedsConfirm)
		}
		res, err := admin.Apply(ctx, pool, desired, admin.ApplyOptions{Confirm: true})
		if err != nil {
			t.Fatalf("Apply with confirm: %v", err)
		}
		if res.NoChange || res.Removed != 1 || res.ConfigVersion != 2 {
			t.Errorf("Apply result = %+v, want removed 1 at version 2", res)
		}
	})
}

func TestAdminSync_ChannelRemove_OpenBatchBlocked(t *testing.T) {
	for _, status := range []string{"ready", "sent", "failed"} {
		t.Run(status, func(t *testing.T) {
			pool := syncPool(t)
			ctx := context.Background()
			if _, err := admin.Apply(ctx, pool, syncParse(t, channelOnlyConfig), admin.ApplyOptions{}); err != nil {
				t.Fatalf("Apply channel: %v", err)
			}
			syncExec(t, pool, `INSERT INTO hs_batch (batch_id, peer, channel, from_no, to_no, txn_count, row_count, status)
				VALUES ($1, 'store-1', 'c', 0, 1, 1, 1, $2)`, uuid.New(), status)

			desired := syncParse(t, "version: 1\n")
			plan, err := admin.Plan(ctx, pool, desired)
			if err != nil {
				t.Fatalf("Plan channel remove: %v", err)
			}
			if !plan.Blocked {
				t.Fatalf("Plan.Blocked = false, want true for %s batch", status)
			}
			if len(plan.Changes) != 1 || plan.Changes[0].Risk != syncconf.RiskBlocked {
				t.Fatalf("Plan changes = %+v, want one blocked channel remove", plan.Changes)
			}
			reason := plan.Changes[0].Reason
			if !strings.Contains(reason, "backlog") || !strings.Contains(reason, "hs_batch") {
				t.Errorf("blocked reason = %q, want it to name the backlog and hs_batch", reason)
			}

			if _, err := admin.Apply(ctx, pool, desired, admin.ApplyOptions{Confirm: true}); !errors.Is(err, admin.ErrBlocked) {
				t.Fatalf("Apply with confirm err = %v, want ErrBlocked", err)
			}
			if v := syncVersion(t, pool); v != 1 {
				t.Errorf("config_version after blocked apply = %d, want 1", v)
			}
			if cur := syncReadCurrent(t, pool); len(cur.Channels) != 1 {
				t.Errorf("channels after blocked apply = %+v, want c still present", cur.Channels)
			}

			// Acknowledging the batch removes the backlog and unblocks the remove.
			plancheckExec(t, pool, `UPDATE hs_batch SET status = 'acked', acked_at = now() WHERE channel = 'c'`)
			plan, err = admin.Plan(ctx, pool, desired)
			if err != nil {
				t.Fatalf("Plan after ack: %v", err)
			}
			if plan.Blocked || !plan.NeedsConfirm {
				t.Errorf("Plan after ack Blocked/NeedsConfirm = %v/%v, want false/true", plan.Blocked, plan.NeedsConfirm)
			}
			res, err := admin.Apply(ctx, pool, desired, admin.ApplyOptions{Confirm: true})
			if err != nil {
				t.Fatalf("Apply after ack: %v", err)
			}
			if res.NoChange || res.Removed != 1 {
				t.Errorf("Apply after ack result = %+v, want removed 1", res)
			}
		})
	}
}

func TestAdminSync_ChannelRemove_UnackedTxnBlocked(t *testing.T) {
	pool := syncPool(t)
	ctx := context.Background()
	if _, err := admin.Apply(ctx, pool, syncParse(t, channelOnlyConfig), admin.ApplyOptions{}); err != nil {
		t.Fatalf("Apply channel: %v", err)
	}
	plancheckExec(t, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('store-1', 'store', 'active')`)
	syncSeedTxn(t, pool, "c", 5, 1)

	desired := syncParse(t, "version: 1\n")
	plan, err := admin.Plan(ctx, pool, desired)
	if err != nil {
		t.Fatalf("Plan channel remove: %v", err)
	}
	if !plan.Blocked {
		t.Fatalf("Plan.Blocked = false, want true with unacked hs_txn")
	}
	if len(plan.Changes) != 1 || plan.Changes[0].Risk != syncconf.RiskBlocked {
		t.Fatalf("Plan changes = %+v, want one blocked channel remove", plan.Changes)
	}
	if reason := plan.Changes[0].Reason; !strings.Contains(reason, "backlog") || !strings.Contains(reason, "hs_txn") {
		t.Errorf("blocked reason = %q, want it to name the backlog and hs_txn", reason)
	}
	if _, err := admin.Apply(ctx, pool, desired, admin.ApplyOptions{Confirm: true}); !errors.Is(err, admin.ErrBlocked) {
		t.Fatalf("Apply with confirm err = %v, want ErrBlocked", err)
	}

	// A cursor behind the transaction still leaves the backlog.
	plancheckExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store-1', 'c', 4)`)
	if plan, err = admin.Plan(ctx, pool, desired); err != nil {
		t.Fatalf("Plan with cursor behind: %v", err)
	} else if !plan.Blocked {
		t.Errorf("Plan.Blocked = false, want true with cursor behind")
	}

	// A second active store that has not acked the transaction also blocks.
	plancheckExec(t, pool, `UPDATE hs_cursor SET acked_no = 5 WHERE peer = 'store-1' AND channel = 'c'`)
	plancheckExec(t, pool, `INSERT INTO hs_node (node_id, node_group, status) VALUES ('store-2', 'store', 'active')`)
	if plan, err = admin.Plan(ctx, pool, desired); err != nil {
		t.Fatalf("Plan with second store behind: %v", err)
	} else if !plan.Blocked {
		t.Errorf("Plan.Blocked = false, want true while store-2 has not acked")
	}

	// Once every counted store peer has acked, the retained hs_txn row does not block.
	plancheckExec(t, pool, `INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ('store-2', 'c', 5)`)
	plan, err = admin.Plan(ctx, pool, desired)
	if err != nil {
		t.Fatalf("Plan after all acked: %v", err)
	}
	if plan.Blocked || !plan.NeedsConfirm {
		t.Errorf("Plan after all acked Blocked/NeedsConfirm = %v/%v, want false/true", plan.Blocked, plan.NeedsConfirm)
	}
	res, err := admin.Apply(ctx, pool, desired, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("Apply after all acked: %v", err)
	}
	if res.NoChange || res.Removed != 1 {
		t.Errorf("Apply after all acked result = %+v, want removed 1", res)
	}
}
