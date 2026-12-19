//go:build integration

package admin_test

import (
	"context"
	"fmt"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/outbox"
)

func rewindSeedTxnDay(t *testing.T, ctx context.Context, pool *pgxpool.Pool, day time.Time, channel string, commitNo int64, id int, startedAt time.Time) {
	t.Helper()
	if _, err := pool.Exec(ctx, `SELECT hs_ensure_partitions($1::date, 1)`, day); err != nil {
		t.Fatalf("ensure partition %s: %v", day.Format("2006-01-02"), err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.commit_no', $1, true)`, strconv.FormatInt(commitNo, 10)); err != nil {
		t.Fatalf("set commit_no: %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.rows_' || $1, '1', true)`, channel); err != nil {
		t.Fatalf("set rows: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_txn (day, channel, started_at) VALUES ($1::date, $2, $3)`,
		day, channel, startedAt); err != nil {
		t.Fatalf("insert hs_txn: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO hs_outbox (day, channel, origin, table_name, op, pk, row_data)
		VALUES ($1::date, $2, 'store-017', 'public.rewind_trunc', 'I',
		        jsonb_build_object('id', $3::int), jsonb_build_object('id', $3::int))`,
		day, channel, id); err != nil {
		t.Fatalf("insert hs_outbox: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed: %v", err)
	}
}

func TestAdminRewind_TruncatedWhenTargetDayPurged(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	const peer = "store-017"
	rewindRegisterNode(t, ctx, pool, peer)
	if _, err := pool.Exec(ctx, `INSERT INTO hs_channel (channel, max_rows) VALUES ('trading', 1)`); err != nil {
		t.Fatalf("insert channel: %v", err)
	}
	today := time.Now().UTC().Truncate(24 * time.Hour)
	oldDay := today.AddDate(0, 0, -5)
	recentDay := today.AddDate(0, 0, -1)
	oldStartedA := oldDay.Add(10 * time.Hour)
	oldStartedB := oldDay.Add(11 * time.Hour)
	recentStartedA := recentDay.Add(1 * time.Hour)
	recentStartedB := recentDay.Add(2 * time.Hour)

	rewindSeedTxnDay(t, ctx, pool, oldDay, "trading", 1, 1, oldStartedA)
	rewindSeedTxnDay(t, ctx, pool, oldDay, "trading", 2, 2, oldStartedB)
	rewindSeedTxnDay(t, ctx, pool, recentDay, "trading", 3, 3, recentStartedA)
	rewindSeedTxnDay(t, ctx, pool, recentDay, "trading", 4, 4, recentStartedB)

	cutter := outbox.New(outbox.Options{Pool: pool})
	for {
		b, err := cutter.Next(ctx, peer, "trading")
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if b == nil {
			break
		}
		if err := cutter.Ack(ctx, b.ID); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
	if got := rewindCursor(t, ctx, pool, peer, "trading"); got != 4 {
		t.Fatalf("cursor before rewind = %d, want 4", got)
	}

	suffix := oldDay.Format("20060102")
	for _, tbl := range []string{"hs_txn", "hs_outbox"} {
		part := tbl + "_" + suffix
		if _, err := pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE %s DETACH PARTITION public.%s`,
			tbl, part)); err != nil {
			t.Fatalf("detach %s: %v", part, err)
		}
		if _, err := pool.Exec(ctx, "DROP TABLE public."+part); err != nil {
			t.Fatalf("drop %s: %v", part, err)
		}
	}

	res, err := admin.Rewind(ctx, pool, peer, oldDay.Add(12*time.Hour), "tester")
	if err != nil {
		t.Fatalf("Rewind: %v", err)
	}
	if !res.Truncated {
		t.Fatalf("Truncated = false, want true for a rewind before purged partitions")
	}
	if !reflect.DeepEqual(res.TruncatedChannels, []string{"trading"}) {
		t.Fatalf("TruncatedChannels = %v, want [trading]", res.TruncatedChannels)
	}
	want := map[string]admin.RewindChannel{"trading": {From: 4, To: 2}}
	if !reflect.DeepEqual(res.Channels, want) {
		t.Fatalf("Channels = %+v, want %+v", res.Channels, want)
	}
	if got := rewindCursor(t, ctx, pool, peer, "trading"); got != 2 {
		t.Fatalf("cursor after truncated rewind = %d, want 2", got)
	}
	b, err := cutter.Next(ctx, peer, "trading")
	if err != nil || b == nil {
		t.Fatalf("Next after truncated rewind = (%+v, %v), want batch", b, err)
	}
	if b.FromNo != 2 || b.ToNo != 3 {
		t.Fatalf("recut batch range = (%d,%d], want (2,3]", b.FromNo, b.ToNo)
	}
}

func TestAdminRewind_TruncatedWhenAllChannelHistoryPurged(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	const peer = "store-017"
	rewindRegisterNode(t, ctx, pool, peer)
	for _, ch := range []string{"trading", "catalog", "unused"} {
		if _, err := pool.Exec(ctx, `INSERT INTO hs_channel (channel, max_rows) VALUES ($1, 1)`, ch); err != nil {
			t.Fatalf("insert channel %s: %v", ch, err)
		}
	}
	today := rewindLocalDay(t, pool)
	oldDay := today.AddDate(0, 0, -5)
	idleDay := today.AddDate(0, 0, -2)

	rewindSeedTxnDay(t, ctx, pool, oldDay, "trading", 1, 1, oldDay.Add(10*time.Hour))
	rewindSeedTxnDay(t, ctx, pool, oldDay, "trading", 2, 2, oldDay.Add(11*time.Hour))

	cutter := outbox.New(outbox.Options{Pool: pool})
	for {
		b, err := cutter.Next(ctx, peer, "trading")
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if b == nil {
			break
		}
		if err := cutter.Ack(ctx, b.ID); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
	if got := rewindCursor(t, ctx, pool, peer, "trading"); got != 2 {
		t.Fatalf("cursor before rewind = %d, want 2", got)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO hs_cursor (peer, channel, acked_no) VALUES ($1, 'unused', 0)`, peer); err != nil {
		t.Fatalf("insert unused cursor: %v", err)
	}

	suffix := oldDay.Format("20060102")
	for _, tbl := range []string{"hs_txn", "hs_outbox"} {
		part := tbl + "_" + suffix
		if _, err := pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE %s DETACH PARTITION public.%s`,
			tbl, part)); err != nil {
			t.Fatalf("detach %s: %v", part, err)
		}
		if _, err := pool.Exec(ctx, "DROP TABLE public."+part); err != nil {
			t.Fatalf("drop %s: %v", part, err)
		}
	}

	// Empty hs_txn across all channels and target day purged.
	res, err := admin.Rewind(ctx, pool, peer, oldDay.Add(12*time.Hour), "tester")
	if err != nil {
		t.Fatalf("Rewind (all history purged): %v", err)
	}
	if !res.Truncated {
		t.Fatalf("Truncated = false, want true when all channel history was purged")
	}
	if !reflect.DeepEqual(res.TruncatedChannels, []string{"trading"}) {
		t.Fatalf("TruncatedChannels = %v, want [trading]", res.TruncatedChannels)
	}
	if len(res.Channels) != 0 || res.BatchesReset != 0 {
		t.Fatalf("Channels=%+v BatchesReset=%d, want no cursor movement or batch reset", res.Channels, res.BatchesReset)
	}
	if got := rewindCursor(t, ctx, pool, peer, "trading"); got != 2 {
		t.Fatalf("trading cursor = %d, want unchanged 2", got)
	}
	if got := rewindCursor(t, ctx, pool, peer, "unused"); got != 0 {
		t.Fatalf("unused cursor = %d, want unchanged 0", got)
	}

	// Negative control: idle day whose partition IS still attached.
	if _, err := pool.Exec(ctx, `SELECT hs_ensure_partitions($1::date, 1)`, idleDay); err != nil {
		t.Fatalf("ensure idle partition: %v", err)
	}
	idleRes, err := admin.Rewind(ctx, pool, peer, idleDay.Add(12*time.Hour), "tester")
	if err != nil {
		t.Fatalf("Rewind (idle retained day): %v", err)
	}
	if idleRes.Truncated || len(idleRes.TruncatedChannels) != 0 || len(idleRes.Channels) != 0 {
		t.Fatalf("idle day Rewind = %+v, want not truncated and no changes", idleRes)
	}

	// Mixed case: hs_txn is non-empty for another channel (catalog, started
	// before oldDay so it has target_commit = NULL), while trading has no rows
	// in hs_txn at all and oldDay is purged.
	earlierDay := today.AddDate(0, 0, -6)
	rewindSeedTxnDay(t, ctx, pool, earlierDay, "catalog", 1, 10, earlierDay.Add(10*time.Hour))
	b, err := cutter.Next(ctx, peer, "catalog")
	if err != nil || b == nil {
		t.Fatalf("Next(catalog) = (%+v, %v), want batch", b, err)
	}
	if err := cutter.Ack(ctx, b.ID); err != nil {
		t.Fatalf("Ack(catalog): %v", err)
	}
	mixedRes, err := admin.Rewind(ctx, pool, peer, oldDay.Add(12*time.Hour), "tester")
	if err != nil {
		t.Fatalf("Rewind (mixed channels): %v", err)
	}
	if !mixedRes.Truncated {
		t.Fatalf("mixed Truncated = false, want true for purged trading channel")
	}
	if !reflect.DeepEqual(mixedRes.TruncatedChannels, []string{"trading"}) {
		t.Fatalf("mixed TruncatedChannels = %v, want [trading]", mixedRes.TruncatedChannels)
	}
	if got := rewindCursor(t, ctx, pool, peer, "trading"); got != 2 {
		t.Fatalf("mixed trading cursor = %d, want unchanged 2", got)
	}
	if got := rewindCursor(t, ctx, pool, peer, "catalog"); got != 1 {
		t.Fatalf("mixed catalog cursor = %d, want unchanged 1", got)
	}
}
