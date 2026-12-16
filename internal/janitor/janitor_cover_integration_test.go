//go:build integration

package janitor_test

import (
	"context"
	"testing"
	"time"

	"hubsync/internal/clock"
	"hubsync/internal/testutil"
)

func TestPollCover_OldestRetainedDayTracksPartitionDrop(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	today := time.Date(base.Year(), base.Month(), base.Day(), 0, 0, 0, 0, time.UTC)
	// Make sure today's pair exists regardless of when migrations ran.
	purgeEnsureDay(t, ctx, pool, today)

	oldDay := today.AddDate(0, 0, -3)
	purgeEnsureDay(t, ctx, pool, oldDay)

	got, err := j.OldestRetainedDay(ctx)
	if err != nil {
		t.Fatalf("OldestRetainedDay: %v", err)
	}
	if !got.Equal(oldDay) {
		t.Fatalf("OldestRetainedDay = %s, want oldest attached day %s", got.Format(time.RFC3339), oldDay.Format(time.RFC3339))
	}

	dropped, retained, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions: %v", err)
	}
	if !contains(dropped, dayKey(oldDay)) {
		t.Fatalf("Dropped = %v, want empty old day %s dropped; retained=%v", dropped, dayKey(oldDay), retained)
	}

	got, err = j.OldestRetainedDay(ctx)
	if err != nil {
		t.Fatalf("OldestRetainedDay after drop: %v", err)
	}
	if !got.Equal(today) {
		t.Fatalf("OldestRetainedDay after drop = %s, want %s", got.Format(time.RFC3339), today.Format(time.RFC3339))
	}
}

func TestPollCover_PurgeWithNoPreparedTransactions(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	base := dbToday(t, pool)
	fake := &clock.Fake{T: base}
	j := newJanitor(t, pool, fake, 3)

	dropped, retained, err := j.PurgePartitions(ctx)
	if err != nil {
		t.Fatalf("PurgePartitions with no prepared xacts: %v", err)
	}
	if len(dropped) != 0 {
		t.Errorf("Dropped = %v, want none for only recent partitions", dropped)
	}
	if len(retained) == 0 {
		t.Fatal("Retained is empty, want the current and future partitions marked too_recent")
	}
	for day, reason := range retained {
		if reason != "too_recent" {
			t.Errorf("Retained[%s] = %q, want too_recent", day, reason)
		}
	}
}
