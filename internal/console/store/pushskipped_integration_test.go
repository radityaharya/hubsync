//go:build integration

package store_test

import (
	"strings"
	"testing"
	"time"

	"hubsync/internal/clock"
	"hubsync/internal/console/store"
)

func TestConsoleStore_PushSkippedIndicator(t *testing.T) {
	pool, ctx := setupStoreDB(t)
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	recent := t0.Add(-5 * time.Second)
	addStoreNode(t, ctx, pool, "store-skip", "active", 13, &recent)
	execSQL(t, ctx, pool, `INSERT INTO hs_meta (key, value) VALUES ('push_skipped:store-skip', $1)`,
		`{"at":"2026-12-16T09:59:00Z","code":"unrouted_rows","message":"rows skipped: table has no enabled route from the pushing node's group to hub","channel":"trading","tables":["public.local_only"],"rows":3}`)

	st := store.New(pool, store.Options{Clock: fc})
	detail, err := st.SpokeDetail(ctx, "store-skip")
	if err != nil {
		t.Fatalf("SpokeDetail: %v", err)
	}
	if detail.PushSkipped == nil {
		t.Fatal("PushSkipped = nil, want record")
	}
	if detail.PushSkipped.Code != "unrouted_rows" || detail.PushSkipped.Rows != 3 ||
		detail.PushSkipped.Channel != "trading" || len(detail.PushSkipped.Tables) != 1 ||
		detail.PushSkipped.Tables[0] != "public.local_only" {
		t.Fatalf("PushSkipped = %+v", detail.PushSkipped)
	}
	if detail.Row.State == "failing" {
		t.Fatalf("skipped-row node state = failing, want non-failing indicator")
	}
	foundEvent := false
	for _, ev := range detail.Events {
		if ev.Level == "wrn" && strings.Contains(ev.Message, "rows skipped") {
			foundEvent = true
		}
	}
	if !foundEvent {
		t.Fatalf("Events = %+v, want warning event for skipped rows", detail.Events)
	}
	page, err := st.Errors(ctx)
	if err != nil {
		t.Fatalf("Errors: %v", err)
	}
	foundGroup := false
	for _, g := range page.Groups {
		if g.Kind == "push_skipped" && len(g.Spokes) == 1 && g.Spokes[0] == "store-skip" {
			foundGroup = true
		}
	}
	if !foundGroup {
		t.Fatalf("Errors groups = %+v, want push_skipped group", page.Groups)
	}
}
