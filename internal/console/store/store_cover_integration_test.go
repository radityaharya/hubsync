//go:build integration

package store_test

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/store"
)

func TestPollCover_SpokesFiltersSearchZoneAndPagination(t *testing.T) {
	pool, ctx := setupStoreDB(t)
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	recent := t0.Add(-5 * time.Second)
	oldSeen := t0.Add(-120 * time.Second)

	addChannel(t, ctx, pool, "trading")
	addTableRoute(t, ctx, pool, "public.sale", "trading", "hub", "store")
	seedChange(t, ctx, pool, 1, "trading", "hub", "public.sale", 3, t0.Add(-40*time.Second), `{"id":1}`, `{"id":1}`)

	for _, id := range []string{"store-behind", "store-disconnected", "store-old", "store-new"} {
		status := "active"
		seen := &recent
		if id == "store-disconnected" {
			seen = &oldSeen
		}
		addStoreNode(t, ctx, pool, id, status, 13, seen)
		if id != "store-behind" {
			addCursor(t, ctx, pool, id, "trading", 1)
		}
	}
	execSQL(t, ctx, pool, `INSERT INTO hs_meta (key, value) VALUES
		('agent_version:store-behind', '1.0.0'),
		('agent_version:store-disconnected', '1.0.0'),
		('agent_version:store-old', '0.9.0'),
		('agent_version:store-new', '1.0.0'),
		('node_meta:store-new', '{"zone":"east","tags":["pilot","ssd"]}'),
		('node_meta:store-old', '{"zone":"west","tags":["tier-2"]}')
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)

	st := store.New(pool, store.Options{Clock: fc})
	page, err := st.Spokes(ctx, dto.SpokeQuery{Limit: 100})
	if err != nil {
		t.Fatalf("Spokes: %v", err)
	}
	if page.Total != 4 || len(page.Rows) != 4 {
		t.Fatalf("Spokes total/rows = %d/%d, want 4/4", page.Total, len(page.Rows))
	}
	wantCounts := map[string]int{"all": 4, "failing": 0, "behind": 1, "disconnected": 1, "old_agent": 1}
	for k, want := range wantCounts {
		if page.Counts[k] != want {
			t.Errorf("Counts[%s] = %d, want %d", k, page.Counts[k], want)
		}
	}
	if got := strings.Join(page.Zones, ","); got != "default,east,west" {
		t.Errorf("Zones = %q, want default,east,west", got)
	}
	if page.Fleet.LatestAgent != "1.0.0" || page.Fleet.LatestSchema != 13 {
		t.Errorf("fleet latest = agent %q schema %d, want 1.0.0/13", page.Fleet.LatestAgent, page.Fleet.LatestSchema)
	}

	filterCases := []struct {
		filter string
		wantID string
	}{
		{"failing", ""},
		{"behind", "store-behind"},
		{"disconnected", "store-disconnected"},
		{"old_agent", "store-old"},
		{"all", ""},
	}
	for _, tc := range filterCases {
		got, err := st.Spokes(ctx, dto.SpokeQuery{Filter: tc.filter, Limit: 100})
		if err != nil {
			t.Fatalf("Spokes filter %q: %v", tc.filter, err)
		}
		if tc.wantID == "" {
			if tc.filter == "failing" && got.Total != 0 {
				t.Errorf("failing filter total = %d, want 0", got.Total)
			}
			if tc.filter == "all" && got.Total != 4 {
				t.Errorf("all filter total = %d, want 4", got.Total)
			}
			continue
		}
		if got.Total != 1 || len(got.Rows) != 1 || got.Rows[0].ID != tc.wantID {
			t.Errorf("filter %q = total %d rows %+v, want only %s", tc.filter, got.Total, got.Rows, tc.wantID)
		}
	}

	search, err := st.Spokes(ctx, dto.SpokeQuery{Search: "  PILOT "})
	if err != nil {
		t.Fatalf("Spokes search: %v", err)
	}
	if search.Total != 1 || search.Rows[0].ID != "store-new" {
		t.Errorf("search PILOT = total %d rows %+v, want store-new", search.Total, search.Rows)
	}
	zoneOnly, err := st.Spokes(ctx, dto.SpokeQuery{Zone: "west"})
	if err != nil {
		t.Fatalf("Spokes zone: %v", err)
	}
	if zoneOnly.Total != 1 || zoneOnly.Rows[0].ID != "store-old" {
		t.Errorf("zone west = total %d rows %+v, want store-old", zoneOnly.Total, zoneOnly.Rows)
	}

	paged, err := st.Spokes(ctx, dto.SpokeQuery{Limit: 2, Offset: 1})
	if err != nil {
		t.Fatalf("Spokes page: %v", err)
	}
	if paged.Total != 4 || len(paged.Rows) != 2 {
		t.Errorf("paged total/rows = %d/%d, want 4/2", paged.Total, len(paged.Rows))
	}
	pastEnd, err := st.Spokes(ctx, dto.SpokeQuery{Limit: 2, Offset: 100})
	if err != nil {
		t.Fatalf("Spokes past end: %v", err)
	}
	if pastEnd.Total != 4 || len(pastEnd.Rows) != 0 {
		t.Errorf("past-end total/rows = %d/%d, want 4/0", pastEnd.Total, len(pastEnd.Rows))
	}
	negativeOffset, err := st.Spokes(ctx, dto.SpokeQuery{Limit: 1, Offset: -5})
	if err != nil {
		t.Fatalf("Spokes negative offset: %v", err)
	}
	if len(negativeOffset.Rows) != 1 {
		t.Errorf("negative offset rows = %d, want 1", len(negativeOffset.Rows))
	}

	if _, err := st.Spokes(ctx, dto.SpokeQuery{Filter: "bogus"}); !errors.Is(err, dto.ErrInvalid) {
		t.Errorf("Spokes invalid filter err = %v, want ErrInvalid", err)
	}

	rows, err := st.FleetRows(ctx)
	if err != nil {
		t.Fatalf("FleetRows: %v", err)
	}
	if len(rows) != 4 {
		t.Fatalf("FleetRows = %d rows, want 4", len(rows))
	}
	for i := range rows {
		if rows[i].ID != page.Rows[i].ID {
			t.Errorf("FleetRows[%d] = %s, want same order as Spokes %s", i, rows[i].ID, page.Rows[i].ID)
		}
	}
}

func TestPollCover_SpokeDetailEventsSameErrorTokenMalformed(t *testing.T) {
	pool, ctx := setupStoreDB(t)
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	fc := &clock.Fake{T: t0}
	recent := t0.Add(-5 * time.Second)

	addChannel(t, ctx, pool, "trading")
	addTableRoute(t, ctx, pool, "public.sale", "trading", "hub", "store")
	addStoreNode(t, ctx, pool, "store1", "active", 13, &recent)
	addStoreNode(t, ctx, pool, "store2", "active", 13, &recent)
	addCursor(t, ctx, pool, "store1", "trading", 1)
	addCursor(t, ctx, pool, "store2", "trading", 1)

	// Commit 1 is inside store1's failed batch; commit 2 is queued behind it.
	seedChange(t, ctx, pool, 1, "trading", "hub", "public.sale", 2, t0.Add(-5*time.Minute),
		`{"id":1}`, `{"id":1,"name":"SECRET","amount":12345678901234567890}`)
	seedChange(t, ctx, pool, 2, "trading", "hub", "public.sale", 1, t0.Add(-4*time.Minute),
		`{"id":2}`, `{"id":2,"name":"queued"}`)

	const errText = "apply: postgres 23505 Key (id)=(1) already exists"
	addFailedBatch(t, ctx, pool, "store1", "trading", 0, 1, 2, 2, errText, t0.Add(-2*time.Minute))
	addFailedBatch(t, ctx, pool, "store2", "trading", 0, 1, 1, 1,
		"apply: postgres 23505 Key (id)=(2) already exists", t0.Add(-3*time.Minute))
	// An acked batch that previously failed produces an info event.
	acked := addFailedBatch(t, ctx, pool, "store1", "catalog", 0, 1, 1, 3, errText, t0.Add(-5*time.Minute))
	execSQL(t, ctx, pool, `UPDATE hs_batch SET status = 'acked', acked_at = $2 WHERE batch_id = $1`,
		acked, t0.Add(-time.Minute))

	// Malformed previous token entry is ignored and logged, never returned.
	execSQL(t, ctx, pool, `INSERT INTO hs_meta (key, value) VALUES ('token_prev:store1', 'garbage')`)

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	st := store.New(pool, store.Options{Clock: fc, Log: logger, TokenGrace: time.Hour})
	d, err := st.SpokeDetail(ctx, "store1")
	if err != nil {
		t.Fatalf("SpokeDetail: %v", err)
	}
	if d.Token.PreviousValidUntil != nil || d.Token.GraceSeconds != nil {
		t.Errorf("malformed token info = %+v, want zero", d.Token)
	}
	if !strings.Contains(logBuf.String(), "malformed token_prev") || !strings.Contains(logBuf.String(), "store1") {
		t.Errorf("warning log missing malformed token_prev: %s", logBuf.String())
	}
	if d.Failing == nil {
		t.Fatal("Failing is nil, want failed batch details")
	}
	if d.Failing.SameErrorSpokes != 1 {
		t.Errorf("SameErrorSpokes = %d, want 1", d.Failing.SameErrorSpokes)
	}
	if d.Failing.QueuedBehind != 1 {
		t.Errorf("QueuedBehind = %d, want 1", d.Failing.QueuedBehind)
	}
	if d.Failing.Table != "public.sale" || d.Failing.Summary != "duplicate key in public.sale" {
		t.Errorf("Failing table/summary = %q/%q", d.Failing.Table, d.Failing.Summary)
	}
	if len(d.Failing.Compare) != 3 {
		t.Errorf("Compare = %+v, want 3 columns", d.Failing.Compare)
	}
	for _, c := range d.Failing.Compare {
		if c.Column == "amount" && c.Incoming != "12345678901234567890" {
			t.Errorf("amount compare = %+v, numeric text changed", c)
		}
	}

	var sawFailed, sawAcked bool
	for _, e := range d.Events {
		if e.Level == "err" && strings.Contains(e.Message, "failed after 2 attempts") &&
			strings.Contains(e.Message, "duplicate key in public.sale") {
			sawFailed = true
		}
		if e.Level == "inf" && strings.Contains(e.Message, "acked after 3 failed attempts") &&
			e.T.Equal(t0.Add(-time.Minute)) {
			sawAcked = true
		}
	}
	if !sawFailed || !sawAcked {
		t.Errorf("events missing failed/acked messages: %+v", d.Events)
	}
}
