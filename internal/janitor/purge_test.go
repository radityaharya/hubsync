package janitor

import (
	"testing"
	"time"
)

func TestTOPS2_DecideDrop(t *testing.T) {
	day := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	endOfDay := day.AddDate(0, 0, 1)
	noonDay := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	beforeEnd := endOfDay.Add(-time.Nanosecond)

	cases := []struct {
		name        string
		day         time.Time
		today       time.Time
		oldestXact  *time.Time
		hasPrepared bool
		uncommitted bool
		minAcked    map[string]int64
		maxCommit   map[string]int64
		wantDrop    bool
		wantReason  string
	}{
		{
			name:       "exactly one full day past drops",
			day:        day,
			today:      endOfDay,
			wantDrop:   true,
			wantReason: "",
		},
		{
			name:       "day at noon is normalised",
			day:        time.Date(2026, 12, 15, 18, 30, 0, 0, time.UTC),
			today:      noonDay,
			wantDrop:   true,
			wantReason: "",
		},
		{
			name:       "one nanosecond short of a full day is too recent",
			day:        day,
			today:      beforeEnd,
			wantDrop:   false,
			wantReason: "too_recent",
		},
		{
			name:       "today is too recent",
			day:        day.AddDate(0, 0, 1),
			today:      noonDay,
			wantDrop:   false,
			wantReason: "too_recent",
		},
		{
			name:       "future day is too recent",
			day:        day.AddDate(0, 0, 2),
			today:      noonDay,
			wantDrop:   false,
			wantReason: "too_recent",
		},
		{
			name:       "open transaction before end of day blocks",
			day:        day,
			today:      noonDay,
			oldestXact: &beforeEnd,
			wantDrop:   false,
			wantReason: "open_transaction",
		},
		{
			name:       "transaction exactly at end of day does not block",
			day:        day,
			today:      noonDay,
			oldestXact: &endOfDay,
			wantDrop:   true,
			wantReason: "",
		},
		{
			name:        "prepared transaction blocks",
			day:         day,
			today:       noonDay,
			hasPrepared: true,
			wantDrop:    false,
			wantReason:  "prepared_xact",
		},
		{
			name:        "uncommitted ticket row blocks",
			day:         day,
			today:       noonDay,
			uncommitted: true,
			wantDrop:    false,
			wantReason:  "uncommitted_ticket",
		},
		{
			name:       "unacked peer blocks (caller appends peer)",
			day:        day,
			today:      noonDay,
			minAcked:   map[string]int64{"trading": 4},
			maxCommit:  map[string]int64{"trading": 5},
			wantDrop:   false,
			wantReason: "unacked:trading",
		},
		{
			name:       "commit no equal to min acked drops",
			day:        day,
			today:      noonDay,
			minAcked:   map[string]int64{"trading": 5},
			maxCommit:  map[string]int64{"trading": 5},
			wantDrop:   true,
			wantReason: "",
		},
		{
			name:       "no active peers for channel drops",
			day:        day,
			today:      noonDay,
			maxCommit:  map[string]int64{"trading": 5},
			wantDrop:   true,
			wantReason: "",
		},
		{
			name:       "channel without active peers drops while acked channel checks",
			day:        day,
			today:      noonDay,
			minAcked:   map[string]int64{"catalog": 9},
			maxCommit:  map[string]int64{"catalog": 9, "trading": 5},
			wantDrop:   true,
			wantReason: "",
		},
		{
			name:       "unacked channel chosen deterministically",
			day:        day,
			today:      noonDay,
			minAcked:   map[string]int64{"catalog": 10, "trading": 2},
			maxCommit:  map[string]int64{"trading": 5, "catalog": 10},
			wantDrop:   false,
			wantReason: "unacked:trading",
		},
		{
			name:        "open transaction takes precedence over prepared and unacked",
			day:         day,
			today:       noonDay,
			oldestXact:  &beforeEnd,
			hasPrepared: true,
			minAcked:    map[string]int64{"trading": 1},
			maxCommit:   map[string]int64{"trading": 5},
			wantDrop:    false,
			wantReason:  "open_transaction",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotDrop, gotReason := decideDrop(
				tc.day, tc.today, tc.oldestXact, tc.hasPrepared,
				tc.uncommitted, tc.minAcked, tc.maxCommit,
			)
			if gotDrop != tc.wantDrop || gotReason != tc.wantReason {
				t.Fatalf("decideDrop = (%v, %q), want (%v, %q)",
					gotDrop, gotReason, tc.wantDrop, tc.wantReason)
			}
		})
	}
}
