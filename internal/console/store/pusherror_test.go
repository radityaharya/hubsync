package store

import (
	"testing"
	"time"
)

func TestPushErrorGroups_IgnoresZeroTimestamps(t *testing.T) {
	t1 := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	recs := map[string]*pushErrorRecord{
		"store-a": {At: nil, Code: "apply_failed", Message: "boom", Channel: "trading"},
		"store-b": {At: &t1, Code: "apply_failed", Message: "boom", Channel: "trading"},
		"store-c": {At: &t2, Code: "apply_failed", Message: "boom", Channel: "trading"},
	}
	groups := pushErrorGroups(recs)
	if len(groups) != 1 {
		t.Fatalf("len(groups) = %d, want 1", len(groups))
	}
	g := groups[0]
	if !g.First.Equal(t1) {
		t.Errorf("First = %v, want %v (must ignore nil timestamp)", g.First, t1)
	}
	if !g.Last.Equal(t2) {
		t.Errorf("Last = %v, want %v", g.Last, t2)
	}
	if g.Count != 3 {
		t.Errorf("Count = %d, want 3", g.Count)
	}
}
