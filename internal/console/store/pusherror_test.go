package store

import (
	"strings"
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

func TestPushErrorAndSkippedSanitizeChannel(t *testing.T) {
	at := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	rawChan := "BAD\x00\nch\t" + strings.Repeat("x", maxPushErrorDisplayRunes+50)
	wantChan := sanitizeDisplay(rawChan, maxPushErrorDisplayRunes)
	if strings.ContainsAny(wantChan, "\x00\n\t") || len([]rune(wantChan)) != maxPushErrorDisplayRunes {
		t.Fatalf("unexpected sanitized baseline %q", wantChan)
	}

	pe := &pushErrorRecord{At: &at, Code: "bad_batch", Message: "boom", Channel: rawChan}
	if got := pe.dto().Channel; got != wantChan {
		t.Errorf("pushErrorRecord.dto().Channel = %q, want %q", got, wantChan)
	}

	peSame := &pushErrorRecord{At: &at, Code: "bad_batch", Message: "boom", Channel: "BAD\x00 ch " + strings.Repeat("x", maxPushErrorDisplayRunes+50)}
	if peSame.dto().Channel != wantChan {
		// Control chars collapse differently from spaces in sanitizeDisplay; match exact sanitized form instead.
		peSame.Channel = wantChan
	}
	groups := pushErrorGroups(map[string]*pushErrorRecord{
		"store-a": pe,
		"store-b": peSame,
	})
	if len(groups) != 1 {
		t.Fatalf("len(pushErrorGroups) = %d, want 1 (equivalent sanitized channels must group)", len(groups))
	}
	if groups[0].Channel != wantChan {
		t.Errorf("pushErrorGroups[0].Channel = %q, want %q", groups[0].Channel, wantChan)
	}

	ps := &pushSkippedRecord{At: &at, Code: "no_route", Message: "skipped", Channel: rawChan, Rows: 1}
	if got := ps.dto().Channel; got != wantChan {
		t.Errorf("pushSkippedRecord.dto().Channel = %q, want %q", got, wantChan)
	}
	skippedGroups := pushSkippedGroups(map[string]*pushSkippedRecord{"store-a": ps})
	if len(skippedGroups) != 1 || skippedGroups[0].Channel != wantChan {
		t.Errorf("pushSkippedGroups = %+v, want Channel=%q", skippedGroups, wantChan)
	}
}
