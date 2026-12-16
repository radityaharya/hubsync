package clock

import (
	"testing"
	"time"
)

func TestFakeAdvance(t *testing.T) {
	f := &Fake{T: time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)}
	f.Advance(90 * time.Second)
	want := time.Date(2026, 12, 16, 0, 1, 30, 0, time.UTC)
	if !f.Now().Equal(want) {
		t.Fatalf("got %v want %v", f.Now(), want)
	}
}
