package clock

import (
	"context"
	"math/rand/v2"
	"testing"
	"time"
)

var _ Rand = rand.New(rand.NewPCG(1, 2))

func TestFakeAdvance(t *testing.T) {
	f := &Fake{T: time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)}
	f.Advance(90 * time.Second)
	want := time.Date(2026, 12, 16, 0, 1, 30, 0, time.UTC)
	if !f.Now().Equal(want) {
		t.Fatalf("got %v want %v", f.Now(), want)
	}
}

func TestFakeSleeper(t *testing.T) {
	f := &Fake{T: time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)}
	s := FakeSleeper{C: f}
	if err := s.Sleep(context.Background(), time.Minute); err != nil {
		t.Fatal(err)
	}
	if got := f.Now().Sub(time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)); got != time.Minute {
		t.Fatalf("advanced %v", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Sleep(ctx, time.Minute); err == nil {
		t.Fatal("want ctx error")
	}
}

func TestRealSleeperCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := (RealSleeper{}).Sleep(ctx, time.Hour); err == nil {
		t.Fatal("want ctx error")
	}
	if err := (RealSleeper{}).Sleep(context.Background(), time.Millisecond); err != nil {
		t.Fatal(err)
	}
}
