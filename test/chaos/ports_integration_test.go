//go:build integration

package chaos

import (
	"testing"

	"hubsync/internal/testutil"
)

func TestFreePortsDistinctBelowEphemeral(t *testing.T) {
	seen := make(map[int]bool)
	for i := 0; i < 16; i++ {
		p := freePort(t)
		if p < chaosDefaultPortBase || p >= testutil.EphemeralPortMin {
			t.Fatalf("freePort = %d, want in [%d, %d)", p, chaosDefaultPortBase, testutil.EphemeralPortMin)
		}
		if seen[p] {
			t.Fatalf("freePort reused %d", p)
		}
		seen[p] = true
	}

	t.Setenv(chaosPortBaseEnv, "31800")
	a := newChaosPortAllocator()
	p, err := a.Allocate()
	if err != nil {
		t.Fatalf("Allocate with %s override: %v", chaosPortBaseEnv, err)
	}
	if p < 31800 || p >= 31800+chaosPortCount {
		t.Fatalf("Allocate = %d, want in [%d, %d) from %s", p, 31800, 31800+chaosPortCount, chaosPortBaseEnv)
	}
}
