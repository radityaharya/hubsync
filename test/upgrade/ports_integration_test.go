//go:build integration

package upgrade

import (
	"testing"

	"hubsync/internal/testutil"
)

func TestFreePortsDistinctBelowEphemeral(t *testing.T) {
	seen := make(map[int]bool)
	for i := 0; i < 16; i++ {
		p := freePort(t)
		if p < upgradeDefaultPortBase || p >= testutil.EphemeralPortMin {
			t.Fatalf("freePort = %d, want in [%d, %d)", p, upgradeDefaultPortBase, testutil.EphemeralPortMin)
		}
		if seen[p] {
			t.Fatalf("freePort reused %d", p)
		}
		seen[p] = true
	}

	t.Setenv(upgradePortBaseEnv, "31500")
	a := newUpgradePortAllocator()
	p, err := a.Allocate()
	if err != nil {
		t.Fatalf("Allocate with %s override: %v", upgradePortBaseEnv, err)
	}
	if p < 31500 || p >= 31500+upgradePortCount {
		t.Fatalf("Allocate = %d, want in [%d, %d) from %s", p, 31500, 31500+upgradePortCount, upgradePortBaseEnv)
	}
}
