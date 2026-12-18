//go:build integration

package tlscheck

import (
	"testing"

	"hubsync/internal/testutil"
)

func TestFreePortsDistinctBelowEphemeral(t *testing.T) {
	seen := make(map[int]bool)
	for i := 0; i < 16; i++ {
		p := freePort(t)
		if p < tlscheckDefaultPortBase || p >= testutil.EphemeralPortMin {
			t.Fatalf("freePort = %d, want in [%d, %d)", p, tlscheckDefaultPortBase, testutil.EphemeralPortMin)
		}
		if seen[p] {
			t.Fatalf("freePort reused %d", p)
		}
		seen[p] = true
	}

	t.Setenv(tlscheckPortBaseEnv, "32100")
	a := newTlscheckPortAllocator()
	p, err := a.Allocate()
	if err != nil {
		t.Fatalf("Allocate with %s override: %v", tlscheckPortBaseEnv, err)
	}
	if p < 32100 || p >= 32100+tlscheckPortCount {
		t.Fatalf("Allocate = %d, want in [%d, %d) from %s", p, 32100, 32100+tlscheckPortCount, tlscheckPortBaseEnv)
	}
}
