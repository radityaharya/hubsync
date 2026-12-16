//go:build integration

package sim

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"
)

// TestSoak_ShortRunHoldsInvariants runs the soak driver against real Postgres
// for about three minutes: 4 spokes, 20 s epochs, a stocktake night every 45 s
// and a fault at least every 15 s. It asserts at least 4 epochs completed, at
// least one stocktake burst ran, at least 6 distinct fault kinds fired and no
// invariant was violated.
func TestSoak_ShortRunHoldsInvariants(t *testing.T) {
	t.Setenv("HS_SIM_STOCKTAKE_LINES", "1500")
	dsn := simTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	var out bytes.Buffer
	res := RunSoak(ctx, SoakConfig{
		Seed:          7,
		Spokes:        4,
		Duration:      3 * time.Minute,
		Epoch:         20 * time.Second,
		NightInterval: 45 * time.Second,
		FaultInterval: 15 * time.Second,
		WorkloadOps:   20,
		DSN:           dsn,
		Out:           &out,
	})
	t.Logf("soak output:\n%s", out.String())
	if res.Err != nil {
		t.Fatalf("RunSoak: %v\n%s", res.Err, out.String())
	}
	if len(res.Violations) != 0 {
		t.Fatalf("RunSoak violations: %+v\n%s", res.Violations, out.String())
	}
	if len(res.Epochs) < 4 {
		t.Fatalf("epochs = %d, want >= 4\n%s", len(res.Epochs), out.String())
	}
	stocktakes := 0
	for _, ep := range res.Epochs {
		stocktakes += ep.Stocktakes
	}
	if stocktakes < 1 {
		t.Fatalf("stocktakes = %d, want at least one burst\n%s", stocktakes, out.String())
	}
	firedKinds := make(map[faultKind]int)
	for _, rec := range res.Faults {
		if rec.Fired {
			firedKinds[rec.Kind]++
		}
	}
	kinds := make([]string, 0, len(firedKinds))
	for k := range firedKinds {
		kinds = append(kinds, string(k))
	}
	sort.Strings(kinds)
	if len(firedKinds) < 6 {
		t.Fatalf("distinct fired fault kinds = %d (%v), want >= 6; all records=%+v\n%s",
			len(firedKinds), kinds, res.Faults, out.String())
	}
	var progressLines int
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if strings.HasPrefix(line, "soak epoch=") {
			progressLines++
		}
	}
	if progressLines != len(res.Epochs) {
		t.Fatalf("progress lines = %d, epochs = %d", progressLines, len(res.Epochs))
	}
	fmt.Printf("soak short run: epochs=%d stocktakes=%d faults=%d/%d fired kinds=%v\n",
		len(res.Epochs), stocktakes, res.FaultsFired, res.FaultsPlanned, kinds)
}
