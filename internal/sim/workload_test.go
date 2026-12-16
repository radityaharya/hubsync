package sim

import (
	"reflect"
	"testing"
	"time"
)

func TestSim_WorkloadDeterminism(t *testing.T) {
	const count = 24
	a := NewWorld(Config{Seed: 42, Spokes: 3})
	b := NewWorld(Config{Seed: 42, Spokes: 3})
	oa := GenerateWorkload(a, count)
	ob := GenerateWorkload(b, count)

	if len(oa) != count || len(ob) != count {
		t.Fatalf("workload length = %d/%d, want %d", len(oa), len(ob), count)
	}
	if !reflect.DeepEqual(oa, ob) {
		t.Fatalf("same seed produced different workloads:\na=%+v\nb=%+v", oa, ob)
	}
	seen := map[OpKind]bool{}
	for _, op := range oa {
		seen[op.Kind] = true
		if op.Spoke < -1 || op.Spoke >= len(a.Spokes) {
			t.Fatalf("op %+v has bad spoke index (spokes=%d)", op, len(a.Spokes))
		}
	}
	for _, kind := range []OpKind{OpProduct, OpPrice, OpSale} {
		if !seen[kind] {
			t.Errorf("workload has no %s operation", kind)
		}
	}
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if !a.Clock.Now().After(start) {
		t.Fatalf("fake clock was not advanced by the workload: %v", a.Clock.Now())
	}

	c := NewWorld(Config{Seed: 43, Spokes: 3})
	oc := GenerateWorkload(c, count)
	if reflect.DeepEqual(oa, oc) {
		t.Fatal("different seeds produced identical workloads")
	}
}

func TestSim_FaultPlanDeterminism(t *testing.T) {
	makePlan := func(seed Seed) ([]WorkloadOp, []faultPlan) {
		w := NewWorld(Config{Seed: seed, Spokes: 3})
		ops := GenerateWorkload(w, 20)
		return ops, generateFaultPlan(w, ops)
	}
	opsA, faultsA := makePlan(7)
	opsB, faultsB := makePlan(7)
	if !reflect.DeepEqual(opsA, opsB) || !reflect.DeepEqual(faultsA, faultsB) {
		t.Fatalf("same seed produced different op/fault plans:\nops %v/%v\nfaults %+v/%+v", opsA, opsB, faultsA, faultsB)
	}
	_, faultsC := makePlan(8)
	if reflect.DeepEqual(faultsA, faultsC) {
		t.Fatal("different seeds produced identical fault plans")
	}
}
