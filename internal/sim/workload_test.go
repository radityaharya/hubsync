package sim

import (
	"reflect"
	"strings"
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

func TestSim_WorkloadNewKindsAndStocktake(t *testing.T) {
	t.Setenv("HS_SIM_STOCKTAKE_LINES", "6500")
	a := NewWorld(Config{Seed: 42, Spokes: 3})
	b := NewWorld(Config{Seed: 42, Spokes: 3})
	oa := GenerateWorkload(a, 24)
	ob := GenerateWorkload(b, 24)
	if !reflect.DeepEqual(oa, ob) {
		t.Fatal("same seed and stocktake size produced different workloads")
	}
	seen := map[OpKind]bool{}
	customerSpokes := map[int]bool{}
	var deletedSeen bool
	var stocktakes int
	for _, op := range oa {
		seen[op.Kind] = true
		if op.Kind == OpCustomer {
			customerSpokes[op.Spoke] = true
			if op.Deleted {
				deletedSeen = true
			}
			if op.Spoke < -1 || op.Spoke >= len(a.Spokes) {
				t.Fatalf("customer op has bad spoke index: %+v", op)
			}
		}
		if op.Kind == OpStocktake {
			stocktakes++
			if op.Lines != 6500 {
				t.Errorf("stocktake lines = %d, want 6500", op.Lines)
			}
			sum := 0
			for _, c := range op.Chunks {
				if c <= 0 {
					t.Errorf("stocktake chunk size = %d, want > 0", c)
				}
				sum += c
			}
			if sum != op.Lines {
				t.Errorf("chunks sum = %d, want %d", sum, op.Lines)
			}
			if len(op.Chunks) < 2 {
				t.Errorf("chunks = %v, want a few chunks", op.Chunks)
			}
		}
	}
	for _, kind := range []OpKind{OpProduct, OpPrice, OpSale, OpCustomer, OpStocktake} {
		if !seen[kind] {
			t.Errorf("workload has no %s operation", kind)
		}
	}
	if !deletedSeen {
		t.Error("workload has no soft-deleted customer edit")
	}
	if len(customerSpokes) < 2 || !customerSpokes[-1] {
		t.Errorf("customer edits do not span the hub and spokes: %v", customerSpokes)
	}
	if stocktakes < 1 {
		t.Error("workload has no stocktake burst")
	}

	t.Setenv("HS_SIM_STOCKTAKE_LINES", "")
	c := NewWorld(Config{Seed: 42, Spokes: 3})
	oc := GenerateWorkload(c, 12)
	foundDefault := false
	for _, op := range oc {
		if op.Kind == OpStocktake {
			foundDefault = true
			if op.Lines != defaultStocktakeLines {
				t.Errorf("default stocktake lines = %d, want %d", op.Lines, defaultStocktakeLines)
			}
		}
	}
	if !foundDefault {
		t.Fatal("small workload has no stocktake burst")
	}
}

func TestSim_FaultPlanIncludesNewFaults(t *testing.T) {
	w := NewWorld(Config{Seed: 7, Spokes: 3})
	ops := GenerateWorkload(w, 20)
	plans := generateFaultPlan(w, ops)
	kinds := map[faultKind]bool{}
	for _, p := range plans {
		kinds[p.Kind] = true
		if p.Kind == faultRestartHub && p.AtOp < 0 {
			t.Errorf("bad restart hub plan: %+v", p)
		}
		if p.Kind == faultHoldTx && p.HoldOps <= 0 {
			t.Errorf("hold tx plan has no hold duration: %+v", p)
		}
		if p.Kind == faultAbortAfterCapture && p.KeyID <= 0 {
			t.Errorf("abort after capture plan has no key: %+v", p)
		}
		if p.Kind == faultCutResponse && (p.Method != "GET" || p.PathPrefix != "/v1/pull") {
			t.Errorf("cut response plan = %+v, want GET /v1/pull", p)
		}
		if p.Kind == faultPartition && p.Target < 0 {
			t.Errorf("bad partition plan: %+v", p)
		}
	}
	for _, want := range []faultKind{
		faultPartition, faultKillRestart, faultDuplicateRequest, faultDropResponse,
		faultCutResponse, faultRestartHub, faultHoldTx, faultAbortAfterCapture,
	} {
		if !kinds[want] {
			t.Errorf("fault plan missing %s: %+v", want, plans)
		}
	}
	// Poison hub->spoke transactions are deliberately not part of the default
	// seeds.
	for _, p := range plans {
		if strings.Contains(string(p.Kind), "poison") {
			t.Errorf("default fault plan contains poison fault: %+v", p)
		}
	}
}

func TestSim_WorkloadConcurrentSharedRace(t *testing.T) {
	for _, seed := range []Seed{1, 7, 42} {
		w := NewWorld(Config{Seed: seed, Spokes: 3})
		ops := GenerateWorkload(w, 24)
		var cluster []WorkloadOp
		for _, op := range ops {
			if op.Kind == OpSharedRace && op.RaceGroup == 1 {
				cluster = append(cluster, op)
			}
		}
		if len(cluster) != 4 {
			t.Fatalf("seed %d: shared race cluster ops = %d, want 4", seed, len(cluster))
		}
		key := cluster[0].KeyID
		at := cluster[0].At
		spokes := map[int]bool{}
		behind := false
		deleted := false
		resurrected := false
		for _, op := range cluster {
			if op.KeyID != key {
				t.Fatalf("seed %d: race op key = %d, want %d", seed, op.KeyID, key)
			}
			if !op.At.Equal(at) {
				t.Fatalf("seed %d: race op At = %v, want %v", seed, op.At, at)
			}
			if !op.Update {
				t.Fatalf("seed %d: race op not an update: %+v", seed, op)
			}
			spokes[op.Spoke] = true
			if op.BehindBy > 0 {
				behind = true
			}
			if op.Deleted {
				deleted = true
			} else if deleted {
				resurrected = true
			}
		}
		if len(spokes) < 3 {
			t.Fatalf("seed %d: race writers span %d nodes, want >= 3", seed, len(spokes))
		}
		if !behind {
			t.Errorf("seed %d: race cluster has no behind-clock writer", seed)
		}
		if !deleted || !resurrected {
			t.Errorf("seed %d: race cluster deleted=%v resurrected=%v, want soft delete then resurrection", seed, deleted, resurrected)
		}
	}

	a := NewWorld(Config{Seed: 9, Spokes: 3})
	b := NewWorld(Config{Seed: 9, Spokes: 3})
	if got, want := GenerateWorkload(a, 24), GenerateWorkload(b, 24); !reflect.DeepEqual(got, want) {
		t.Fatal("concurrent shared race workload is not deterministic")
	}
}
