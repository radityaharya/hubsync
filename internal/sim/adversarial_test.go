package sim

import (
	"reflect"
	"testing"
)

func TestSim_HostilePlanDeterministicAndComplete(t *testing.T) {
	a := NewWorld(Config{Seed: 17, Spokes: 4})
	b := NewWorld(Config{Seed: 17, Spokes: 4})
	pa := GenerateHostilePlan(a, 2)
	pb := GenerateHostilePlan(b, 2)
	if !reflect.DeepEqual(pa, pb) {
		t.Fatal("same seed produced different hostile plans")
	}
	if len(pa.Ops) != 12 {
		t.Fatalf("hostile ops = %d, want 12", len(pa.Ops))
	}
	seen := map[HostileAction]int{}
	for _, op := range pa.Ops {
		seen[op.Kind]++
		if op.Node < 0 || op.Node >= len(a.Spokes) {
			t.Fatalf("bad hostile node in %+v", op)
		}
		if op.ForgedOrigin < 0 || op.ForgedOrigin >= len(a.Spokes) || op.ForgedOrigin == op.Node {
			t.Fatalf("bad forged origin in %+v", op)
		}
		if op.Kind == HostileFutureUpdatedAt && !op.At.After(a.Clock.Now()) {
			t.Fatalf("future updated_at not in the future: %+v", op)
		}
		if op.Kind == HostileOutOfRangeCommit && op.OutOfRangeBy <= 0 {
			t.Fatalf("out-of-range commit missing offset: %+v", op)
		}
	}
	for _, kind := range []HostileAction{
		HostileForgeOrigin, HostileFutureUpdatedAt, HostileReplayBatch,
		HostileReorderBatch, HostileOutOfRangeCommit, HostileNonOwnedTable,
	} {
		if seen[kind] != 2 {
			t.Errorf("hostile kind %s count = %d, want 2", kind, seen[kind])
		}
	}
	if reflect.DeepEqual(pa, GenerateHostilePlan(NewWorld(Config{Seed: 18, Spokes: 4}), 2)) {
		t.Fatal("different seeds produced identical hostile plans")
	}
	if len(GenerateHostilePlan(NewWorld(Config{Seed: 1, Spokes: -1}), 1).Ops) != 0 {
		t.Fatal("degenerate hostile plan should be empty")
	}
	one := GenerateHostilePlan(NewWorld(Config{Seed: 7, Spokes: 1}), 2)
	if len(one.Ops) != 10 {
		t.Fatalf("single-spoke hostile ops = %d, want 10 (forge_origin skipped)", len(one.Ops))
	}
	for _, op := range one.Ops {
		if op.Kind == HostileForgeOrigin {
			t.Fatalf("single-spoke hostile plan included forge_origin: %+v", op)
		}
		if op.Node != 0 || op.TargetNode != 0 {
			t.Fatalf("single-spoke hostile op out of range: %+v", op)
		}
	}
}

func TestSim_LifecycleStepsDeterministicAndCover(t *testing.T) {
	a := NewWorld(Config{Seed: 23, Spokes: 3})
	b := NewWorld(Config{Seed: 23, Spokes: 3})
	sa := GenerateLifecycleSteps(a, 200)
	sb := GenerateLifecycleSteps(b, 200)
	if !reflect.DeepEqual(sa, sb) {
		t.Fatal("same seed produced different lifecycle steps")
	}
	seen := map[LifecycleAction]int{}
	for _, step := range sa {
		seen[step.Action]++
		if step.Spoke < -1 || step.Spoke >= len(a.Spokes) {
			t.Fatalf("bad lifecycle spoke in %+v", step)
		}
	}
	for _, action := range []LifecycleAction{
		LifecyclePause, LifecycleResume, LifecycleDisable, LifecycleNeedsLoad,
		LifecyclePurge, LifecycleRewind, LifecycleWrite,
	} {
		if seen[action] == 0 {
			t.Errorf("lifecycle generator never produced %s", action)
		}
	}
	if reflect.DeepEqual(sa, GenerateLifecycleSteps(NewWorld(Config{Seed: 24, Spokes: 3}), 200)) {
		t.Fatal("different seeds produced identical lifecycle steps")
	}
}
