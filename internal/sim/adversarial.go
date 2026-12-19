package sim

import "time"

// HostileAction names one hostile-spoke behaviour exercised by the adversarial
// simulator.
type HostileAction string

const (
	HostileForgeOrigin      HostileAction = "forge_origin"
	HostileFutureUpdatedAt  HostileAction = "future_updated_at"
	HostileReplayBatch      HostileAction = "replay_batch"
	HostileReorderBatch     HostileAction = "reorder_batch"
	HostileOutOfRangeCommit HostileAction = "out_of_range_commit"
	HostileNonOwnedTable    HostileAction = "non_owned_table"
)

// HostileOp is one hostile action against a spoke. Node is the index into
// World.Spokes running the hostile code; ForgedOrigin and TargetNode are spoke
// indices (-1 for the hub). At uses the node's configured clock so future
// updated_at and behind-clock scenarios replay deterministically.
type HostileOp struct {
	Kind         HostileAction
	Node         int
	ForgedOrigin int
	TargetNode   int
	Table        string
	KeyID        int64
	Batch        int64
	At           time.Time
	OutOfRangeBy int64
}

// HostilePlan is a deterministic sequence covering every hostile behaviour.
type HostilePlan struct {
	Ops []HostileOp
}

// GenerateHostilePlan builds a deterministic hostile-spoke plan for w. The
// same seed always yields the same actions, including at least one forged
// origin, future updated_at, replayed and reordered batch, an out-of-range
// commit number and a write to a table the node does not own.
func GenerateHostilePlan(w *World, rounds int) HostilePlan {
	if w == nil || len(w.Spokes) == 0 || rounds <= 0 {
		return HostilePlan{}
	}
	spokes := len(w.Spokes)
	actions := []HostileAction{
		HostileForgeOrigin,
		HostileFutureUpdatedAt,
		HostileReplayBatch,
		HostileReorderBatch,
		HostileOutOfRangeCommit,
		HostileNonOwnedTable,
	}
	nonOwned := []string{"public.product", "public.price"}
	var plan HostilePlan
	for round := 0; round < rounds; round++ {
		for _, action := range actions {
			if action == HostileForgeOrigin && spokes < 2 {
				continue
			}
			node := w.Rand.IntN(spokes)
			forged := node
			if spokes >= 2 {
				forged = (node + 1 + w.Rand.IntN(spokes-1)) % spokes
			}
			target := (node + w.Rand.IntN(spokes)) % spokes
			table := "public.customer"
			if action == HostileNonOwnedTable {
				table = nonOwned[w.Rand.IntN(len(nonOwned))]
			}
			key := int64(1 + w.Rand.IntN(1000))
			op := HostileOp{
				Kind:         action,
				Node:         node,
				ForgedOrigin: forged,
				TargetNode:   target,
				Table:        table,
				KeyID:        key,
				Batch:        int64(round*len(actions) + 1),
				At:           w.NodeNow(w.Spokes[node].ID),
			}
			if action == HostileFutureUpdatedAt {
				op.At = w.NodeNow(w.Spokes[node].ID).Add(time.Duration(1+w.Rand.IntN(24)) * time.Hour)
			}
			if action == HostileOutOfRangeCommit {
				op.OutOfRangeBy = int64(1+w.Rand.IntN(1<<20)) << 20
			}
			plan.Ops = append(plan.Ops, op)
		}
	}
	return plan
}

// LifecycleAction names one operator/lifecycle event in the lifecycle fuzzer.
type LifecycleAction string

const (
	LifecyclePause     LifecycleAction = "pause"
	LifecycleResume    LifecycleAction = "resume"
	LifecycleDisable   LifecycleAction = "disable"
	LifecycleNeedsLoad LifecycleAction = "needs_load"
	LifecyclePurge     LifecycleAction = "janitor_purge"
	LifecycleRewind    LifecycleAction = "rewind"
	LifecycleWrite     LifecycleAction = "write"
)

// LifecycleStep is one event. Spoke < 0 means the hub for LifecycleWrite.
type LifecycleStep struct {
	Action LifecycleAction
	Spoke  int
}

// GenerateLifecycleSteps builds deterministic random pause/resume/disable/
// needs_load/janitor purge/rewind/write steps for w.
func GenerateLifecycleSteps(w *World, count int) []LifecycleStep {
	if w == nil || count <= 0 {
		return nil
	}
	spokes := len(w.Spokes)
	if spokes < 1 {
		spokes = 1
	}
	actions := []LifecycleAction{
		LifecyclePause, LifecyclePause,
		LifecycleResume, LifecycleResume,
		LifecycleDisable,
		LifecycleNeedsLoad,
		LifecyclePurge,
		LifecycleRewind,
		LifecycleWrite, LifecycleWrite,
	}
	steps := make([]LifecycleStep, 0, count)
	for i := 0; i < count; i++ {
		action := actions[w.Rand.IntN(len(actions))]
		spoke := w.Rand.IntN(spokes)
		if action == LifecycleWrite && len(w.Spokes) > 0 && w.Rand.IntN(2) == 0 {
			spoke = -1
		}
		steps = append(steps, LifecycleStep{Action: action, Spoke: spoke})
	}
	return steps
}
