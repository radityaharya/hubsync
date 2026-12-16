package sim

import "context"

type Violation struct {
	Invariant string
	Detail    string
}

type Invariant interface {
	Name() string // "I1_spoke_rows_on_hub" ...
	Check(ctx context.Context, w *World) ([]Violation, error)
}

// Invariants returns the 7 invariants of spec §12 in fixed order. In M0 they
// are stubs returning nil, nil.
func Invariants() []Invariant {
	return []Invariant{
		// TODO(M1): every spoke-owned row exists identically on the hub.
		stubInvariant{name: "I1_spoke_rows_on_hub"},
		// TODO(M2): every hub-owned row exists identically on every active spoke.
		stubInvariant{name: "I2_hub_rows_on_spokes"},
		// TODO(M2): shared tables are identical on all nodes.
		stubInvariant{name: "I3_shared_tables_identical"},
		// TODO(M3): each receiver applied each channel's transactions in the origin's commit order, each transaction whole.
		stubInvariant{name: "I4_commit_order_whole_txn"},
		// TODO(M2): no batch is stuck.
		stubInvariant{name: "I5_no_stuck_batch"},
		// TODO(M2): hs_conflict_log explains every LWW decision.
		stubInvariant{name: "I6_conflict_log_explains_lww"},
		// TODO(M2): all outbox partitions older than a day are droppable.
		stubInvariant{name: "I7_old_partitions_droppable"},
	}
}

type stubInvariant struct {
	name string
}

func (s stubInvariant) Name() string { return s.name }

func (s stubInvariant) Check(ctx context.Context, w *World) ([]Violation, error) {
	return nil, nil
}
