package sim

import (
	"sort"
	"time"
)

// OpKind identifies one seeded workload operation.
type OpKind string

const (
	// OpSale writes a sale on a random spoke (store -> hub, trading).
	OpSale OpKind = "sale"
	// OpProduct writes a catalog product on the hub (hub -> store, catalog).
	OpProduct OpKind = "product"
	// OpPrice writes a per-store price on the hub (hub -> store, catalog filter).
	OpPrice OpKind = "price"
)

// WorkloadOp is one generated operation. All choices and timestamps are made
// when the plan is generated from World.Rand and the fake clock, so equal seeds
// produce identical operation lists. Spoke is an index into World.Spokes (-1
// for hub catalog product writes). KeyID is the sale_id, product_id or
// price product_id; Value and Qty are deterministic payload values.
type WorkloadOp struct {
	At     time.Time
	Kind   OpKind
	Spoke  int
	KeyID  int64
	Value  int64
	Qty    int64
	Update bool
}

// GenerateWorkload builds a deterministic workload of count operations for w.
// The first three operations seed a product, a price and a sale so that a
// small run still exercises every table; the rest are drawn from w.Rand. The
// fake clock is advanced by each operation's simulated offset.
func GenerateWorkload(w *World, count int) []WorkloadOp {
	if w == nil || count <= 0 {
		return nil
	}
	spokes := len(w.Spokes)
	t := w.Clock.Now().UTC()
	start := t

	nextSale := make([]int64, spokes)
	saleIDs := make([][]int64, spokes)
	for i := range nextSale {
		nextSale[i] = 1
	}
	nextProduct := int64(1)
	var productIDs []int64
	productVersion := make(map[int64]int64)
	nextPrice := int64(1)
	priceIDs := make([][]int64, spokes)

	ops := make([]WorkloadOp, 0, count)
	for i := 0; i < count; i++ {
		delta := time.Duration(1+w.Rand.IntN(30)) * time.Second
		t = t.Add(delta)
		var op WorkloadOp
		kind := chooseKind(w, i)
		switch kind {
		case OpProduct:
			if len(productIDs) > 0 && w.Rand.IntN(4) == 0 {
				id := productIDs[w.Rand.IntN(len(productIDs))]
				productVersion[id]++
				op = WorkloadOp{Kind: OpProduct, Spoke: -1, KeyID: id, Value: productVersion[id], Update: true}
			} else {
				id := nextProduct
				nextProduct++
				productIDs = append(productIDs, id)
				productVersion[id] = 1
				op = WorkloadOp{Kind: OpProduct, Spoke: -1, KeyID: id, Value: 1}
			}
		case OpPrice:
			spoke := 0
			if spokes > 0 {
				spoke = w.Rand.IntN(spokes)
			}
			amount := int64(100 + w.Rand.IntN(100000))
			if len(priceIDs[spoke]) > 0 && w.Rand.IntN(2) == 0 {
				id := priceIDs[spoke][w.Rand.IntN(len(priceIDs[spoke]))]
				op = WorkloadOp{Kind: OpPrice, Spoke: spoke, KeyID: id, Value: amount, Update: true}
			} else {
				id := nextPrice
				nextPrice++
				priceIDs[spoke] = append(priceIDs[spoke], id)
				op = WorkloadOp{Kind: OpPrice, Spoke: spoke, KeyID: id, Value: amount}
			}
		default: // OpSale
			if spokes == 0 {
				// No spokes: fall back to a hub product write so the plan still
				// has valid work for a degenerate world.
				id := nextProduct
				nextProduct++
				productIDs = append(productIDs, id)
				productVersion[id] = 1
				op = WorkloadOp{Kind: OpProduct, Spoke: -1, KeyID: id, Value: 1}
				break
			}
			spoke := w.Rand.IntN(spokes)
			total := int64(1000 + w.Rand.IntN(100000))
			qty := int64(1 + w.Rand.IntN(10))
			if len(saleIDs[spoke]) > 0 && w.Rand.IntN(4) == 0 {
				id := saleIDs[spoke][w.Rand.IntN(len(saleIDs[spoke]))]
				op = WorkloadOp{Kind: OpSale, Spoke: spoke, KeyID: id, Value: total, Qty: qty, Update: true}
			} else {
				id := nextSale[spoke]
				nextSale[spoke]++
				saleIDs[spoke] = append(saleIDs[spoke], id)
				op = WorkloadOp{Kind: OpSale, Spoke: spoke, KeyID: id, Value: total, Qty: qty}
			}
		}
		op.At = t
		ops = append(ops, op)
	}
	w.Clock.Advance(t.Sub(start))
	return ops
}

func chooseKind(w *World, i int) OpKind {
	switch i {
	case 0:
		return OpProduct
	case 1:
		return OpPrice
	case 2:
		return OpSale
	}
	r := w.Rand.IntN(100)
	switch {
	case r < 45:
		return OpSale
	case r < 70:
		return OpProduct
	default:
		return OpPrice
	}
}

type faultKind string

const (
	faultDropResponse     faultKind = "drop_response"
	faultDuplicateRequest faultKind = "duplicate_request"
	faultCutResponse      faultKind = "cut_response"
	faultKillRestart      faultKind = "kill_restart"
	faultPartition        faultKind = "partition"
)

// faultPlan schedules one fault relative to the operation list. AtOp is the
// index of the operation about to run when the fault is applied.
type faultPlan struct {
	AtOp              int
	Kind              faultKind
	Target            int
	Method            string
	PathPrefix        string
	CutBytes          int64
	PartitionOps      int
	PartitionDuration time.Duration
}

func generateFaultPlan(w *World, ops []WorkloadOp) []faultPlan {
	if w == nil || len(ops) < 4 || len(w.Spokes) == 0 {
		return nil
	}
	n := len(ops)
	spokes := len(w.Spokes)
	plans := make([]faultPlan, 0, 5)
	reserved := make([]bool, n+1)
	usedIndex := make(map[int]bool)

	// Partition one spoke while the hub keeps changing: pick a window where
	// one of the two operations executed while the agent is stopped is a hub
	// catalog write.
	partitionCandidates := make([]int, 0, n)
	for p := 1; p <= n-3; p++ {
		if isHubOp(ops[p]) || isHubOp(ops[p+1]) {
			partitionCandidates = append(partitionCandidates, p)
		}
	}
	p := 1
	if len(partitionCandidates) > 0 {
		p = partitionCandidates[w.Rand.IntN(len(partitionCandidates))]
	}
	plans = append(plans, faultPlan{
		AtOp:              p,
		Kind:              faultPartition,
		Target:            w.Rand.IntN(spokes),
		PartitionOps:      2,
		PartitionDuration: 30 * time.Minute,
	})
	for j := p; j <= p+2 && j <= n; j++ {
		reserved[j] = true
	}
	usedIndex[p] = true

	nextIndex := func(requireSalePrev bool) (int, bool) {
		candidates := make([]int, 0, n)
		for j := 1; j < n; j++ {
			if reserved[j] || usedIndex[j] {
				continue
			}
			if requireSalePrev && ops[j-1].Kind != OpSale {
				continue
			}
			candidates = append(candidates, j)
		}
		if len(candidates) == 0 {
			return 0, false
		}
		return candidates[w.Rand.IntN(len(candidates))], true
	}

	kinds := []faultKind{faultKillRestart, faultDuplicateRequest, faultDropResponse, faultCutResponse}
	errorTargets := make(map[int]bool)
	for _, kind := range kinds {
		requireSale := kind != faultCutResponse
		j, ok := nextIndex(requireSale)
		if !ok {
			j, ok = nextIndex(false)
		}
		if !ok {
			break
		}
		usedIndex[j] = true
		target := 0
		if requireSale && ops[j-1].Kind == OpSale {
			target = ops[j-1].Spoke
		} else {
			target = w.Rand.IntN(spokes)
		}
		// Keep the cut fault off the agent already carrying the drop fault so
		// one channel backoff never delays the other fault's trigger request.
		if kind == faultCutResponse && spokes > 1 && errorTargets[target] {
			target = (target + 1 + w.Rand.IntN(spokes-1)) % spokes
		}
		fp := faultPlan{AtOp: j, Kind: kind, Target: target}
		switch kind {
		case faultDropResponse:
			fp.Method = "POST"
			fp.PathPrefix = "/v1/push"
			errorTargets[target] = true
		case faultDuplicateRequest:
			fp.Method = "POST"
			fp.PathPrefix = "/v1/push"
		case faultCutResponse:
			fp.Method = "GET"
			fp.PathPrefix = "/v1/pull"
			fp.CutBytes = 1 + int64(w.Rand.IntN(32))
			errorTargets[target] = true
		}
		plans = append(plans, fp)
	}
	sort.SliceStable(plans, func(i, j int) bool {
		if plans[i].AtOp != plans[j].AtOp {
			return plans[i].AtOp < plans[j].AtOp
		}
		return plans[i].Kind < plans[j].Kind
	})
	return plans
}

func isHubOp(op WorkloadOp) bool {
	return op.Kind == OpProduct || op.Kind == OpPrice
}
