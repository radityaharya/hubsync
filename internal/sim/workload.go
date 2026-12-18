package sim

import (
	"os"
	"sort"
	"strconv"
	"strings"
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
	// OpCustomer edits the shared customer table on the hub or a spoke
	// (last-write-wins, relayed store to store).
	OpCustomer OpKind = "customer"
	// OpSharedRace is one writer in a concurrent same-row LWW cluster: several
	// nodes write the same customer key at the same simulated instant,
	// including a behind-clock writer and a soft delete followed by a
	// resurrection.
	OpSharedRace OpKind = "shared_race"
	// OpStocktake writes a stocktake burst on a random spoke: count lines in
	// statement-mode chunks on the stocktake channel, then one posting
	// transaction with the header update and the adjustments.
	OpStocktake OpKind = "stocktake"
)

const defaultStocktakeLines = 5000

// stocktakeLineCount returns the number of stocktake_line rows per burst.
// HS_SIM_STOCKTAKE_LINES scales it upward (or downward for small tests).
func stocktakeLineCount() int {
	raw := strings.TrimSpace(os.Getenv("HS_SIM_STOCKTAKE_LINES"))
	if raw == "" {
		return defaultStocktakeLines
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return defaultStocktakeLines
	}
	return n
}

// WorkloadOp is one generated operation. All choices and timestamps are made
// when the plan is generated from World.Rand and the fake clock, so equal seeds
// produce identical operation lists. Spoke is an index into World.Spokes (-1
// for hub writes). KeyID is the sale_id, product_id, price product_id,
// customer_id or stocktake_id; Value and Qty are deterministic payload values.
// For OpCustomer, Deleted soft-deletes (deleted_at is set) instead of clearing
// it. For OpStocktake, Lines is the number of stocktake_line rows and Chunks
// are the statement-mode insert chunk sizes (summing to Lines).
type WorkloadOp struct {
	At      time.Time
	Kind    OpKind
	Spoke   int
	KeyID   int64
	Value   int64
	Qty     int64
	Update  bool
	Deleted bool
	Lines   int
	Chunks  []int
	// RaceGroup groups concurrent writers that target the same shared key.
	// Writers in one group share KeyID and At.
	RaceGroup int
	// BehindBy is non-zero for a writer whose node clock is behind the shared
	// world clock by this amount.
	BehindBy time.Duration
}

// GenerateWorkload builds a deterministic workload of count operations for w.
// The first three operations seed a product, a price and a sale so that a
// small run still exercises every table; the next operations seed a shared
// customer and a stocktake burst, then the rest are drawn from w.Rand. The
// fake clock is advanced by each operation's simulated offset.
func GenerateWorkload(w *World, count int) []WorkloadOp {
	if w == nil || count <= 0 {
		return nil
	}
	spokes := len(w.Spokes)
	t := w.Clock.Now().UTC()
	start := t
	linesPerStocktake := stocktakeLineCount()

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
	nextCustomer := int64(1)
	var customerIDs []int64
	customerVersion := make(map[int64]int64)
	nextStocktake := make([]int64, spokes)
	for i := range nextStocktake {
		nextStocktake[i] = 1
	}

	ops := make([]WorkloadOp, 0, count)
	for i := 0; i < count; i++ {
		delta := time.Duration(1+w.Rand.IntN(30)) * time.Second
		t = t.Add(delta)
		var op WorkloadOp
		kind := chooseKind(w, i)
		if i >= 7 && i <= 10 {
			kind = OpSharedRace
		}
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
		case OpCustomer:
			spoke := -1
			update := false
			deleted := false
			switch i {
			case 3:
				// Seeded row on the hub, replicated to every spoke.
				spoke = -1
			case 5:
				if spokes > 0 {
					spoke = 0
				}
				update = true
			case 6:
				if spokes > 0 {
					spoke = 1 % spokes
				}
				update = true
				deleted = true
			default:
				if spokes > 0 {
					if r := w.Rand.IntN(spokes + 1); r < spokes {
						spoke = r
					}
				}
				update = len(customerIDs) > 0 && w.Rand.IntN(4) != 0
				deleted = w.Rand.IntN(6) == 0
			}
			var id int64
			if update && len(customerIDs) > 0 {
				if i == 5 || i == 6 {
					id = customerIDs[0]
				} else {
					id = customerIDs[w.Rand.IntN(len(customerIDs))]
				}
				customerVersion[id]++
			} else {
				id = nextCustomer
				nextCustomer++
				customerIDs = append(customerIDs, id)
				customerVersion[id] = 1
			}
			op = WorkloadOp{
				Kind:    OpCustomer,
				Spoke:   spoke,
				KeyID:   id,
				Value:   customerVersion[id],
				Update:  update,
				Deleted: deleted,
			}
		case OpSharedRace:
			// Concurrent same-row LWW cluster on customer 1: hub edit, a
			// behind-clock soft delete, a resurrection from another spoke and
			// a final concurrent edit. All four target the same key at the
			// same simulated instant so arrival order is decided by routing,
			// not by the generator.
			id := int64(1)
			if len(customerIDs) == 0 {
				customerIDs = append(customerIDs, id)
			}
			customerVersion[id]++
			spoke := -1
			deleted := false
			var behind time.Duration
			switch i {
			case 8:
				if spokes > 0 {
					spoke = 0
				}
				deleted = true
				behind = 30 * time.Second
			case 9:
				if spokes > 1 {
					spoke = 1
				} else if spokes > 0 {
					spoke = 0
				}
				deleted = false
				behind = 10 * time.Second
			case 10:
				if spokes > 2 {
					spoke = 2
				} else if spokes > 0 {
					spoke = spokes - 1
				}
				deleted = false
			}
			op = WorkloadOp{
				Kind:      OpSharedRace,
				Spoke:     spoke,
				KeyID:     id,
				Value:     customerVersion[id],
				Update:    true,
				Deleted:   deleted,
				RaceGroup: 1,
				BehindBy:  behind,
			}
		case OpStocktake:
			if spokes == 0 {
				id := nextProduct
				nextProduct++
				productIDs = append(productIDs, id)
				productVersion[id] = 1
				op = WorkloadOp{Kind: OpProduct, Spoke: -1, KeyID: id, Value: 1}
				break
			}
			spoke := w.Rand.IntN(spokes)
			id := nextStocktake[spoke]
			nextStocktake[spoke]++
			op = WorkloadOp{
				Kind:   OpStocktake,
				Spoke:  spoke,
				KeyID:  id,
				Lines:  linesPerStocktake,
				Chunks: stocktakeChunks(w, linesPerStocktake),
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
		if op.Kind == OpSharedRace {
			// All writers in this cluster observe the same instant; the
			// per-node clocks add their own skew.
			if len(ops) > 0 && ops[len(ops)-1].RaceGroup == op.RaceGroup {
				op.At = ops[len(ops)-1].At
			}
		}
		ops = append(ops, op)
	}
	w.Clock.Advance(t.Sub(start))
	return ops
}

// stocktakeChunks splits lines into deterministic statement-mode insert chunks
// of 500 to 2000 rows, driven by w.Rand.
func stocktakeChunks(w *World, lines int) []int {
	if lines <= 0 {
		return nil
	}
	var chunks []int
	remaining := lines
	for remaining > 0 {
		size := 500 + w.Rand.IntN(1501)
		if size >= remaining {
			size = remaining
		} else if remaining-size < 500 {
			size = remaining
		}
		chunks = append(chunks, size)
		remaining -= size
	}
	return chunks
}

func chooseKind(w *World, i int) OpKind {
	switch i {
	case 0:
		return OpProduct
	case 1:
		return OpPrice
	case 2:
		return OpSale
	case 3, 5, 6:
		return OpCustomer
	case 4:
		return OpStocktake
	}
	r := w.Rand.IntN(100)
	switch {
	case r < 40:
		return OpSale
	case r < 60:
		return OpProduct
	case r < 78:
		return OpPrice
	case r < 95:
		return OpCustomer
	default:
		return OpStocktake
	}
}

type faultKind string

const (
	faultDropResponse      faultKind = "drop_response"
	faultDuplicateRequest  faultKind = "duplicate_request"
	faultCutResponse       faultKind = "cut_response"
	faultKillRestart       faultKind = "kill_restart"
	faultPartition         faultKind = "partition"
	faultRestartHub        faultKind = "restart_hub"
	faultHoldTx            faultKind = "hold_tx"
	faultAbortAfterCapture faultKind = "abort_after_capture"
)

// faultPlan schedules one fault relative to the operation list. AtOp is the
// index of the operation about to run when the fault is applied. For
// faultHoldTx, HoldOps is the number of operations the transaction stays open
// and KeyID is the payload key for faultAbortAfterCapture.
//
// A poison hub->spoke transaction is deliberately NOT part of the default
// fault plan: it blocks a hub-to-spoke channel by design and must be injected
// only by tests that ask for it.
type faultPlan struct {
	AtOp              int
	Kind              faultKind
	Target            int
	Method            string
	PathPrefix        string
	CutBytes          int64
	PartitionOps      int
	PartitionDuration time.Duration
	HoldOps           int
	KeyID             int64
}

func generateFaultPlan(w *World, ops []WorkloadOp) []faultPlan {
	if w == nil || len(ops) < 4 || len(w.Spokes) == 0 {
		return nil
	}
	n := len(ops)
	spokes := len(w.Spokes)
	plans := make([]faultPlan, 0, 8)
	reserved := make([]bool, n+1)
	usedIndex := make(map[int]bool)

	// Partition one spoke while the hub keeps changing: pick a window where
	// one of the two operations executed while the agent is stopped is a hub
	// write.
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

	nextIndex := func(match func(int) bool) (int, bool) {
		candidates := make([]int, 0, n)
		for j := 1; j < n; j++ {
			if reserved[j] || usedIndex[j] {
				continue
			}
			if match != nil && !match(j) {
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
		var j int
		var ok bool
		if requireSale {
			j, ok = nextIndex(func(idx int) bool { return ops[idx-1].Kind == OpSale })
		} else {
			j, ok = nextIndex(nil)
		}
		if !ok {
			j, ok = nextIndex(nil)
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

	// Restart the hub at a random point, preferring right after a stocktake
	// starts so the restart can happen while the hub is applying its batches.
	if j, ok := nextIndex(func(idx int) bool { return ops[idx-1].Kind == OpStocktake }); ok {
		usedIndex[j] = true
		plans = append(plans, faultPlan{AtOp: j, Kind: faultRestartHub})
	} else if j, ok := nextIndex(nil); ok {
		usedIndex[j] = true
		plans = append(plans, faultPlan{AtOp: j, Kind: faultRestartHub})
	}

	// Hold an open transaction on a spoke across a few operations. It delays
	// partition purge but must not stop sync.
	if j, ok := nextIndex(nil); ok {
		usedIndex[j] = true
		plans = append(plans, faultPlan{AtOp: j, Kind: faultHoldTx, Target: w.Rand.IntN(spokes), HoldOps: 3})
	}

	// Capture a transaction on a spoke and roll it back: aborted writes must
	// never reach the outbox or another node.
	if j, ok := nextIndex(nil); ok {
		usedIndex[j] = true
		plans = append(plans, faultPlan{
			AtOp:   j,
			Kind:   faultAbortAfterCapture,
			Target: w.Rand.IntN(spokes),
			KeyID:  900000000 + int64(j),
		})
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
	return op.Kind == OpProduct || op.Kind == OpPrice || (op.Kind == OpCustomer && op.Spoke == -1)
}
