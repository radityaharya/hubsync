package sim

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/clock"
)

const (
	// soakDefaultSpokes matches spec section 12/13: 20 simulated spokes.
	soakDefaultSpokes = 20
	// soakDefaultDuration is the release soak length.
	soakDefaultDuration = 72 * time.Hour
	// soakDefaultEpoch is one bounded RunDB-style workload slice of a soak.
	soakDefaultEpoch = time.Hour
	// soakDefaultNightInterval is the scaled simulated night: one stocktake
	// rotation per day of soak time.
	soakDefaultNightInterval = 24 * time.Hour
	// soakDefaultFaultInterval bounds the gap between injected faults.
	soakDefaultFaultInterval = 15 * time.Minute

	// soakGoroutineGrowthBound is the stated goroutine leak bound: the number
	// of live goroutines may not exceed the first epoch's baseline by more than
	// this many while it is also growing monotonically. RSS is recorded for
	// diagnosis but is not a pass/fail gate.
	soakGoroutineGrowthBound = 256
	// soakGoroutineStrictGrowthEpochs is the number of strictly increasing
	// epoch-to-epoch steps required before the goroutine guard fires.
	soakGoroutineStrictGrowthEpochs = 2
	// soakGoroutineInvariant names the guard's fail-fast violation.
	soakGoroutineInvariant = "M1_goroutine_growth"

	// Each epoch gets a disjoint key band so the same long-lived environment
	// can run many RunDB-style epochs without primary key reuse. product_id
	// and price.product_id are int4, so those tables use a smaller stride and
	// normalizeSoakConfig rejects schedules that would exceed int4.
	soakKeyStride      = int64(1_000_000_000)
	soakIntKeyStride   = int64(100_000)
	soakMaxInt32       = int64(1<<31 - 1)
	soakNightKeyOffset = int64(800_000_000)
	soakAbortKeyBase   = int64(900_000_000_000_000_000)
	soakMaxOpsPerEpoch = 50_000
)

// SoakConfig configures RunSoak. Zero values take the soak defaults: 20 spokes,
// 72 hours, 1 hour epochs, 24 hour nights, a fault at least every 15 minutes.
type SoakConfig struct {
	Seed           Seed
	Spokes         int           // number of spokes; <= 0 means 20
	Duration       time.Duration // real time to run; <= 0 means 72h
	Epoch          time.Duration // real time per workload epoch; <= 0 means 1h
	NightInterval  time.Duration // real time between stocktake nights; <= 0 means 24h
	FaultInterval  time.Duration // maximum real-time gap between faults; <= 0 means 15m
	WorkloadOps    int           // generated ops per epoch before night stocktakes; <= 0 means max(20, 2*Spokes)
	QuiesceTimeout time.Duration // per-epoch quiesce timeout; <= 0 means 60s
	MinFiredRatio  float64       // end-of-soak fault coverage ratio; <= 0 means 0.75
	Out            io.Writer     // progress and failure lines; default io.Discard
	DSN            string        // server DSN; empty reads HS_PG_DSN
}

// SoakEpoch is the accounting kept for one completed epoch of a soak.
type SoakEpoch struct {
	Epoch             int
	Elapsed           time.Duration // soak elapsed at the end of this epoch
	Ops               int           // workload operations executed
	FaultsFired       int
	FaultsPlanned     int
	QuiesceTime       time.Duration
	InvariantsChecked int
	Violations        []Violation
	Stocktakes        int // stocktake bursts scheduled/executed in this epoch
	RSSBytes          int64
	Goroutines        int
}

// SoakResult is the outcome of RunSoak.
type SoakResult struct {
	Seed          Seed
	Epochs        []SoakEpoch
	Violations    []Violation
	Err           error
	FaultsFired   int
	FaultsPlanned int
	FaultsMissed  []string
	Faults        []FaultRecord
	Elapsed       time.Duration
	Stocktakes    int
}

type soakEnv interface {
	soakWorld() *World
	soakPrepare(ctx context.Context) error
	soakRunEpoch(ctx context.Context, ops []WorkloadOp, faults []faultPlan) error
	soakQuiesce(ctx context.Context, timeout time.Duration) (*Violation, error)
	soakCheckInvariants(ctx context.Context) ([]Violation, error)
	soakFaults() FaultReport
	soakCleanup()
}

func (e *dbEnv) soakWorld() *World { return e.world }

func (e *dbEnv) soakPrepare(ctx context.Context) error { return e.prepare(ctx) }

func (e *dbEnv) soakRunEpoch(ctx context.Context, ops []WorkloadOp, faults []faultPlan) error {
	return e.runWorkloadOps(ctx, ops, faults)
}

func (e *dbEnv) soakQuiesce(ctx context.Context, timeout time.Duration) (*Violation, error) {
	if timeout <= 0 {
		timeout = simQuiesceTimeout
	}
	deadlineCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	var lastDetail string
	for {
		vs, err := checkI5Settled(deadlineCtx, e.world)
		if err == nil && len(vs) == 0 {
			return nil, nil
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil, fmt.Errorf("quiesce: %w", ctx.Err())
			}
			if deadlineCtx.Err() != nil {
				return &Violation{
					Invariant: "I5_no_stuck_batch",
					Detail:    "quiesce timeout: " + err.Error(),
				}, nil
			}
			return nil, fmt.Errorf("quiesce: %w", err)
		}
		lastDetail = vs[0].Detail
		select {
		case <-deadlineCtx.Done():
			if ctx.Err() != nil {
				return nil, fmt.Errorf("quiesce: %w", ctx.Err())
			}
			return &Violation{
				Invariant: "I5_no_stuck_batch",
				Detail:    "quiesce timeout after " + timeout.String() + ": " + lastDetail,
			}, nil
		case <-ticker.C:
		}
	}
}

// checkI5Settled evaluates the same I5 conditions as checkI5 but checks every
// spoke before the hub. Once the workload has stopped no spoke commits new
// transactions, so a spoke's max commit and its acked cursor are stable. If all
// spokes are acked, the hub has applied and acked their transactions; checking
// the hub last therefore also sees every relay the hub created. Checking the
// hub first (as checkI5 does for RunDB) can race a hub apply that commits
// between the hub check and the spokes' checks and return clean too early.
func checkI5Settled(ctx context.Context, w *World) ([]Violation, error) {
	nodes := worldNodes(w)
	if len(nodes) == 0 {
		return nil, nil
	}
	var hub nodeRef
	spokes := make([]nodeRef, 0, len(nodes)-1)
	for _, n := range nodes {
		if n.IsHub {
			hub = n
			continue
		}
		spokes = append(spokes, n)
	}
	ctl, err := loadControl(ctx, hub.Pool)
	if err != nil {
		return nil, err
	}
	hubPeers, err := activeNodes(ctx, hub.Pool)
	if err != nil {
		return nil, fmt.Errorf("sim: I5 active nodes: %w", err)
	}
	var vs []Violation
	checkOpen := func(node nodeRef) error {
		type batchRow struct {
			id, peer, channel, status string
			fromNo, toNo              int64
		}
		return withReadTx(ctx, node.Pool, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, invOpenBatchesSQL)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var b batchRow
				if err := rows.Scan(&b.id, &b.peer, &b.channel, &b.status, &b.fromNo, &b.toNo); err != nil {
					return err
				}
				vs = append(vs, Violation{
					Invariant: "I5_no_stuck_batch",
					Detail: fmt.Sprintf("node=%s table=hs_batch key=%s peer=%s channel=%s status=%s",
						node.ID, b.id, b.peer, b.channel, b.status),
				})
			}
			return rows.Err()
		})
	}
	checkCursors := func(node nodeRef, fromGroup string, peers []string, peerGroup string) error {
		maxByChannel, err := maxCommitByChannel(ctx, node.Pool)
		if err != nil {
			return fmt.Errorf("sim: I5 max commit on %s: %w", node.ID, err)
		}
		if len(peers) == 0 {
			return nil
		}
		routed := routedChannelsFor(ctl, fromGroup, peerGroup)
		for _, peer := range peers {
			for channel, maxNo := range maxByChannel {
				if maxNo <= 0 || !routed[channel] {
					continue
				}
				acked, err := cursorAcked(ctx, node.Pool, peer, channel)
				if err != nil {
					return fmt.Errorf("sim: I5 cursor %s/%s on %s: %w", peer, channel, node.ID, err)
				}
				if acked < maxNo {
					vs = append(vs, Violation{
						Invariant: "I5_no_stuck_batch",
						Detail: fmt.Sprintf("node=%s table=hs_cursor key=%s/%s acked_no=%d max_commit_no=%d",
							node.ID, peer, channel, acked, maxNo),
					})
				}
			}
		}
		return nil
	}

	for _, node := range spokes {
		if err := checkOpen(node); err != nil {
			return nil, fmt.Errorf("sim: I5 open batches on %s: %w", node.ID, err)
		}
		group := node.Group
		if group == "" {
			group = "store"
		}
		if err := checkCursors(node, group, []string{"hub"}, "hub"); err != nil {
			return nil, err
		}
	}
	if hub.Pool != nil {
		if err := checkOpen(hub); err != nil {
			return nil, fmt.Errorf("sim: I5 open batches on %s: %w", hub.ID, err)
		}
		if err := checkCursors(hub, "hub", hubPeers, "store"); err != nil {
			return nil, err
		}
	}
	return vs, nil
}

func (e *dbEnv) soakCheckInvariants(ctx context.Context) ([]Violation, error) {
	return checkInvariants(ctx, e.world, Invariants())
}

func (e *dbEnv) soakFaults() FaultReport {
	return FaultReport{Records: append([]FaultRecord(nil), e.faults.Records...)}
}

func (e *dbEnv) soakCleanup() { e.cleanup() }

type soakClock interface {
	Now() time.Time
}

type soakSleeper interface {
	Sleep(ctx context.Context, d time.Duration) error
}

type soakHooks struct {
	newEnv  func(SoakConfig) (soakEnv, error)
	clock   soakClock
	sleeper soakSleeper
	stats   func() (rssBytes int64, goroutines int)
}

func newSoakDBEnv(cfg SoakConfig) (soakEnv, error) {
	env, err := newDBEnv(DBConfig{
		Seed:           cfg.Seed,
		Spokes:         cfg.Spokes,
		WorkloadOps:    1, // unused: the soak driver generates per-epoch ops
		QuiesceTimeout: cfg.QuiesceTimeout,
		MinFiredRatio:  cfg.MinFiredRatio,
		Out:            cfg.Out,
		DSN:            cfg.DSN,
	})
	if err != nil {
		return nil, err
	}
	return env, nil
}

func normalizeSoakConfig(cfg SoakConfig) (SoakConfig, error) {
	if cfg.Spokes <= 0 {
		cfg.Spokes = soakDefaultSpokes
	}
	if cfg.Duration <= 0 {
		cfg.Duration = soakDefaultDuration
	}
	if cfg.Epoch <= 0 {
		cfg.Epoch = soakDefaultEpoch
	}
	if cfg.NightInterval <= 0 {
		cfg.NightInterval = soakDefaultNightInterval
	}
	if cfg.FaultInterval <= 0 {
		cfg.FaultInterval = soakDefaultFaultInterval
	}
	if cfg.WorkloadOps <= 0 {
		cfg.WorkloadOps = cfg.Spokes * 2
		if cfg.WorkloadOps < 20 {
			cfg.WorkloadOps = 20
		}
	}
	if cfg.WorkloadOps > soakMaxOpsPerEpoch {
		return SoakConfig{}, fmt.Errorf("workload ops per epoch %d exceeds max %d", cfg.WorkloadOps, soakMaxOpsPerEpoch)
	}
	epochs := int64(cfg.Duration / cfg.Epoch)
	if cfg.Duration%cfg.Epoch != 0 {
		epochs++
	}
	if epochs*soakIntKeyStride+int64(cfg.WorkloadOps)+1 > soakMaxInt32 {
		return SoakConfig{}, fmt.Errorf("schedule of %d epochs of %s exceeds the int4 product/price key range; increase -epoch", epochs, cfg.Epoch)
	}
	if cfg.QuiesceTimeout <= 0 {
		cfg.QuiesceTimeout = simQuiesceTimeout
	}
	if cfg.MinFiredRatio <= 0 {
		cfg.MinFiredRatio = DefaultMinFiredRatio
	}
	if cfg.Out == nil {
		cfg.Out = io.Discard
	}
	return cfg, nil
}

// RunSoak runs the soak driver for cfg.Duration of real time against real
// Postgres. The environment (hub, spokes, capture, routes, agents) is prepared
// once and reused across epochs; each epoch runs a generated workload, injects
// scheduled faults, quiesces, and checks invariants I1..I7. The first violation
// stops the run, prints the seed, epoch and invariant, and returns. The same
// seed and schedule replay the run.
func RunSoak(ctx context.Context, cfg SoakConfig) SoakResult {
	return runSoak(ctx, cfg, soakHooks{})
}

func runSoak(ctx context.Context, cfg SoakConfig, hooks soakHooks) SoakResult {
	if hooks.newEnv == nil {
		hooks.newEnv = newSoakDBEnv
	}
	if hooks.clock == nil {
		hooks.clock = clock.Real{}
	}
	if hooks.sleeper == nil {
		hooks.sleeper = clock.RealSleeper{}
	}
	if hooks.stats == nil {
		hooks.stats = soakProcStats
	}

	res := SoakResult{Seed: cfg.Seed}
	norm, err := normalizeSoakConfig(cfg)
	if err != nil {
		res.Err = fmt.Errorf("soak: seed %d: %w", cfg.Seed, err)
		return res
	}
	cfg = norm
	res.Seed = cfg.Seed
	out := cfg.Out

	if err := ctx.Err(); err != nil {
		res.Err = fmt.Errorf("soak: seed %d: %w", cfg.Seed, err)
		return res
	}
	env, err := hooks.newEnv(cfg)
	if err != nil {
		res.Err = fmt.Errorf("soak: seed %d: %w", cfg.Seed, err)
		return res
	}
	defer env.soakCleanup()
	if err := env.soakPrepare(ctx); err != nil {
		res.Err = fmt.Errorf("soak: seed %d: %w", cfg.Seed, err)
		return res
	}
	w := env.soakWorld()
	if w == nil {
		res.Err = fmt.Errorf("soak: seed %d: environment returned nil world", cfg.Seed)
		return res
	}
	if w.Rand == nil {
		res.Err = fmt.Errorf("soak: seed %d: world has nil RNG", cfg.Seed)
		return res
	}

	bag := &soakFaultBag{}
	start := hooks.clock.Now()
	deadline := start.Add(cfg.Duration)
	nextNight := start.Add(cfg.NightInterval)
	nextFaultAt := start.Add(soakFaultGap(w, cfg.FaultInterval))
	nightRotation := 0

	var allRecords []FaultRecord
	var goroutineCounts []int
	goroutineBaseline := 0
	strictIncreases := 0
	stopped := false
	epochNo := 0
	invariantCount := len(Invariants())

	for {
		if err := ctx.Err(); err != nil {
			res.Err = fmt.Errorf("soak: seed %d: epoch %d: %w", cfg.Seed, epochNo+1, err)
			stopped = true
			break
		}
		epochStart := hooks.clock.Now()
		if !epochStart.Before(deadline) {
			break
		}
		epochNo++
		epochEnd := epochStart.Add(cfg.Epoch)
		if epochEnd.After(deadline) {
			epochEnd = deadline
		}

		base := int64(epochNo) * soakKeyStride
		generated := GenerateWorkload(w, cfg.WorkloadOps)
		ops := make([]WorkloadOp, 0, len(generated))
		for _, op := range generated {
			// Stocktakes happen on scheduled nights, not at random in an epoch.
			if op.Kind == OpStocktake {
				continue
			}
			op.KeyID += soakKeyBase(epochNo, op.Kind)
			ops = append(ops, op)
		}

		// One stocktake burst per spoke in a rotating subset for every night
		// boundary that falls inside this epoch.
		nightStocktakes := 0
		nightKeySeq := 0
		for !nextNight.After(epochEnd) {
			subset := soakNightSubsetSize(cfg.Spokes)
			lines := stocktakeLineCount()
			for k := 0; k < subset; k++ {
				spokeIdx := (nightRotation + k) % cfg.Spokes
				ops = append(ops, WorkloadOp{
					At:     w.Clock.Now().UTC(),
					Kind:   OpStocktake,
					Spoke:  spokeIdx,
					KeyID:  base + soakNightKeyOffset + int64(nightKeySeq),
					Lines:  lines,
					Chunks: stocktakeChunks(w, lines),
				})
				nightKeySeq++
				nightStocktakes++
			}
			nightRotation = (nightRotation + subset) % cfg.Spokes
			nextNight = nextNight.Add(cfg.NightInterval)
		}

		// Faults scheduled at random intervals, never more than FaultInterval
		// apart, mapped to this epoch's operations and kinds drawn from a
		// shuffled bag of every existing fault kind.
		var faults []faultPlan
		for nextFaultAt.Before(epochEnd) {
			kind := bag.next(w)
			frac := 0.0
			if nextFaultAt.After(epochStart) && epochEnd.After(epochStart) {
				frac = float64(nextFaultAt.Sub(epochStart)) / float64(epochEnd.Sub(epochStart))
			}
			atOp := 0
			if len(ops) > 1 {
				atOp = 1 + int(frac*float64(len(ops)-1))
				if atOp >= len(ops) {
					atOp = len(ops) - 1
				}
			}
			faults = append(faults, soakFaultPlan(w, kind, atOp, epochNo, cfg.Spokes))
			nextFaultAt = nextFaultAt.Add(soakFaultGap(w, cfg.FaultInterval))
		}

		runErr := env.soakRunEpoch(ctx, ops, faults)
		report := env.soakFaults()
		allRecords = append(allRecords, report.Records...)
		fired, planned := report.Fired(), report.Planned()
		if runErr != nil {
			res.Err = fmt.Errorf("soak: seed %d: epoch %d: %w", cfg.Seed, epochNo, runErr)
			stopped = true
			break
		}

		qStart := hooks.clock.Now()
		qv, qerr := env.soakQuiesce(ctx, cfg.QuiesceTimeout)
		qDur := hooks.clock.Now().Sub(qStart)
		if qerr != nil {
			res.Err = fmt.Errorf("soak: seed %d: epoch %d: quiesce: %w", cfg.Seed, epochNo, qerr)
			stopped = true
			break
		}
		var vs []Violation
		if qv != nil {
			vs = append(vs, *qv)
		}
		svs, sverr := env.soakCheckInvariants(ctx)
		if sverr != nil {
			res.Err = fmt.Errorf("soak: seed %d: epoch %d: %w", cfg.Seed, epochNo, sverr)
			stopped = true
			break
		}
		vs = append(vs, svs...)

		rss, goroutines := hooks.stats()
		if epochNo == 1 {
			goroutineBaseline = goroutines
			strictIncreases = 0
		} else {
			if goroutines > goroutineCounts[len(goroutineCounts)-1] {
				strictIncreases++
			} else {
				strictIncreases = 0
			}
			if goroutines-goroutineBaseline > soakGoroutineGrowthBound &&
				strictIncreases >= soakGoroutineStrictGrowthEpochs {
				vs = append(vs, Violation{
					Invariant: soakGoroutineInvariant,
					Detail: fmt.Sprintf("goroutine growth baseline=%d current=%d growth=%d bound=%d max_growth=%d strictly_increasing_epochs=%d",
						goroutineBaseline, goroutines, goroutines-goroutineBaseline,
						goroutineBaseline+soakGoroutineGrowthBound, soakGoroutineGrowthBound, strictIncreases+1),
				})
			}
		}
		goroutineCounts = append(goroutineCounts, goroutines)

		recordEpoch := func() {
			ep := SoakEpoch{
				Epoch:             epochNo,
				Elapsed:           hooks.clock.Now().Sub(start),
				Ops:               len(ops),
				FaultsFired:       fired,
				FaultsPlanned:     planned,
				QuiesceTime:       qDur,
				InvariantsChecked: invariantCount,
				Violations:        append([]Violation(nil), vs...),
				Stocktakes:        nightStocktakes,
				RSSBytes:          rss,
				Goroutines:        goroutines,
			}
			res.Epochs = append(res.Epochs, ep)
			res.Stocktakes += nightStocktakes
			_, _ = fmt.Fprintf(out, "soak epoch=%d elapsed=%s ops=%d faults=%d/%d violations=%d\n",
				epochNo, ep.Elapsed.Round(time.Second), ep.Ops, fired, planned, len(vs))
		}

		if len(vs) > 0 {
			recordEpoch()
			for _, v := range vs {
				_, _ = fmt.Fprintf(out, "FAIL seed=%d epoch=%d invariant=%s: %s\n",
					cfg.Seed, epochNo, v.Invariant, v.Detail)
			}
			res.Violations = append(res.Violations, vs...)
			stopped = true
			break
		}

		after := hooks.clock.Now()
		if after.Before(deadline) {
			if wait := epochEnd.Sub(after); wait > 0 {
				if err := hooks.sleeper.Sleep(ctx, wait); err != nil {
					res.Err = fmt.Errorf("soak: seed %d: epoch %d: sleep: %w", cfg.Seed, epochNo, err)
					stopped = true
					break
				}
			}
		}
		recordEpoch()
	}

	res.Elapsed = hooks.clock.Now().Sub(start)
	report := FaultReport{Records: allRecords}
	res.Faults = append([]FaultRecord(nil), allRecords...)
	res.FaultsFired = report.Fired()
	res.FaultsPlanned = report.Planned()
	res.FaultsMissed = report.MissedKinds()

	if !stopped && res.Err == nil && report.Planned() > 0 {
		if cov := report.CoverageViolations(cfg.MinFiredRatio); len(cov) > 0 {
			for _, v := range cov {
				_, _ = fmt.Fprintf(out, "FAIL seed=%d epoch=%d invariant=%s: %s\n",
					cfg.Seed, epochNo, v.Invariant, v.Detail)
			}
			res.Violations = append(res.Violations, cov...)
		}
	}
	totalOps := 0
	for _, ep := range res.Epochs {
		totalOps += ep.Ops
	}
	_, _ = fmt.Fprintf(out, "soak result seed=%d elapsed=%s epochs=%d ops=%d faults=%d/%d missed=[%s] violations=%d\n",
		cfg.Seed, res.Elapsed.Round(time.Second), len(res.Epochs), totalOps,
		res.FaultsFired, res.FaultsPlanned, strings.Join(res.FaultsMissed, ","), len(res.Violations))
	return res
}

// soakKeyBase returns the per-epoch primary key offset for one operation kind.
// product/price keys are int4 on the hub; sale, customer and stocktake keys are
// int8 and use the wider stride.
func soakKeyBase(epoch int, kind OpKind) int64 {
	if kind == OpProduct || kind == OpPrice {
		return int64(epoch) * soakIntKeyStride
	}
	return int64(epoch) * soakKeyStride
}

// soakNightSubsetSize returns how many spokes take part in each night's
// stocktake rotation: a quarter of the spokes, at least 2 (or all spokes when
// there are fewer than 2). 20 spokes rotate 5 per night; 4 spokes rotate 2.
func soakNightSubsetSize(spokes int) int {
	if spokes <= 0 {
		return 0
	}
	n := (spokes + 3) / 4
	if n < 2 {
		n = 2
	}
	if n > spokes {
		n = spokes
	}
	return n
}

type soakFaultBag struct {
	order []faultKind
	pos   int
}

func soakAllFaultKinds() []faultKind {
	return []faultKind{
		faultDropResponse, faultDuplicateRequest, faultCutResponse,
		faultKillRestart, faultPartition, faultRestartHub,
		faultHoldTx, faultAbortAfterCapture,
	}
}

func (b *soakFaultBag) next(w *World) faultKind {
	if len(b.order) == 0 {
		b.order = soakAllFaultKinds()
		shuffleFaultKinds(w, b.order)
		b.pos = 0
	}
	if b.pos >= len(b.order) {
		shuffleFaultKinds(w, b.order)
		b.pos = 0
	}
	k := b.order[b.pos]
	b.pos++
	return k
}

func shuffleFaultKinds(w *World, kinds []faultKind) {
	if w == nil || w.Rand == nil || len(kinds) < 2 {
		return
	}
	w.Rand.Shuffle(len(kinds), func(i, j int) {
		kinds[i], kinds[j] = kinds[j], kinds[i]
	})
}

// soakFaultGap returns a random gap in [interval/2, interval], so consecutive
// faults are never more than interval apart.
func soakFaultGap(w *World, interval time.Duration) time.Duration {
	if interval <= 0 {
		return time.Nanosecond
	}
	half := interval / 2
	if half <= 0 {
		half = interval
	}
	span := interval - half
	if span <= 0 || w == nil || w.Rand == nil {
		return interval
	}
	n := w.Rand.Int64N(int64(span) + 1)
	gap := half + time.Duration(n)
	if gap <= 0 {
		return time.Nanosecond
	}
	return gap
}

func soakFaultPlan(w *World, kind faultKind, atOp, epoch, spokes int) faultPlan {
	target := 0
	if spokes > 0 && w != nil && w.Rand != nil {
		target = w.Rand.IntN(spokes)
	}
	fp := faultPlan{AtOp: atOp, Kind: kind, Target: target}
	switch kind {
	case faultDropResponse:
		fp.Method = http.MethodPost
		fp.PathPrefix = "/v1/push"
	case faultDuplicateRequest:
		fp.Method = http.MethodPost
		fp.PathPrefix = "/v1/push"
	case faultCutResponse:
		fp.Method = http.MethodGet
		fp.PathPrefix = "/v1/pull"
		if w != nil && w.Rand != nil {
			fp.CutBytes = 1 + int64(w.Rand.IntN(32))
		} else {
			fp.CutBytes = 1
		}
	case faultPartition:
		fp.PartitionOps = 2
		fp.PartitionDuration = 30 * time.Minute
	case faultHoldTx:
		fp.HoldOps = 3
	case faultAbortAfterCapture:
		fp.KeyID = soakAbortKeyBase + int64(epoch)*1000 + int64(atOp)
	}
	return fp
}

func soakProcStats() (int64, int) {
	return readProcRSSBytes(), runtime.NumGoroutine()
}

func readProcRSSBytes() int64 {
	b, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	fields := strings.Fields(string(b))
	if len(fields) < 2 {
		return 0
	}
	pages, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil || pages < 0 {
		return 0
	}
	return pages * int64(os.Getpagesize())
}
