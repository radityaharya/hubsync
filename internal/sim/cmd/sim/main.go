package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"hubsync/internal/sim"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

type simRunner func(context.Context, sim.Config) sim.Result

type simDBRunner func(context.Context, sim.DBConfig) sim.Result

type soakRunner func(context.Context, sim.SoakConfig) sim.SoakResult

func run(args []string, stdout, stderr io.Writer) int {
	return runWithAll(context.Background(), args, stdout, stderr, sim.Run, sim.RunDB, sim.RunSoak)
}

func runWith(ctx context.Context, args []string, stdout, stderr io.Writer, runSim simRunner) int {
	return runWithAll(ctx, args, stdout, stderr, runSim, sim.RunDB, sim.RunSoak)
}

func runWithBoth(ctx context.Context, args []string, stdout, stderr io.Writer, runSim simRunner, runDB simDBRunner) int {
	return runWithAll(ctx, args, stdout, stderr, runSim, runDB, sim.RunSoak)
}

func runWithAll(ctx context.Context, args []string, stdout, stderr io.Writer,
	runSim simRunner, runDB simDBRunner, runSoak soakRunner) int {
	fs := flag.NewFlagSet("sim", flag.ContinueOnError)
	fs.SetOutput(stderr)
	seeds := fs.Int("seeds", 20, "run seeds 1..N unless -seed is set")
	seed := fs.Uint64("seed", 0, "run exactly this seed (0 = unset; soak defaults to seed 1)")
	soak := fs.Bool("soak", false, "run the soak driver")
	hours := fs.Float64("hours", 72, "soak duration in hours (fractional values allowed, e.g. 0.25)")
	spokes := fs.Int("spokes", 0, "spoke count override (0 = derived from seed; soak defaults to 20)")
	duration := fs.Duration("duration", 0, "simulated duration override (-db/-sim); real duration override for -soak")
	nightInterval := fs.Duration("night-interval", 24*time.Hour, "soak interval between stocktake nights (real time)")
	epoch := fs.Duration("epoch", time.Hour, "soak epoch duration (real time)")
	faultInterval := fs.Duration("fault-interval", 0, "soak maximum interval between injected faults (0 = default 15m)")
	ops := fs.Int("ops", 0, "workload operations per seed for -db, or per epoch for -soak (0 = default)")
	dbMode := fs.Bool("db", false, "run the real-Postgres simulator (RunDB)")
	dsn := fs.String("dsn", "", "Postgres server DSN for -db/-soak (default $HS_PG_DSN)")
	minFired := fs.Float64("min-fired", sim.DefaultMinFiredRatio, "minimum fired/planned fault ratio for a green -db/-soak run")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	if *soak {
		dur := *duration
		if dur < 0 {
			_, _ = fmt.Fprintf(stderr, "sim: -duration must be > 0 (got %s)\n", dur)
			return 2
		}
		if dur == 0 {
			if *hours <= 0 {
				_, _ = fmt.Fprintf(stderr, "sim: -hours must be > 0 (got %g)\n", *hours)
				return 2
			}
			dur = time.Duration(*hours * float64(time.Hour))
		}
		if *epoch < 0 {
			_, _ = fmt.Fprintf(stderr, "sim: -epoch must be > 0 (got %s)\n", *epoch)
			return 2
		}
		if *nightInterval < 0 {
			_, _ = fmt.Fprintf(stderr, "sim: -night-interval must be > 0 (got %s)\n", *nightInterval)
			return 2
		}
		if *faultInterval < 0 {
			_, _ = fmt.Fprintf(stderr, "sim: -fault-interval must be > 0 (got %s)\n", *faultInterval)
			return 2
		}
		seedVal := *seed
		if seedVal == 0 {
			seedVal = 1
		}
		res := runSoak(ctx, sim.SoakConfig{
			Seed:          sim.Seed(seedVal),
			Spokes:        *spokes,
			Duration:      dur,
			Epoch:         *epoch,
			NightInterval: *nightInterval,
			FaultInterval: *faultInterval,
			WorkloadOps:   *ops,
			MinFiredRatio: *minFired,
			Out:           stdout,
			DSN:           *dsn,
		})
		if res.Err != nil {
			_, _ = fmt.Fprintf(stdout, "ERROR soak seed=%d: %v\n", seedVal, res.Err)
			return 1
		}
		if len(res.Violations) > 0 {
			return 1
		}
		return 0
	}

	var list []sim.Seed
	if *seed != 0 {
		list = []sim.Seed{sim.Seed(*seed)}
	} else {
		if *seeds < 1 {
			_, _ = fmt.Fprintf(stderr, "sim: -seeds must be >= 1 (got %d)\n", *seeds)
			return 2
		}
		for i := 1; i <= *seeds; i++ {
			list = append(list, sim.Seed(i))
		}
	}

	failed := false
	for _, s := range list {
		var res sim.Result
		if *dbMode {
			res = runDB(ctx, sim.DBConfig{
				Seed:          s,
				Spokes:        *spokes,
				SimDuration:   *duration,
				WorkloadOps:   *ops,
				MinFiredRatio: *minFired,
				Out:           stdout,
				DSN:           *dsn,
			})
		} else {
			res = runSim(ctx, sim.Config{
				Seed:        s,
				Spokes:      *spokes,
				SimDuration: *duration,
				Out:         stdout,
			})
		}
		if res.Err == nil && len(res.Violations) == 0 {
			continue
		}
		failed = true
		if res.Err != nil {
			_, _ = fmt.Fprintf(stdout, "ERROR seed=%d: %v\n", s, res.Err)
		}
		if *dbMode {
			_, _ = fmt.Fprintf(stdout, "make sim-db SEEDS=1 SEED=%d\n", s)
		} else {
			_, _ = fmt.Fprintf(stdout, "make sim SEEDS=1 SEED=%d\n", s)
		}
	}
	if failed {
		return 1
	}
	return 0
}
