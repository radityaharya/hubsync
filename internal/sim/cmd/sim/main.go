package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"

	"hubsync/internal/sim"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

type simRunner func(context.Context, sim.Config) sim.Result

type simDBRunner func(context.Context, sim.DBConfig) sim.Result

func run(args []string, stdout, stderr io.Writer) int {
	return runWithBoth(context.Background(), args, stdout, stderr, sim.Run, sim.RunDB)
}

func runWith(ctx context.Context, args []string, stdout, stderr io.Writer, runSim simRunner) int {
	return runWithBoth(ctx, args, stdout, stderr, runSim, sim.RunDB)
}

func runWithBoth(ctx context.Context, args []string, stdout, stderr io.Writer, runSim simRunner, runDB simDBRunner) int {
	fs := flag.NewFlagSet("sim", flag.ContinueOnError)
	fs.SetOutput(stderr)
	seeds := fs.Int("seeds", 20, "run seeds 1..N unless -seed is set")
	seed := fs.Uint64("seed", 0, "run exactly this seed (0 = unset)")
	soak := fs.Bool("soak", false, "run the soak driver")
	hours := fs.Int("hours", 72, "soak duration in hours")
	spokes := fs.Int("spokes", 0, "spoke count override (0 = derived from seed)")
	duration := fs.Duration("duration", 0, "simulated duration override")
	ops := fs.Int("ops", 0, "workload operations per seed for -db (0 = default 20)")
	dbMode := fs.Bool("db", false, "run the real-Postgres simulator (RunDB)")
	dsn := fs.String("dsn", "", "Postgres server DSN for -db (default $HS_PG_DSN)")
	minFired := fs.Float64("min-fired", sim.DefaultMinFiredRatio, "minimum fired/planned fault ratio for a green -db seed")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	_ = hours

	if *soak {
		_, _ = fmt.Fprintln(stdout, "soak: not implemented until M4")
		return 2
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
