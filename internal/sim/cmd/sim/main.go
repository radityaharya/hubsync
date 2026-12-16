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

func run(args []string, stdout, stderr io.Writer) int {
	return runWith(context.Background(), args, stdout, stderr, sim.Run)
}

func runWith(ctx context.Context, args []string, stdout, stderr io.Writer, runSim simRunner) int {
	fs := flag.NewFlagSet("sim", flag.ContinueOnError)
	fs.SetOutput(stderr)
	seeds := fs.Int("seeds", 20, "run seeds 1..N unless -seed is set")
	seed := fs.Uint64("seed", 0, "run exactly this seed (0 = unset)")
	soak := fs.Bool("soak", false, "run the soak driver")
	hours := fs.Int("hours", 72, "soak duration in hours")
	spokes := fs.Int("spokes", 0, "spoke count override (0 = derived from seed)")
	duration := fs.Duration("duration", 0, "simulated duration override")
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
		cfg := sim.Config{
			Seed:        s,
			Spokes:      *spokes,
			SimDuration: *duration,
			Out:         stdout,
		}
		res := runSim(ctx, cfg)
		if res.Err == nil && len(res.Violations) == 0 {
			continue
		}
		failed = true
		if res.Err != nil {
			_, _ = fmt.Fprintf(stdout, "ERROR seed=%d: %v\n", s, res.Err)
		}
		_, _ = fmt.Fprintf(stdout, "make sim SEEDS=1 SEED=%d\n", s)
	}
	if failed {
		return 1
	}
	return 0
}
