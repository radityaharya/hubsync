// Command benchreport renders the JSONL results written by the test/bench
// benchmarks into docs/benchmarks/RESULTS.md.
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	bench "hubsync/test/bench"
)

func main() {
	in := flag.String("in", "", "JSONL results file")
	out := flag.String("out", "", "markdown output file")
	extra := flag.String("notes", "", "optional extra paragraph included after the intro")
	flag.Parse()
	if *in == "" || *out == "" {
		fmt.Fprintln(os.Stderr, "usage: benchreport -in results.jsonl -out RESULTS.md")
		os.Exit(2)
	}
	results, err := bench.ReadResults(*in)
	if err != nil {
		fmt.Fprintf(os.Stderr, "benchreport: %v\n", err)
		os.Exit(1)
	}
	date := time.Now().UTC().Format("2006-01-02")
	var b strings.Builder
	fmt.Fprintf(&b, "# Hubsync benchmark results\n\n")
	fmt.Fprintf(&b, "Generated %s by `scripts/bench-full.sh` (`HS_BENCH_FULL=1`).\n\n", date)
	b.WriteString("Numbers were measured on a shared, loaded host; they are indicative and not target hardware. ")
	b.WriteString("Each row's Settings column records the host CPUs/load and the PostgreSQL settings in force. ")
	b.WriteString("PASS/MISS compares the measurement with the spec section 12 threshold; ")
	b.WriteString("see `docs/benchmarks/TUNING.md` for PostgreSQL setting deltas and recommendations.\n\n")
	if strings.TrimSpace(*extra) != "" {
		b.WriteString(strings.TrimSpace(*extra))
		b.WriteString("\n\n")
	}
	b.WriteString(bench.RenderResultsTable(results))
	if err := os.WriteFile(*out, []byte(b.String()), 0o644); err != nil { // #nosec G306,G304 -- operator-provided docs path
		fmt.Fprintf(os.Stderr, "benchreport: write %s: %v\n", *out, err)
		os.Exit(1)
	}
	fmt.Printf("benchreport: wrote %s (%d rows)\n", *out, len(results))
}
