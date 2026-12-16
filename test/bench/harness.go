// Package bench holds the pure helpers shared by the M4 benchmark harness in
// test/bench and its results renderer.
package bench

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Result is one row of docs/benchmarks/RESULTS.md.
type Result struct {
	Threshold string `json:"threshold"`
	Measured  string `json:"measured"`
	Verdict   string `json:"verdict"`
	Size      string `json:"size"`
	Settings  string `json:"settings"`
	Date      string `json:"date"`
}

// Verdict values used in Result.Verdict.
const (
	VerdictPass   = "PASS"
	VerdictMiss   = "MISS"
	VerdictNotRun = "NOT RUN"
)

// ParseCount parses a positive or zero integer count with optional underscores
// and a single k/K (thousand) or m/M (million) suffix.
func ParseCount(s string) (int64, error) {
	raw := strings.TrimSpace(s)
	if raw == "" {
		return 0, errors.New("bench: empty count")
	}
	mult := int64(1)
	last := raw[len(raw)-1]
	switch last {
	case 'k', 'K':
		mult = 1_000
		raw = raw[:len(raw)-1]
	case 'm', 'M':
		mult = 1_000_000
		raw = raw[:len(raw)-1]
	}
	raw = strings.ReplaceAll(raw, "_", "")
	if raw == "" {
		return 0, fmt.Errorf("bench: invalid count %q", s)
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, fmt.Errorf("bench: invalid count %q", s)
		}
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("bench: parse count %q: %w", s, err)
	}
	if n > math.MaxInt64/mult {
		return 0, fmt.Errorf("bench: count %q overflows", s)
	}
	return n * mult, nil
}

// Percentile returns the nearest-rank pct percentile of ds. It does not mutate
// ds. An empty slice returns 0.
func Percentile(ds []time.Duration, pct float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	sorted := make([]time.Duration, len(ds))
	copy(sorted, ds)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	if pct <= 0 {
		return sorted[0]
	}
	if pct >= 100 {
		return sorted[len(sorted)-1]
	}
	rank := int(math.Ceil(pct / 100 * float64(len(sorted))))
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

// LoadAvg is the 1, 5 and 15 minute load average text from /proc/loadavg.
type LoadAvg struct {
	One     string
	Five    string
	Fifteen string
}

// ParseLoadAvg parses the first three fields of a /proc/loadavg line.
func ParseLoadAvg(s string) (LoadAvg, error) {
	fields := strings.Fields(s)
	if len(fields) < 3 {
		return LoadAvg{}, fmt.Errorf("bench: loadavg %q has %d fields, want at least 3", s, len(fields))
	}
	return LoadAvg{One: fields[0], Five: fields[1], Fifteen: fields[2]}, nil
}

// MachineInfo returns a short description of the host CPU count and load
// average for benchmark logs.
func MachineInfo() string {
	var load string
	if b, err := os.ReadFile("/proc/loadavg"); err == nil {
		if avg, perr := ParseLoadAvg(string(b)); perr == nil {
			load = avg.One + " " + avg.Five + " " + avg.Fifteen
		} else {
			load = "unreadable"
		}
	} else {
		load = "unavailable"
	}
	return fmt.Sprintf("cpus=%d gomaxprocs=%d load=%s go=%s",
		runtime.NumCPU(), runtime.GOMAXPROCS(0), load, runtime.Version())
}

// RenderResultsTable renders results as the markdown table used in
// docs/benchmarks/RESULTS.md. Pipes are escaped and newlines become <br>.
func RenderResultsTable(results []Result) string {
	var b strings.Builder
	b.WriteString("| Threshold | Measured | Verdict | Size | Settings | Date |\n")
	b.WriteString("| --- | --- | --- | --- | --- | --- |\n")
	for _, r := range results {
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s |\n",
			markdownCell(r.Threshold), markdownCell(r.Measured), markdownCell(r.Verdict),
			markdownCell(r.Size), markdownCell(r.Settings), markdownCell(r.Date))
	}
	return b.String()
}

func markdownCell(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "-"
	}
	s = strings.ReplaceAll(s, "|", `\|`)
	s = strings.ReplaceAll(s, "\r\n", "<br>")
	s = strings.ReplaceAll(s, "\n", "<br>")
	return s
}

// AppendResult appends one JSON line to path. The caller owns locking when it
// writes concurrently.
func AppendResult(path string, r Result) error {
	if path == "" {
		return nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600) // #nosec G304 -- operator-provided results path
	if err != nil {
		return fmt.Errorf("bench: open results %s: %w", path, err)
	}
	line, err := json.Marshal(r)
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("bench: marshal result: %w", err)
	}
	if _, err := f.Write(append(line, '\n')); err != nil {
		_ = f.Close()
		return fmt.Errorf("bench: write result %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("bench: close results %s: %w", path, err)
	}
	return nil
}

// ReadResults reads newline-delimited JSON results written by AppendResult.
func ReadResults(path string) ([]Result, error) {
	f, err := os.Open(path) // #nosec G304 -- operator-provided results path
	if err != nil {
		return nil, fmt.Errorf("bench: open results %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	var out []Result
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var r Result
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			return nil, fmt.Errorf("bench: decode result line %q: %w", line, err)
		}
		out = append(out, r)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("bench: read results %s: %w", path, err)
	}
	return out, nil
}
