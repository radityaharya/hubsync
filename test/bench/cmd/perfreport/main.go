// Command perfreport tracks the performance guardrails between CI runs.
//
// It reads the "PERF name=... value=... unit=... better=lower|higher
// gate=true|false" lines that the bench-tagged tests log (go test -v output),
// compares each metric with the median of its recent history on main, writes a
// Markdown report, and can emit the run as one JSON line to append to the
// history. A gated metric that is worse than its baseline by more than
// -threshold percent is a regression, and perfreport exits 1.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Metric is one measurement from a run.
type Metric struct {
	Value  float64 `json:"value"`
	Unit   string  `json:"unit"`
	Better string  `json:"better"` // "lower" or "higher"
	Gate   bool    `json:"gate"`
}

// Record is one run in the history file (one JSON object per line).
type Record struct {
	SHA     string            `json:"sha"`
	Ref     string            `json:"ref"`
	RunURL  string            `json:"run_url,omitempty"`
	Time    time.Time         `json:"time"`
	Metrics map[string]Metric `json:"metrics"`
}

// Status of a metric against its baseline.
type Status int

const (
	StatusNew Status = iota // too little history to judge
	StatusOK
	StatusImproved
	StatusRegressed // gated and beyond the threshold: fails CI
	StatusWorse     // informational metric beyond the threshold
	StatusMissing   // in history, not in this run
)

// Row is the comparison of one metric.
type Row struct {
	Name     string
	Current  Metric
	Has      bool
	Baseline float64
	Points   int
	DeltaPct float64 // signed; positive means worse
	History  []float64
	Status   Status
}

// ParsePerfLines extracts metrics from go test -v output. A later line for
// the same name replaces an earlier one.
func ParsePerfLines(r io.Reader) (map[string]Metric, error) {
	out := map[string]Metric{}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Text()
		i := strings.Index(line, "PERF name=")
		if i < 0 {
			continue
		}
		fields := map[string]string{}
		for _, f := range strings.Fields(line[i+len("PERF "):]) {
			k, v, ok := strings.Cut(f, "=")
			if ok {
				fields[k] = v
			}
		}
		name := fields["name"]
		v, err := strconv.ParseFloat(fields["value"], 64)
		if name == "" || err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, fmt.Errorf("malformed PERF line: %q", strings.TrimSpace(line))
		}
		better := fields["better"]
		if better != "lower" && better != "higher" {
			return nil, fmt.Errorf("PERF %s: better=%q, want lower or higher", name, better)
		}
		out[name] = Metric{Value: v, Unit: fields["unit"], Better: better, Gate: fields["gate"] == "true"}
	}
	return out, sc.Err()
}

// ReadHistory reads a JSON-lines history file. A missing file is empty.
func ReadHistory(path string) ([]Record, error) {
	f, err := os.Open(path) // #nosec G304 -- CI-provided path
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var recs []Record
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var r Record
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			return nil, fmt.Errorf("%s line %d: %w", path, n, err)
		}
		recs = append(recs, r)
	}
	return recs, sc.Err()
}

func median(xs []float64) float64 {
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	n := len(s)
	if n == 0 {
		return math.NaN()
	}
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

// Compare judges current against the last window runs of history (oldest
// first). A metric needs minPoints history values before it is judged.
func Compare(current map[string]Metric, history []Record, window, minPoints int, thresholdPct float64) []Row {
	names := map[string]Metric{}
	for _, r := range history {
		for n, m := range r.Metrics {
			names[n] = m
		}
	}
	for n, m := range current {
		names[n] = m
	}
	var rows []Row
	for name, meta := range names {
		var hist []float64
		for _, r := range history {
			if m, ok := r.Metrics[name]; ok {
				hist = append(hist, m.Value)
			}
		}
		recent := hist
		if len(recent) > window {
			recent = recent[len(recent)-window:]
		}
		cur, has := current[name]
		row := Row{Name: name, Current: cur, Has: has, Points: len(recent), History: hist}
		if !has {
			row.Current = meta
			row.Current.Value = math.NaN()
			row.Status = StatusMissing
			rows = append(rows, row)
			continue
		}
		if len(recent) < minPoints {
			row.Status = StatusNew
			rows = append(rows, row)
			continue
		}
		row.Baseline = median(recent)
		if row.Baseline != 0 {
			d := (cur.Value - row.Baseline) / math.Abs(row.Baseline) * 100
			if cur.Better == "higher" {
				d = -d
			}
			row.DeltaPct = d
		}
		switch {
		case row.DeltaPct > thresholdPct && cur.Gate:
			row.Status = StatusRegressed
		case row.DeltaPct > thresholdPct:
			row.Status = StatusWorse
		case row.DeltaPct < -thresholdPct:
			row.Status = StatusImproved
		default:
			row.Status = StatusOK
		}
		rows = append(rows, row)
	}
	// Gated first, then by name.
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Current.Gate != rows[j].Current.Gate {
			return rows[i].Current.Gate
		}
		return rows[i].Name < rows[j].Name
	})
	return rows
}

var sparkBlocks = []rune("▁▂▃▄▅▆▇█")

// Sparkline draws values scaled between their min and max.
func Sparkline(xs []float64) string {
	var vals []float64
	for _, x := range xs {
		if !math.IsNaN(x) {
			vals = append(vals, x)
		}
	}
	if len(vals) == 0 {
		return ""
	}
	lo, hi := vals[0], vals[0]
	for _, v := range vals {
		lo, hi = math.Min(lo, v), math.Max(hi, v)
	}
	var b strings.Builder
	for _, x := range xs {
		if math.IsNaN(x) {
			b.WriteRune(' ')
			continue
		}
		i := len(sparkBlocks) / 2
		if hi > lo {
			i = int(math.Round((x - lo) / (hi - lo) * float64(len(sparkBlocks)-1)))
		}
		b.WriteRune(sparkBlocks[i])
	}
	return b.String()
}

func fmtValue(v float64, unit string) string {
	if math.IsNaN(v) {
		return "—"
	}
	var s string
	switch a := math.Abs(v); {
	case a >= 1e6:
		s = fmt.Sprintf("%.2fM", v/1e6)
	case a >= 1e4:
		s = fmt.Sprintf("%.1fk", v/1e3)
	case a >= 100:
		s = fmt.Sprintf("%.0f", v)
	case a >= 10:
		s = fmt.Sprintf("%.1f", v)
	default:
		s = fmt.Sprintf("%.2f", v)
	}
	if unit == "x" {
		return s + "×"
	}
	return s + " " + unit
}

func statusCell(s Status) string {
	switch s {
	case StatusRegressed:
		return "🔴 regressed"
	case StatusWorse:
		return "🟠 slower"
	case StatusImproved:
		return "🟢 improved"
	case StatusOK:
		return "✅ ok"
	case StatusMissing:
		return "⚪ not measured"
	default:
		return "🆕 building baseline"
	}
}

// Options for the report header.
type Options struct {
	SHA, RunURL, BaseRef string
	ThresholdPct         float64
	Window, MinPoints    int
	HistoryRuns          int
}

// Render writes the Markdown report.
func Render(rows []Row, o Options) string {
	var regressed, worse, improved, fresh int
	for _, r := range rows {
		switch r.Status {
		case StatusRegressed:
			regressed++
		case StatusWorse:
			worse++
		case StatusImproved:
			improved++
		case StatusNew:
			fresh++
		}
	}
	var b strings.Builder
	b.WriteString("<!-- hubsync-perfreport -->\n")
	short := o.SHA
	if len(short) > 7 {
		short = short[:7]
	}
	switch {
	case regressed > 0:
		fmt.Fprintf(&b, "## 🔴 Performance: %d gated regression(s)\n\n", regressed)
	case worse > 0:
		fmt.Fprintf(&b, "## 🟠 Performance: guardrails hold, %d informational metric(s) slower\n\n", worse)
	case o.HistoryRuns < o.MinPoints:
		fmt.Fprintf(&b, "## 🆕 Performance: building the baseline (%d of %d %s runs recorded)\n\n", o.HistoryRuns, o.MinPoints, o.BaseRef)
	default:
		b.WriteString("## ✅ Performance: no regressions\n\n")
	}
	fmt.Fprintf(&b, "Commit `%s` compared with the median of the last %d `%s` runs. ", short, o.Window, o.BaseRef)
	fmt.Fprintf(&b, "A **gated** metric that is more than **%.0f%%** worse fails the check; the others are shown for context.", o.ThresholdPct)
	if o.RunURL != "" {
		fmt.Fprintf(&b, " [Run log](%s).", o.RunURL)
	}
	b.WriteString("\n\n")
	if improved > 0 || fresh > 0 {
		fmt.Fprintf(&b, "> %d improved · %d still building history\n\n", improved, fresh)
	}

	b.WriteString("| | Metric | This run | Baseline | Change | Trend (oldest → this run) |\n")
	b.WriteString("|:-:|---|--:|--:|--:|---|\n")
	for _, r := range rows {
		gate := ""
		if r.Current.Gate {
			gate = " 🔒"
		}
		base, change := "—", "—"
		if r.Status != StatusNew && r.Status != StatusMissing {
			base = fmtValue(r.Baseline, r.Current.Unit)
			// The arrow shows the direction the value moved; the status column
			// says whether that is good.
			raw := r.DeltaPct
			if r.Current.Better == "higher" {
				raw = -raw
			}
			arrow := "▲"
			if raw < 0 {
				arrow = "▼"
			}
			change = fmt.Sprintf("%s %+.1f%%", arrow, raw)
			if math.Abs(raw) < 0.05 {
				change = "±0.0%"
			}
			if r.Status == StatusRegressed || r.Status == StatusWorse {
				change = "**" + change + "**"
			}
		}
		trend := r.History
		if len(trend) > 19 {
			trend = trend[len(trend)-19:]
		}
		spark := Sparkline(append(append([]float64(nil), trend...), r.Current.Value))
		if spark != "" {
			spark = "`" + spark + "`"
		}
		better := "lower is better"
		if r.Current.Better == "higher" {
			better = "higher is better"
		}
		fmt.Fprintf(&b, "| %s | `%s`%s<br><sub>%s</sub> | **%s** | %s | %s | %s |\n",
			statusCell(r.Status), r.Name, gate, better,
			fmtValue(r.Current.Value, r.Current.Unit), base, change, spark)
	}
	b.WriteString("\n<sub>🔒 gated · baseline = median of recent pushes to `" + o.BaseRef + "` on the same runner class · ")
	b.WriteString("GitHub-hosted runners are shared, so swings under the threshold are noise.</sub>\n")
	return b.String()
}

func main() {
	in := flag.String("in", "bench-check.out", "go test -v output containing PERF lines")
	historyPath := flag.String("history", "", "JSON-lines history of earlier runs (may be absent)")
	out := flag.String("out", "", "write the Markdown report here (default stdout)")
	recordOut := flag.String("record", "", "write this run as one JSON line here")
	sha := flag.String("sha", "", "commit being measured")
	ref := flag.String("ref", "", "ref being measured")
	runURL := flag.String("run-url", "", "link to the CI run")
	baseRef := flag.String("base-ref", "main", "branch whose runs form the baseline")
	threshold := flag.Float64("threshold", 25, "percent worse than baseline that counts as a regression")
	window := flag.Int("window", 10, "number of recent history runs in the baseline")
	minPoints := flag.Int("min-points", 3, "history runs needed before a metric is judged")
	flag.Parse()

	f, err := os.Open(*in) // #nosec G304 -- CI-provided path
	if err != nil {
		fatal(err)
	}
	cur, err := ParsePerfLines(f)
	_ = f.Close()
	if err != nil {
		fatal(err)
	}
	if len(cur) == 0 {
		fatal(fmt.Errorf("%s has no PERF lines; did the bench tests run?", *in))
	}
	var hist []Record
	if *historyPath != "" {
		if hist, err = ReadHistory(*historyPath); err != nil {
			fatal(err)
		}
	}
	rows := Compare(cur, hist, *window, *minPoints, *threshold)
	report := Render(rows, Options{
		SHA: *sha, RunURL: *runURL, BaseRef: *baseRef, ThresholdPct: *threshold,
		Window: *window, MinPoints: *minPoints, HistoryRuns: len(hist),
	})
	if *out == "" {
		fmt.Print(report)
	} else if err := os.WriteFile(*out, []byte(report), 0o644); err != nil { // #nosec G306 -- CI report
		fatal(err)
	}
	if *recordOut != "" {
		line, err := json.Marshal(Record{SHA: *sha, Ref: *ref, RunURL: *runURL, Time: time.Now().UTC(), Metrics: cur})
		if err != nil {
			fatal(err)
		}
		if err := os.WriteFile(*recordOut, append(line, '\n'), 0o644); err != nil { // #nosec G306 -- CI record
			fatal(err)
		}
	}
	failed := false
	for _, r := range rows {
		if r.Status == StatusRegressed {
			fmt.Fprintf(os.Stderr, "perfreport: %s regressed %.1f%% (%s vs baseline %s)\n",
				r.Name, r.DeltaPct, fmtValue(r.Current.Value, r.Current.Unit), fmtValue(r.Baseline, r.Current.Unit))
			failed = true
		}
	}
	if failed {
		os.Exit(1)
	}
}

func fatal(err error) {
	fmt.Fprintf(os.Stderr, "perfreport: %v\n", err)
	os.Exit(2)
}
