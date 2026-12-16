package bench

import (
	"strings"
	"testing"
	"time"
)

func TestM4Bench_ParseCount(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		in      string
		want    int64
		wantErr bool
	}{
		{name: "plain", in: "1000", want: 1000},
		{name: "padded", in: " 2500 ", want: 2500},
		{name: "underscores", in: "1_000_000", want: 1000000},
		{name: "kilo lower", in: "2k", want: 2000},
		{name: "kilo upper", in: "2K", want: 2000},
		{name: "mega upper", in: "10M", want: 10000000},
		{name: "mega lower", in: "10m", want: 10000000},
		{name: "zero", in: "0", want: 0},
		{name: "empty", in: "", wantErr: true},
		{name: "negative", in: "-1", wantErr: true},
		{name: "fraction", in: "1.5", wantErr: true},
		{name: "bad suffix", in: "10G", wantErr: true},
		{name: "letters", in: "abc", wantErr: true},
		{name: "suffix no digits", in: "M", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseCount(tc.in)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ParseCount(%q) error = %v, wantErr %v", tc.in, err, tc.wantErr)
			}
			if !tc.wantErr && got != tc.want {
				t.Fatalf("ParseCount(%q) = %d, want %d", tc.in, got, tc.want)
			}
		})
	}
}

func TestM4Bench_Percentile(t *testing.T) {
	t.Parallel()
	seq := make([]time.Duration, 20)
	for i := range seq {
		seq[i] = time.Duration(i+1) * time.Millisecond
	}
	cases := []struct {
		name string
		in   []time.Duration
		pct  float64
		want time.Duration
	}{
		{name: "empty", in: nil, pct: 95, want: 0},
		{name: "single", in: []time.Duration{7 * time.Millisecond}, pct: 95, want: 7 * time.Millisecond},
		{name: "p0", in: seq, pct: 0, want: 1 * time.Millisecond},
		{name: "p50 of 20", in: seq, pct: 50, want: 10 * time.Millisecond},
		{name: "p95 of 20", in: seq, pct: 95, want: 19 * time.Millisecond},
		{name: "p100", in: seq, pct: 100, want: 20 * time.Millisecond},
		{name: "p50 even 4", in: []time.Duration{4 * time.Millisecond, 1 * time.Millisecond, 3 * time.Millisecond, 2 * time.Millisecond}, pct: 50, want: 2 * time.Millisecond},
		{name: "p95 of 3", in: []time.Duration{30 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond}, pct: 95, want: 30 * time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := Percentile(tc.in, tc.pct); got != tc.want {
				t.Fatalf("Percentile(%v, %v) = %v, want %v", tc.in, tc.pct, got, tc.want)
			}
		})
	}
}

func TestM4Bench_ParseLoadAvg(t *testing.T) {
	t.Parallel()
	avg, err := ParseLoadAvg("33.43 28.00 23.30 46/4520 3433626\n")
	if err != nil {
		t.Fatalf("ParseLoadAvg: %v", err)
	}
	if avg.One != "33.43" || avg.Five != "28.00" || avg.Fifteen != "23.30" {
		t.Fatalf("ParseLoadAvg = %+v, want 33.43/28.00/23.30", avg)
	}
	if _, err := ParseLoadAvg("1.0 2.0"); err == nil {
		t.Fatal("ParseLoadAvg short input: want error, got nil")
	}
}

func TestM4Bench_RenderResultsTable(t *testing.T) {
	t.Parallel()
	results := []Result{
		{
			Threshold: "Batch cut + stream: 20,000 rows under 1 s",
			Measured:  "p50 120 ms, p95 260 ms",
			Verdict:   "PASS",
			Size:      "outbox_rows=10000000",
			Settings:  "shared_buffers=256MB; load=33/28/23",
			Date:      "2026-12-16",
		},
		{
			Threshold: "Row capture: under 15% extra",
			Measured:  "ratio 2.4x | +140%\n(3 reps)",
			Verdict:   "MISS",
			Size:      "N=100000",
			Settings:  "sync=off",
			Date:      "2026-12-16",
		},
		{
			Threshold: "Hub apply",
			Measured:  "",
			Verdict:   "NOT RUN",
			Size:      "-",
			Settings:  "-",
			Date:      "2026-12-16",
		},
	}
	got := RenderResultsTable(results)
	lines := strings.Split(strings.TrimRight(got, "\n"), "\n")
	if len(lines) != 2+len(results) {
		t.Fatalf("RenderResultsTable returned %d lines, want %d:\n%s", len(lines), 2+len(results), got)
	}
	if lines[0] != "| Threshold | Measured | Verdict | Size | Settings | Date |" {
		t.Fatalf("header = %q", lines[0])
	}
	if lines[1] != "| --- | --- | --- | --- | --- | --- |" {
		t.Fatalf("separator = %q", lines[1])
	}
	if lines[2] != "| Batch cut + stream: 20,000 rows under 1 s | p50 120 ms, p95 260 ms | PASS | outbox_rows=10000000 | shared_buffers=256MB; load=33/28/23 | 2026-12-16 |" {
		t.Fatalf("row 1 = %q", lines[2])
	}
	if !strings.Contains(lines[3], `ratio 2.4x \| +140%<br>(3 reps)`) {
		t.Fatalf("row 2 pipe/newline escaping = %q", lines[3])
	}
	if lines[4] != "| Hub apply | - | NOT RUN | - | - | 2026-12-16 |" {
		t.Fatalf("row 3 empty measured = %q", lines[4])
	}
}
