package main

import (
	"strings"
	"testing"
)

func TestParsePerfLines(t *testing.T) {
	in := `=== RUN   TestX
    x_test.go:10: PERF name=a value=1.5 unit=x better=lower gate=true
    x_test.go:11: unrelated line
    y_test.go:3: PERF name=b value=2000 unit=commits/s better=higher gate=false
`
	got, err := ParsePerfLines(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	if a := got["a"]; a.Value != 1.5 || !a.Gate || a.Better != "lower" || a.Unit != "x" {
		t.Errorf("a = %+v", a)
	}
	if b := got["b"]; b.Value != 2000 || b.Gate || b.Better != "higher" {
		t.Errorf("b = %+v", b)
	}
	if _, err := ParsePerfLines(strings.NewReader("PERF name=c value=x unit=x better=lower gate=true")); err == nil {
		t.Error("malformed value accepted")
	}
	if _, err := ParsePerfLines(strings.NewReader("PERF name=c value=1 unit=x better=sideways gate=true")); err == nil {
		t.Error("bad better accepted")
	}
}

func hist(name string, better string, gate bool, vals ...float64) []Record {
	var rs []Record
	for _, v := range vals {
		rs = append(rs, Record{Metrics: map[string]Metric{name: {Value: v, Better: better, Gate: gate}}})
	}
	return rs
}

func TestCompare(t *testing.T) {
	cases := []struct {
		name    string
		better  string
		gate    bool
		history []float64
		current float64
		want    Status
	}{
		{"lower regressed", "lower", true, []float64{10, 10, 10}, 13, StatusRegressed},
		{"lower within threshold", "lower", true, []float64{10, 10, 10}, 12, StatusOK},
		{"lower improved", "lower", true, []float64{10, 10, 10}, 5, StatusImproved},
		{"higher regressed", "higher", true, []float64{100, 100, 100}, 70, StatusRegressed},
		{"higher improved", "higher", true, []float64{100, 100, 100}, 200, StatusImproved},
		{"ungated is only slower", "lower", false, []float64{10, 10, 10}, 20, StatusWorse},
		{"too little history", "lower", true, []float64{10, 10}, 100, StatusNew},
		{"median resists one outlier", "lower", true, []float64{10, 10, 100}, 12, StatusOK},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rows := Compare(map[string]Metric{"m": {Value: c.current, Better: c.better, Gate: c.gate}},
				hist("m", c.better, c.gate, c.history...), 10, 3, 25)
			if len(rows) != 1 || rows[0].Status != c.want {
				t.Fatalf("rows = %+v, want status %d", rows, c.want)
			}
		})
	}
}

func TestCompareWindowAndMissing(t *testing.T) {
	h := hist("m", "lower", true, 100, 100, 100, 10, 10, 10)
	h = append(h, Record{Metrics: map[string]Metric{"gone": {Value: 1, Better: "lower"}}})
	rows := Compare(map[string]Metric{"m": {Value: 11, Better: "lower", Gate: true}}, h, 3, 3, 25)
	byName := map[string]Row{}
	for _, r := range rows {
		byName[r.Name] = r
	}
	if r := byName["m"]; r.Baseline != 10 || r.Status != StatusOK {
		t.Errorf("m = %+v, want baseline 10 from the last 3 runs", r)
	}
	if r := byName["gone"]; r.Status != StatusMissing {
		t.Errorf("gone = %+v, want missing", r)
	}
	if rows[0].Name != "m" {
		t.Errorf("gated metric not listed first: %s", rows[0].Name)
	}
}

func TestRender(t *testing.T) {
	rows := Compare(map[string]Metric{
		"fast": {Value: 13, Unit: "x", Better: "lower", Gate: true},
		"info": {Value: 2000, Unit: "rows/s", Better: "higher"},
	}, append(hist("fast", "lower", true, 10, 10, 10), hist("info", "higher", false, 2000, 2000, 2000)...), 10, 3, 25)
	md := Render(rows, Options{SHA: "abcdef1234", BaseRef: "main", ThresholdPct: 25, Window: 10, MinPoints: 3, HistoryRuns: 6})
	for _, want := range []string{"🔴 Performance: 1 gated regression", "`abcdef1`", "**13.0×**", "**▲ +30.0%**", "2000 rows/s", "🔒"} {
		if !strings.Contains(md, want) {
			t.Errorf("report missing %q:\n%s", want, md)
		}
	}
	if got := Sparkline([]float64{1, 2, 3}); got != "▁▅█" {
		t.Errorf("Sparkline = %q", got)
	}
}
