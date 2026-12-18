package metrics_test

import (
	"context"
	"log/slog"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"hubsync/internal/agent"
	"hubsync/internal/apply"
	"hubsync/internal/hub"
)

// metricSpec is the expected catalogue entry for one hubsync_* metric.
type metricSpec struct {
	name   string
	typ    string
	labels []string
}

// registeredMetricSpecs lists every hubsync_* metric the code registers,
// across hub, agent and apply collectors, with its type and allowed labels.
// Descriptor names, help strings and labels are read live from fresh
// registries in TestObs_MetricsCatalog; this table carries the expected type
// (Prometheus descriptors do not include the metric type).
var registeredMetricSpecs = []metricSpec{
	{name: "hubsync_outbox_rows", typ: "gauge", labels: []string{"channel"}},
	{name: "hubsync_outbox_partitions", typ: "gauge"},
	{name: "hubsync_default_partition_rows", typ: "gauge"},
	{name: "hubsync_peer_lag_seconds", typ: "gauge", labels: []string{"channel", "peer"}},
	{name: "hubsync_peer_backlog_rows", typ: "gauge", labels: []string{"channel", "peer"}},
	{name: "hubsync_peer_reported_lag_seconds", typ: "gauge", labels: []string{"channel", "peer"}},
	{name: "hubsync_peer_last_seen_timestamp", typ: "gauge", labels: []string{"peer"}},
	{name: "hubsync_commit_ticket_waiters", typ: "gauge"},
	{name: "hubsync_node_blocked", typ: "gauge", labels: []string{"peer"}},
	{name: "hubsync_push_error", typ: "gauge", labels: []string{"peer"}},
	{name: "hubsync_clock_skew_seconds", typ: "gauge", labels: []string{"peer"}},
	{name: "hubsync_push_batches_total", typ: "counter", labels: []string{"channel", "result"}},
	{name: "hubsync_push_duration_seconds", typ: "histogram", labels: []string{"channel"}},
	{name: "hubsync_pull_batches_total", typ: "counter", labels: []string{"channel", "result"}},
	{name: "hubsync_admission_total", typ: "counter", labels: []string{"channel", "result"}},
	{name: "hubsync_apply_workers_in_use", typ: "gauge", labels: []string{"channel"}},
	{name: "hubsync_apply_path_total", typ: "counter", labels: []string{"path"}},
	{name: "hubsync_batches_total", typ: "counter", labels: []string{"channel", "direction", "result"}},
	{name: "hubsync_rows_applied_total", typ: "counter", labels: []string{"channel", "path", "table"}},
	{name: "hubsync_rows_skipped_total", typ: "counter", labels: []string{"channel", "reason", "table"}},
	{name: "hubsync_rows_rejected_total", typ: "counter", labels: []string{"channel", "reason"}},
	{name: "hubsync_apply_duration_seconds", typ: "histogram", labels: []string{"channel"}},
	{name: "hubsync_conflicts_total", typ: "counter", labels: []string{"decision", "table"}},
	{name: "hubsync_lww_future_rejected_total", typ: "counter", labels: []string{"table"}},
	{name: "hubsync_relay_rows_total", typ: "counter", labels: []string{"channel", "table"}},
	{name: "hubsync_dead_letter_txns_total", typ: "counter", labels: []string{"channel"}},
	{name: "hubsync_push_rows_total", typ: "counter", labels: []string{"channel"}},
	{name: "hubsync_load_rows_total", typ: "counter", labels: []string{"table"}},
	{name: "hubsync_load_seconds", typ: "histogram"},
	{name: "hubsync_capture_drift", typ: "gauge", labels: []string{"table"}},
	{name: "hubsync_stream_aborted_total", typ: "counter", labels: []string{"direction", "reason"}},
	{name: "hubsync_db_pool_in_use", typ: "gauge", labels: []string{"class"}},
	{name: "hubsync_db_pool_limit", typ: "gauge", labels: []string{"class"}},
	{name: "hubsync_db_pool_saturated_total", typ: "counter", labels: []string{"class"}},
}

// allowedLabelNames is the complete set of label names any hubsync_* metric
// may carry. Every one of them is bounded: channels, peers (nodes), synced
// tables, enum-like paths/results/decisions. Identifiers such as batch ids,
// row ids, commit numbers or error strings must never become labels.
var allowedLabelNames = map[string]bool{
	"channel":   true,
	"peer":      true,
	"table":     true,
	"path":      true,
	"direction": true,
	"result":    true,
	"decision":  true,
	"reason":    true,
	"class":     true,
}

var forbiddenLabelPattern = regexp.MustCompile(`(?i)(^id$|_id$|batch|row|error|message|uuid|commit)`)

type descriptor struct {
	help   string
	labels []string
}

var descFQNameRE = regexp.MustCompile(`fqName: "([^"]+)"`)
var descHelpRE = regexp.MustCompile(`help: "(.*)", constLabels:`)
var descVarLabelsRE = regexp.MustCompile(`variableLabels: \{([^}]*)\}`)

func obsDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(discardWriter{}, nil))
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }

func describeRegistry(t *testing.T, reg *prometheus.Registry) map[string]descriptor {
	t.Helper()
	ch := make(chan *prometheus.Desc, 1024)
	go func() {
		reg.Describe(ch)
		close(ch)
	}()
	out := map[string]descriptor{}
	for d := range ch {
		s := d.String()
		nameMatch := descFQNameRE.FindStringSubmatch(s)
		if len(nameMatch) != 2 || !strings.HasPrefix(nameMatch[1], "hubsync_") {
			continue
		}
		help := ""
		if m := descHelpRE.FindStringSubmatch(s); len(m) == 2 {
			help = m[1]
		}
		var labels []string
		if m := descVarLabelsRE.FindStringSubmatch(s); len(m) == 2 && strings.TrimSpace(m[1]) != "" {
			for _, l := range strings.Split(m[1], ",") {
				l = strings.TrimSpace(l)
				l = strings.TrimPrefix(l, "c(")
				l = strings.TrimSuffix(l, ")")
				if l != "" {
					labels = append(labels, l)
				}
			}
		}
		sort.Strings(labels)
		out[nameMatch[1]] = descriptor{help: help, labels: labels}
	}
	return out
}

// buildRegistries constructs the same fresh registries the hub, agent and
// apply code paths register their metrics into, without touching the database.
func buildRegistries(t *testing.T) map[string]map[string]descriptor {
	t.Helper()
	regs := map[string]*prometheus.Registry{}

	hubReg := prometheus.NewRegistry()
	if _, err := hub.New(hub.Options{
		NodeID:   "hub",
		Pool:     &pgxpool.Pool{},
		Registry: hubReg,
		Logger:   obsDiscardLogger(),
	}); err != nil {
		t.Fatalf("hub.New: %v", err)
	}
	regs["hub"] = hubReg

	agentReg := prometheus.NewRegistry()
	a, err := agent.New(agent.Options{
		NodeID:     "store1",
		HubURL:     "http://127.0.0.1:1",
		HTTPClient: &http.Client{Timeout: time.Millisecond},
		Pool:       &pgxpool.Pool{},
		Registry:   agentReg,
		Logger:     obsDiscardLogger(),
	})
	if err != nil {
		t.Fatalf("agent.New: %v", err)
	}
	// Load registers the load rows/seconds metrics before its first HTTP
	// call; a cancelled context keeps the call from touching the network.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = a.Load(ctx)
	regs["agent"] = agentReg

	applyReg := prometheus.NewRegistry()
	if _, err := apply.New(apply.Options{
		Pool:     &pgxpool.Pool{},
		Registry: applyReg,
		Logger:   obsDiscardLogger(),
	}); err != nil {
		t.Fatalf("apply.New: %v", err)
	}
	regs["apply"] = applyReg

	out := map[string]map[string]descriptor{}
	for name, reg := range regs {
		out[name] = describeRegistry(t, reg)
	}
	return out
}

func registeredMetrics(t *testing.T) map[string]descriptor {
	t.Helper()
	merged := map[string]descriptor{}
	for source, metrics := range buildRegistries(t) {
		for name, d := range metrics {
			if prev, ok := merged[name]; ok {
				if strings.Join(prev.labels, ",") != strings.Join(d.labels, ",") {
					t.Errorf("metric %s has different labels across sources: %v vs %v (%s)",
						name, prev.labels, d.labels, source)
				}
				continue
			}
			merged[name] = d
		}
	}
	return merged
}

func TestObs_MetricsCatalog(t *testing.T) {
	byRegistry := buildRegistries(t)
	actual := registeredMetrics(t)

	specs := make(map[string]metricSpec, len(registeredMetricSpecs))
	for _, spec := range registeredMetricSpecs {
		specs[spec.name] = spec
	}

	for source, metrics := range byRegistry {
		for name, d := range metrics {
			if _, ok := specs[name]; !ok {
				t.Errorf("%s registry exports unexpected hubsync metric %s", source, name)
			}
			if strings.TrimSpace(d.help) == "" {
				t.Errorf("%s registry metric %s has empty help", source, name)
			}
		}
	}

	for _, spec := range registeredMetricSpecs {
		d, ok := actual[spec.name]
		if !ok {
			t.Errorf("registered metric %s missing from fresh registries", spec.name)
			continue
		}
		wantLabels := append([]string(nil), spec.labels...)
		sort.Strings(wantLabels)
		if got := strings.Join(d.labels, ","); got != strings.Join(wantLabels, ",") {
			t.Errorf("%s labels = %q, want %q", spec.name, got, strings.Join(wantLabels, ","))
		}
		if spec.typ != "gauge" && spec.typ != "counter" && spec.typ != "histogram" {
			t.Errorf("%s has unknown type %q", spec.name, spec.typ)
		}
		t.Logf("metric=%s type=%s labels={%s} help=%q",
			spec.name, spec.typ, strings.Join(d.labels, ","), d.help)
	}
}

func TestObs_LabelCardinality(t *testing.T) {
	actual := registeredMetrics(t)
	for _, spec := range registeredMetricSpecs {
		seen := map[string]bool{}
		for _, label := range spec.labels {
			if seen[label] {
				t.Errorf("%s declares duplicate label %q", spec.name, label)
			}
			seen[label] = true
			if !allowedLabelNames[label] {
				t.Errorf("%s label %q is not in the bounded label allowlist", spec.name, label)
			}
			if forbiddenLabelPattern.MatchString(label) {
				t.Errorf("%s label %q looks unbounded (ids, errors and row contents are forbidden)", spec.name, label)
			}
		}
	}
	for name, d := range actual {
		spec, ok := func() (metricSpec, bool) {
			for _, s := range registeredMetricSpecs {
				if s.name == name {
					return s, true
				}
			}
			return metricSpec{}, false
		}()
		if !ok {
			t.Errorf("metric %s not in registeredMetricSpecs", name)
			continue
		}
		wantLabels := append([]string(nil), spec.labels...)
		sort.Strings(wantLabels)
		if got := strings.Join(d.labels, ","); got != strings.Join(wantLabels, ",") {
			t.Errorf("metric %s descriptor labels %q, allowlist %q", name, got, strings.Join(wantLabels, ","))
		}
	}
}

func TestObs_ApplyMetricsExportedByHubAndAgent(t *testing.T) {
	// Regression: hub.New and the agent built their applier without a
	// Registry, so the apply, conflict, relay and dead-letter metrics never
	// reached /metrics in production.
	regs := buildRegistries(t)
	for _, owner := range []string{"hub", "agent"} {
		for _, name := range []string{
			"hubsync_apply_path_total",
			"hubsync_conflicts_total",
			"hubsync_relay_rows_total",
			"hubsync_dead_letter_txns_total",
		} {
			if _, ok := regs[owner][name]; !ok {
				t.Errorf("%s registry is missing %s", owner, name)
			}
		}
	}
}

// TestObs_SpecMetricNamesExported pins spec section 10: the three apply
// metrics the spec names must be exported under their spec names with the
// spec labels, by the apply collectors that the hub and the agent register.
func TestObs_SpecMetricNamesExported(t *testing.T) {
	regs := buildRegistries(t)
	want := map[string][]string{
		"hubsync_batches_total":          {"channel", "direction", "result"},
		"hubsync_rows_applied_total":     {"channel", "path", "table"},
		"hubsync_apply_duration_seconds": {"channel"},
	}
	for _, owner := range []string{"hub", "agent", "apply"} {
		for name, labels := range want {
			d, ok := regs[owner][name]
			if !ok {
				t.Errorf("%s registry does not export spec metric %s", owner, name)
				continue
			}
			if got := strings.Join(d.labels, ","); got != strings.Join(labels, ",") {
				t.Errorf("%s %s labels = %q, want %q", owner, name, got, strings.Join(labels, ","))
			}
		}
	}
}

// TestObs_DeprecatedMetricsMarked keeps the pre-spec names for one release and
// requires their help text to say so.
func TestObs_DeprecatedMetricsMarked(t *testing.T) {
	actual := registeredMetrics(t)
	for _, name := range []string{
		"hubsync_push_batches_total",
		"hubsync_pull_batches_total",
		"hubsync_push_duration_seconds",
		"hubsync_apply_path_total",
	} {
		d, ok := actual[name]
		if !ok {
			t.Errorf("deprecated metric %s no longer exported (it must stay for one release)", name)
			continue
		}
		if !strings.Contains(d.help, "Deprecated") {
			t.Errorf("%s help %q does not say Deprecated", name, d.help)
		}
	}
}
