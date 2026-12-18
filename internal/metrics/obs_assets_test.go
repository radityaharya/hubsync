package metrics_test

import (
	"encoding/json"
	"os"
	osexec "os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

type ruleDoc struct {
	Groups []struct {
		Name  string `yaml:"name"`
		Rules []struct {
			Alert       string            `yaml:"alert"`
			Record      string            `yaml:"record"`
			Expr        string            `yaml:"expr"`
			For         string            `yaml:"for"`
			Labels      map[string]string `yaml:"labels"`
			Annotations map[string]string `yaml:"annotations"`
		} `yaml:"rules"`
	} `yaml:"groups"`
}

type alertRule struct {
	name      string
	expr      string
	severity  string
	annotated bool
}

func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found above test file")
		}
		dir = parent
	}
}

func loadRuleFiles(t *testing.T) []string {
	t.Helper()
	root := filepath.Join(repoRoot(t), "deploy", "observability")
	var files []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		ext := strings.ToLower(filepath.Ext(path))
		if ext != ".yml" && ext != ".yaml" {
			return nil
		}
		raw, err := os.ReadFile(path) //nolint:gosec // test reads trusted repo files under deploy/observability
		if err != nil {
			return err
		}
		var doc ruleDoc
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		if len(doc.Groups) == 0 {
			return nil
		}
		files = append(files, path)
		return nil
	})
	if err != nil {
		t.Fatalf("walk deploy/observability: %v", err)
	}
	sort.Strings(files)
	if len(files) == 0 {
		t.Fatal("no Prometheus rule files found under deploy/observability")
	}
	return files
}

func parseRules(t *testing.T) (rules []alertRule, exprs []string, recordings int) {
	t.Helper()
	for _, path := range loadRuleFiles(t) {
		raw, err := os.ReadFile(path) //nolint:gosec // test reads trusted repo files under deploy/observability
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		var doc ruleDoc
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		for _, g := range doc.Groups {
			for _, r := range g.Rules {
				if strings.TrimSpace(r.Expr) == "" {
					t.Errorf("%s group %q has a rule without expr", path, g.Name)
				}
				exprs = append(exprs, r.Expr)
				switch {
				case r.Alert != "":
					rules = append(rules, alertRule{
						name:      r.Alert,
						expr:      r.Expr,
						severity:  r.Labels["severity"],
						annotated: len(r.Annotations) > 0,
					})
				case r.Record != "":
					recordings++
				default:
					t.Errorf("%s group %q has a rule with neither alert nor record", path, g.Name)
				}
			}
		}
	}
	if len(rules) == 0 {
		t.Fatal("no alert rules found")
	}
	return rules, exprs, recordings
}

func loadDashboardExprs(t *testing.T) []string {
	t.Helper()
	dir := filepath.Join(repoRoot(t), "deploy", "observability", "grafana", "dashboards")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dashboards dir: %v", err)
	}
	var exprs []string
	var walk func(v any)
	walk = func(v any) {
		switch x := v.(type) {
		case map[string]any:
			for k, val := range x {
				if k == "expr" {
					if s, ok := val.(string); ok {
						exprs = append(exprs, s)
					}
				}
				walk(val)
			}
		case []any:
			for _, val := range x {
				walk(val)
			}
		}
	}
	dashboards := 0
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		dashboards++
		raw, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("read dashboard %s: %v", e.Name(), err)
		}
		var doc any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("parse dashboard %s: %v", e.Name(), err)
		}
		walk(doc)
	}
	if dashboards == 0 {
		t.Fatal("no Grafana dashboard JSON files found")
	}
	return exprs
}

var (
	templateVarRE = regexp.MustCompile(`\$\{[^}]*\}|\$[A-Za-z_][A-Za-z0-9_]*`)
	groupingRE    = regexp.MustCompile(`(?i)\b(by|without|on|ignoring|group_left|group_right)\s*\([^)]*\)`)
)

var promqlNonMetrics = map[string]bool{
	"and": true, "or": true, "unless": true, "bool": true, "on": true,
	"ignoring": true, "group_left": true, "group_right": true, "by": true,
	"without": true, "offset": true, "atan2": true,
	"abs": true, "absent": true, "absent_over_time": true, "acos": true,
	"acosh": true, "asin": true, "asinh": true, "atan": true, "atanh": true,
	"avg": true, "avg_over_time": true, "bottomk": true, "ceil": true,
	"changes": true, "clamp": true, "clamp_max": true, "clamp_min": true,
	"cos": true, "cosh": true, "count": true, "count_over_time": true,
	"count_values": true, "day_of_month": true, "day_of_week": true,
	"day_of_year": true, "days_in_month": true, "deg": true, "delta": true,
	"deriv": true, "exp": true, "floor": true, "histogram_avg": true,
	"histogram_count": true, "histogram_fraction": true,
	"histogram_quantile": true, "histogram_stddev": true,
	"histogram_stdvar": true, "histogram_sum": true, "holt_winters": true,
	"hour": true, "idelta": true, "increase": true, "info": true,
	"irate": true, "label_join": true, "label_replace": true,
	"last_over_time": true, "limit_ratio": true, "limitk": true, "ln": true,
	"log10": true, "log2": true, "mad_over_time": true, "max": true,
	"max_over_time": true, "min": true, "min_over_time": true, "minute": true,
	"month": true, "pi": true, "predict_linear": true,
	"present_over_time": true, "quantile": true, "quantile_over_time": true,
	"rad": true, "rate": true, "resets": true, "round": true, "scalar": true,
	"sgn": true, "sin": true, "sinh": true, "sort": true,
	"sort_by_label": true, "sort_by_label_desc": true, "sort_desc": true,
	"sqrt": true, "stddev": true, "stddev_over_time": true,
	"stdvar": true, "stdvar_over_time": true, "sum": true,
	"sum_over_time": true, "tan": true, "tanh": true, "time": true,
	"timestamp": true, "topk": true, "vector": true, "year": true,
}

func isIdentStart(c byte) bool {
	return c == '_' || c == ':' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isIdentChar(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}

func stripQuotedAndTemplate(s string) string {
	b := []byte(s)
	for i := 0; i < len(b); {
		q := b[i]
		if q != '"' && q != '\'' && q != '`' {
			i++
			continue
		}
		j := i + 1
		for j < len(b) && b[j] != q {
			if q != '`' && b[j] == '\\' && j+1 < len(b) {
				j++
			}
			j++
		}
		end := j
		if end >= len(b) {
			end = len(b) - 1
		}
		for k := i; k <= end; k++ {
			b[k] = ' '
		}
		i = end + 1
	}
	return templateVarRE.ReplaceAllString(string(b), " ")
}

func stripBraces(s string) string {
	b := []byte(s)
	depth := 0
	for i := range b {
		switch b[i] {
		case '{':
			depth++
			b[i] = ' '
		case '}':
			if depth > 0 {
				depth--
			}
			b[i] = ' '
		default:
			if depth > 0 {
				b[i] = ' '
			}
		}
	}
	return string(b)
}

func extractMetricNames(expr string) []string {
	s := stripQuotedAndTemplate(expr)
	s = stripBraces(s)
	s = groupingRE.ReplaceAllString(s, " ")
	seen := map[string]bool{}
	for i := 0; i < len(s); {
		if !isIdentStart(s[i]) || (i > 0 && isIdentChar(s[i-1])) {
			i++
			continue
		}
		j := i + 1
		for j < len(s) && isIdentChar(s[j]) {
			j++
		}
		tok := s[i:j]
		i = j
		if promqlNonMetrics[tok] {
			continue
		}
		seen[tok] = true
	}
	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// metricExists resolves a PromQL sample name against the registered families,
// allowing histogram suffixes _bucket, _sum and _count.
// externalMetrics are exported by sibling domain branches in the same release
// and referenced intentionally by alerts/rules before those branches merge.
// They must still be documented in docs/runbooks/alerts.md.
var externalMetrics = map[string]bool{
	"hubsync_rows_rejected_total":     true, // domain B (ownership)
	"hubsync_db_pool_saturated_total": true, // domain E (hub resilience)
	"hubsync_db_pool_in_use":          true, // domain E (hub resilience)
	"hubsync_db_pool_limit":           true, // domain E (hub resilience)
}

func metricExists(name string, registered map[string]descriptor) bool {
	if _, ok := registered[name]; ok {
		return true
	}
	if externalMetrics[name] {
		return true
	}
	for _, suffix := range []string{"_bucket", "_sum", "_count"} {
		if strings.HasSuffix(name, suffix) {
			if _, ok := registered[strings.TrimSuffix(name, suffix)]; ok {
				return true
			}
		}
	}
	return false
}

func TestObs_RulesAndDashboardsUseRegisteredMetrics(t *testing.T) {
	registered := registeredMetrics(t)
	_, exprs, recordings := parseRules(t)
	if recordings == 0 {
		t.Error("no recording rules found; expected deploy/observability rules to include recording rules")
	}
	exprs = append(exprs, loadDashboardExprs(t)...)
	if len(exprs) == 0 {
		t.Fatal("no expressions found in rules or dashboards")
	}
	for _, expr := range exprs {
		names := extractMetricNames(expr)
		if len(names) == 0 {
			t.Errorf("expression %q references no metrics", expr)
		}
		for _, name := range names {
			if !metricExists(name, registered) {
				t.Errorf("expression %q references unknown metric %s", expr, name)
			}
		}
	}
}

var (
	runbookSectionRE = regexp.MustCompile(`(?m)^###\s+(Hubsync[A-Za-z0-9]+)\s*$`)
	runbookFieldRE   = func(field string) *regexp.Regexp {
		return regexp.MustCompile(`(?s)\*\*` + regexp.QuoteMeta(field) + `:\*\*(.*?)(?:\n\*\*|\n###|\n##|\z)`)
	}
)

func TestObs_AlertsDocumentedInRunbook(t *testing.T) {
	rules, _, _ := parseRules(t)
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "docs", "runbooks", "alerts.md"))
	if err != nil {
		t.Fatalf("read alerts runbook: %v", err)
	}
	doc := string(raw)

	headings := runbookSectionRE.FindAllStringSubmatchIndex(doc, -1)
	sections := map[string]string{}
	for i, h := range headings {
		name := doc[h[2]:h[3]]
		start := h[1]
		end := len(doc)
		if i+1 < len(headings) {
			end = headings[i+1][0]
		}
		sections[name] = doc[start:end]
	}

	ruleNames := map[string]alertRule{}
	for _, r := range rules {
		if r.name == "" {
			t.Errorf("alert rule with empty name")
			continue
		}
		if _, dup := ruleNames[r.name]; dup {
			t.Errorf("duplicate alert rule %s", r.name)
		}
		ruleNames[r.name] = r
		if strings.TrimSpace(r.severity) == "" {
			t.Errorf("alert rule %s has no severity label", r.name)
		}
		if !r.annotated {
			t.Errorf("alert rule %s has no annotations", r.name)
		}
		if _, ok := sections[r.name]; !ok {
			t.Errorf("alert %s has no ### %s section in docs/runbooks/alerts.md", r.name, r.name)
		}
	}
	for name := range sections {
		if _, ok := ruleNames[name]; !ok {
			t.Errorf("runbook section %s has no matching alert rule", name)
		}
	}

	for name, rule := range ruleNames {
		body, ok := sections[name]
		if !ok {
			continue
		}
		sev := runbookFieldRE("Severity").FindStringSubmatch(body)
		if len(sev) != 2 || strings.TrimSpace(sev[1]) == "" {
			t.Errorf("alert %s runbook missing **Severity:**", name)
		} else if !strings.EqualFold(strings.TrimSpace(sev[1]), rule.severity) {
			t.Errorf("alert %s severity runbook=%q rule=%q", name, strings.TrimSpace(sev[1]), rule.severity)
		}
		for _, field := range []string{"Meaning", "First check", "Fix"} {
			m := runbookFieldRE(field).FindStringSubmatch(body)
			if len(m) != 2 || strings.TrimSpace(m[1]) == "" {
				t.Errorf("alert %s runbook missing non-empty **%s:**", name, field)
			}
		}
	}
}

type promtoolTestDoc struct {
	Tests []struct {
		AlertRuleTests []struct {
			Alertname string `yaml:"alertname"`
		} `yaml:"alert_rule_test"`
	} `yaml:"tests"`
}

func TestObs_PromtoolTestFileCoversEveryAlert(t *testing.T) {
	rules, _, _ := parseRules(t)
	testPath := filepath.Join(repoRoot(t), "deploy", "observability", "rules", "hubsync.rules.test.yml")
	raw, err := os.ReadFile(testPath)
	if err != nil {
		t.Fatalf("read promtool rule tests: %v", err)
	}
	var doc promtoolTestDoc
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse %s: %v", testPath, err)
	}
	covered := map[string]bool{}
	for _, tc := range doc.Tests {
		if len(tc.AlertRuleTests) == 0 {
			t.Errorf("promtool test has no alert_rule_test")
		}
		for _, ar := range tc.AlertRuleTests {
			covered[ar.Alertname] = true
		}
	}
	for _, r := range rules {
		if !covered[r.name] {
			t.Errorf("promtool rule test file has no alert_rule_test for %s", r.name)
		}
	}
}

func TestObs_PromtoolRuleTests(t *testing.T) {
	promtool, err := osexec.LookPath("promtool")
	if err != nil {
		t.Skip("promtool not installed; promtool rule unit tests not run")
	}
	root := repoRoot(t)
	rulesPath := filepath.Join(root, "deploy", "observability", "rules", "hubsync.rules.yml")
	if out, err := osexec.Command(promtool, "check", "rules", rulesPath).CombinedOutput(); err != nil { //nolint:gosec // promtool resolved via LookPath; fixed repo path
		t.Fatalf("promtool check rules: %v\n%s", err, out)
	}
	testPath := filepath.Join(root, "deploy", "observability", "rules", "hubsync.rules.test.yml")
	if out, err := osexec.Command(promtool, "test", "rules", testPath).CombinedOutput(); err != nil { //nolint:gosec // promtool resolved via LookPath; fixed repo path
		t.Fatalf("promtool test rules: %v\n%s", err, out)
	}
}
