//go:build integration

package ops_test

import (
	"context"
	"strings"
	"testing"

	"hubsync/internal/console/dto"
	"hubsync/internal/console/ops"
)

func TestD035_PlanConfigReturnsEligibilityWarnings(t *testing.T) {
	f := newFixture(t, ops.Options{ApplyWorkers: 16})
	ctx := context.Background()
	if _, err := f.pool.Exec(ctx,
		`CREATE UNLOGGED TABLE public.plan_cache (id int PRIMARY KEY)`); err != nil {
		t.Fatalf("create unlogged table: %v", err)
	}
	yaml := `version: 1
channels:
  catalog: {}
tables:
  public.plan_cache:
    channel: catalog
routes:
  - tables: [public.plan_cache]
    flows: [store->hub]
`
	plan, err := f.ops.PlanConfig(ctx, dto.PlanRequest{YAML: yaml})
	if err != nil {
		t.Fatalf("PlanConfig: %v", err)
	}
	if !plan.Valid || plan.Blocked {
		t.Fatalf("plan valid=%v blocked=%v, want valid and not blocked", plan.Valid, plan.Blocked)
	}
	var warnings []dto.PlanCheck
	for _, c := range plan.Checks {
		if c.Code == "table_unlogged" {
			warnings = append(warnings, c)
		}
	}
	if len(warnings) != 1 {
		t.Fatalf("table_unlogged checks = %+v, want one", warnings)
	}
	if warnings[0].Severity != "warning" || warnings[0].Table != "public.plan_cache" ||
		!strings.Contains(warnings[0].Text, "UNLOGGED") || !strings.Contains(warnings[0].Text, "SET LOGGED") {
		t.Errorf("warning check = %+v, want warning with fix hint", warnings[0])
	}
}
