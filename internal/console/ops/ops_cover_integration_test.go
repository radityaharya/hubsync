//go:build integration

package ops_test

import (
	"context"
	"errors"
	"testing"

	"hubsync/internal/admin"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/ops"
)

func TestPollCover_ApplyConfigProblemMapsPlanErrorsConflict(t *testing.T) {
	f := newFixture(t, ops.Options{ApplyWorkers: 16})
	ctx := context.Background()
	seedConfigTables(t, f.pool)

	missingYAML := `version: 1
channels:
  catalog: {}
tables:
  public.missing_table:
    channel: catalog
routes:
  - tables: [public.missing_table]
    flows: [store->hub]
`
	plan, err := f.ops.PlanConfig(ctx, dto.PlanRequest{YAML: missingYAML})
	if err != nil {
		t.Fatalf("PlanConfig missing table: %v", err)
	}
	if !plan.Valid || !plan.Blocked {
		t.Fatalf("missing table plan = valid=%v blocked=%v, want valid and blocked", plan.Valid, plan.Blocked)
	}
	_, err = f.ops.ApplyConfig(ctx, "alice", dto.PlanRequest{YAML: missingYAML, Confirm: true})
	if !errors.Is(err, dto.ErrConflict) {
		t.Fatalf("ApplyConfig missing table err = %v, want ErrConflict", err)
	}
	if !errors.Is(err, admin.ErrPlanErrors) {
		t.Errorf("ApplyConfig missing table err = %v, want chain to admin.ErrPlanErrors", err)
	}
	if errors.Is(err, admin.ErrBlocked) {
		t.Errorf("ApplyConfig error-problem conflict must not claim admin.ErrBlocked: %v", err)
	}
	state, err := f.ops.Config(ctx)
	if err != nil {
		t.Fatalf("Config: %v", err)
	}
	if state.Version != 0 || state.AppliedBy != "" || state.AppliedAt != nil {
		t.Errorf("refused apply changed config state: %+v", state)
	}
}

func TestPollCover_RotateTokenNoHashMapsConflict(t *testing.T) {
	f := newFixture(t, ops.Options{})
	ctx := context.Background()
	if _, err := f.pool.Exec(ctx, `
		INSERT INTO hs_node (node_id, node_group, token_hash, status)
		VALUES ('store-nohash', 'store', NULL, 'needs_load')`); err != nil {
		t.Fatalf("insert node: %v", err)
	}
	res, err := f.ops.RotateToken(ctx, "alice", "store-nohash")
	if res.Token != "" {
		t.Errorf("RotateToken returned token %q on error", res.Token)
	}
	if !errors.Is(err, dto.ErrConflict) {
		t.Fatalf("RotateToken no hash err = %v, want ErrConflict", err)
	}
	if !errors.Is(err, admin.ErrTokenNoHash) {
		t.Errorf("RotateToken no hash err = %v, want chain to admin.ErrTokenNoHash", err)
	}
}
