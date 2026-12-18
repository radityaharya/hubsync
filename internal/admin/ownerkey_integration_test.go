//go:build integration

package admin_test

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"hubsync/internal/admin"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
)

func TestOwnerKey_PlanValidation(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name     string
		ddl      string
		ownerKey string
		wantCode []string
	}{
		{
			name:     "valid composite pk owner_key",
			ddl:      `CREATE TABLE public.okowner (store_id text NOT NULL, id int NOT NULL, PRIMARY KEY (store_id, id))`,
			ownerKey: "store_id",
			wantCode: nil,
		},
		{
			name:     "unknown column",
			ddl:      `CREATE TABLE public.badunknown (store_id text NOT NULL, id int NOT NULL, PRIMARY KEY (store_id, id))`,
			ownerKey: "missing_col",
			wantCode: []string{"owner_key_unknown_column"},
		},
		{
			name:     "nullable and not pk",
			ddl:      `CREATE TABLE public.badnull (id int PRIMARY KEY, store_id text)`,
			ownerKey: "store_id",
			wantCode: []string{"owner_key_nullable", "owner_key_not_pk"},
		},
		{
			name:     "not part of pk",
			ddl:      `CREATE TABLE public.badpk (id int PRIMARY KEY, store_id text NOT NULL)`,
			ownerKey: "store_id",
			wantCode: []string{"owner_key_not_pk"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := testutil.NewMigratedDB(t, "hub")
			plancheckExec(t, pool, tc.ddl)
			desired := plancheckDesired(t, `version: 1
channels:
  c: {}
tables:
  `+tableNameFromDDL(tc.ddl)+`:
    channel: c
    owner_key: `+tc.ownerKey+`
routes:
  - tables: [`+tableNameFromDDL(tc.ddl)+`]
    flows: [store->hub]
`)
			problems, err := admin.CheckDesired(ctx, pool, desired)
			if err != nil {
				t.Fatalf("CheckDesired: %v", err)
			}
			got := map[string]bool{}
			for _, p := range problems {
				if strings.HasPrefix(p.Code, "owner_key_") {
					got[p.Code] = true
					if p.Severity != admin.SeverityError {
						t.Errorf("%s severity = %s, want error", p.Code, p.Severity)
					}
				}
			}
			if len(tc.wantCode) != len(got) {
				t.Fatalf("owner_key problems = %v, want %v (all: %+v)", got, tc.wantCode, problems)
			}
			for _, code := range tc.wantCode {
				if !got[code] {
					t.Fatalf("missing owner_key problem %s; got %+v", code, problems)
				}
			}
		})
	}
}

func tableNameFromDDL(ddl string) string {
	// The tests above always create public.<name>.
	const marker = "CREATE TABLE public."
	i := strings.Index(ddl, marker)
	if i < 0 {
		return ""
	}
	rest := ddl[i+len(marker):]
	j := strings.IndexAny(rest, " (")
	if j < 0 {
		return "public." + rest
	}
	return "public." + rest[:j]
}

func TestOwnerKey_ApplyRoundTripAndDiff(t *testing.T) {
	pool := syncPool(t)
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public.owned (store_id text NOT NULL, id bigint NOT NULL, PRIMARY KEY (store_id, id))`)
	cfg := syncParse(t, `version: 1
channels:
  c: {}
tables:
  public.owned:
    channel: c
    owner_key: store_id
routes:
  - tables: [public.owned]
    flows: [store->hub]
`)
	if _, err := admin.Apply(ctx, pool, cfg, admin.ApplyOptions{}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	cur := syncReadCurrent(t, pool)
	if len(cur.Tables) != 1 || cur.Tables[0].OwnerKey != "store_id" {
		t.Fatalf("ReadCurrent tables = %+v, want owner_key store_id", cur.Tables)
	}
	if !reflect.DeepEqual(cur, cfg.Normalize()) {
		t.Fatalf("ReadCurrent = %+v, want %+v", cur, cfg.Normalize())
	}
	if got := syncHash(t, pool); got != cfg.Normalize().Hash() {
		t.Fatalf("config_hash = %q, want %q", got, cfg.Normalize().Hash())
	}
	plan, err := admin.Plan(ctx, pool, cfg)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if len(plan.Changes) != 0 {
		t.Fatalf("Plan changes = %+v, want none", plan.Changes)
	}

	changed := syncParse(t, `version: 1
channels:
  c: {}
tables:
  public.owned:
    channel: c
routes:
  - tables: [public.owned]
    flows: [store->hub]
`)
	plan, err = admin.Plan(ctx, pool, changed)
	if err != nil {
		t.Fatalf("Plan owner_key removal: %v", err)
	}
	found := false
	for _, c := range plan.Changes {
		if c.Object == "table" && c.Field == "owner_key" && c.Old == "store_id" && c.New == "" && c.Risk == syncconf.RiskConfirm {
			found = true
		}
	}
	if !found {
		t.Fatalf("Plan changes = %+v, want confirm owner_key change", plan.Changes)
	}
	if !plan.NeedsConfirm {
		t.Fatal("Plan.NeedsConfirm = false, want true")
	}
}

func TestAdminPlan_IncludesOwnershipWarnings(t *testing.T) {
	pool := syncPool(t)
	ctx := context.Background()
	ownershipEnsureRole(t, ctx, pool, `CREATE ROLE hubsync`)
	ownershipEnsureRole(t, ctx, pool, `CREATE ROLE plan_owner_rw`)
	plancheckExec(t, pool, `CREATE TABLE public.plan_owned (id int PRIMARY KEY)`)
	plancheckExec(t, pool, `ALTER TABLE public.plan_owned OWNER TO hubsync`)
	plancheckExec(t, pool, `GRANT INSERT ON public.plan_owned TO plan_owner_rw`)
	cfg := syncParse(t, `version: 1
channels:
  c: {}
tables:
  public.plan_owned:
    channel: c
routes:
  - tables: [public.plan_owned]
    flows: [store->hub]
`)
	res, err := admin.Plan(ctx, pool, cfg)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	found := false
	for _, p := range res.Problems {
		if p.Severity == admin.SeverityWarning && p.Code == admin.OwnershipKindWritePrivilege &&
			p.Table == "public.plan_owned" && strings.Contains(p.Message, "plan_owner_rw") &&
			strings.Contains(p.Message, "INSERT") {
			found = true
		}
		if p.Severity == admin.SeverityError {
			t.Errorf("unexpected error problem: %s", p)
		}
	}
	if !found {
		t.Fatalf("Plan.Problems = %+v, want ownership_write_privilege warning", res.Problems)
	}
	// A warning never blocks apply.
	if res.Blocked {
		t.Fatal("Plan.Blocked = true, want false")
	}
}

func TestAdminNode_OwnerIDDefaultsToNodeID(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	if err := admin.RegisterNodeWithToken(ctx, pool, "store-17", "store", "token"); err != nil {
		t.Fatalf("RegisterNodeWithToken: %v", err)
	}
	var owner string
	if err := pool.QueryRow(ctx, `SELECT owner_id FROM hs_node WHERE node_id = 'store-17'`).Scan(&owner); err != nil {
		t.Fatalf("read owner_id: %v", err)
	}
	if owner != "store-17" {
		t.Fatalf("owner_id = %q, want store-17", owner)
	}
	plancheckExec(t, pool, `INSERT INTO hs_node (node_id, node_group, owner_id, status) VALUES ('store-18', 'store', 'store-A', 'active')`)
	if err := pool.QueryRow(ctx, `SELECT owner_id FROM hs_node WHERE node_id = 'store-18'`).Scan(&owner); err != nil {
		t.Fatalf("read explicit owner_id: %v", err)
	}
	if owner != "store-A" {
		t.Fatalf("explicit owner_id = %q, want store-A", owner)
	}
}
