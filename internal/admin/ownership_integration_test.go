//go:build integration

package admin_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
)

func ownershipEnsureRole(t *testing.T, ctx context.Context, pool *pgxpool.Pool, stmt string) {
	t.Helper()
	if _, err := pool.Exec(ctx, stmt); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42710" {
			return // duplicate_object: role is cluster-wide and may already exist
		}
		t.Fatalf("exec %q: %v", stmt, err)
	}
}

func ownershipExec(t *testing.T, ctx context.Context, pool *pgxpool.Pool, stmt string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(ctx, stmt, args...); err != nil {
		t.Fatalf("exec %q: %v", stmt, err)
	}
}

func setupOwnershipFixture(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	ownershipEnsureRole(t, ctx, pool, `CREATE ROLE hubsync`)
	ownershipEnsureRole(t, ctx, pool, `CREATE ROLE app_rw`)

	stmts := []string{
		`CREATE TABLE public.product (id int PRIMARY KEY, name text)`,
		`CREATE TABLE public.sale (id int PRIMARY KEY, total numeric)`,
		`CREATE TABLE public.customer (id int PRIMARY KEY, name text)`,
		`ALTER TABLE public.product OWNER TO hubsync`,
		`ALTER TABLE public.sale OWNER TO hubsync`,
		`ALTER TABLE public.customer OWNER TO hubsync`,
		`GRANT INSERT, UPDATE, DELETE, TRUNCATE ON public.product, public.sale, public.customer TO app_rw`,
		`INSERT INTO hs_channel (channel, priority) VALUES ('catalog', 10), ('trading', 20), ('shared', 30)`,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
			('public.product', 'catalog', 'row', ARRAY['id']),
			('public.sale', 'trading', 'row', ARRAY['id']),
			('public.customer', 'shared', 'row', ARRAY['id'])`,
		`INSERT INTO hs_route (table_name, from_group, to_group, lww) VALUES
			('public.product', 'hub', 'store', false),
			('public.sale', 'store', 'hub', false),
			('public.customer', 'store', 'hub', true),
			('public.customer', 'store', 'store', true),
			('public.customer', 'hub', 'store', true)`,
	}
	for _, s := range stmts {
		ownershipExec(t, ctx, pool, s)
	}
}

func writeIssuesFor(table, role string) []admin.OwnershipIssue {
	privs := []string{"INSERT", "UPDATE", "DELETE", "TRUNCATE"}
	out := make([]admin.OwnershipIssue, 0, len(privs))
	for _, p := range privs {
		out = append(out, admin.OwnershipIssue{
			Table:     table,
			Role:      role,
			Privilege: p,
			Kind:      admin.OwnershipKindWritePrivilege,
		})
	}
	return out
}

func assertOwnershipIssues(t *testing.T, got, want []admin.OwnershipIssue) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("issues = %+v (%d), want %+v (%d)", got, len(got), want, len(want))
	}
	for i := range want {
		if got[i].Table != want[i].Table ||
			got[i].Role != want[i].Role ||
			got[i].Privilege != want[i].Privilege ||
			got[i].Kind != want[i].Kind {
			t.Fatalf("issue[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestAdminOwnership_StoreAndHubFixtures(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	setupOwnershipFixture(t, ctx, pool)
	ownershipEnsureRole(t, ctx, pool, `CREATE ROLE ownership_super SUPERUSER`)

	// Store database: only the hub-owned product table is checked.
	storeIssues, err := admin.OwnershipCheck(ctx, pool, admin.OwnershipOptions{NodeGroup: "store"})
	if err != nil {
		t.Fatalf("OwnershipCheck(store): %v", err)
	}
	assertOwnershipIssues(t, storeIssues, writeIssuesFor("public.product", "app_rw"))

	// Hub database: only the spoke-owned sale table is checked.
	hubIssues, err := admin.OwnershipCheck(ctx, pool, admin.OwnershipOptions{NodeGroup: "hub"})
	if err != nil {
		t.Fatalf("OwnershipCheck(hub): %v", err)
	}
	assertOwnershipIssues(t, hubIssues, writeIssuesFor("public.sale", "app_rw"))

	// Explicit app role list reports the same violations.
	explicit, err := admin.OwnershipCheck(ctx, pool, admin.OwnershipOptions{
		NodeGroup: "store",
		AppRoles:  []string{"app_rw"},
	})
	if err != nil {
		t.Fatalf("OwnershipCheck(store, explicit roles): %v", err)
	}
	assertOwnershipIssues(t, explicit, writeIssuesFor("public.product", "app_rw"))

	// Revoking all write privileges makes both checks clean.
	ownershipExec(t, ctx, pool,
		`REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON public.product, public.sale, public.customer FROM app_rw`)
	storeClean, err := admin.OwnershipCheck(ctx, pool, admin.OwnershipOptions{NodeGroup: "store"})
	if err != nil {
		t.Fatalf("OwnershipCheck(store) after revoke: %v", err)
	}
	if len(storeClean) != 0 {
		t.Fatalf("issues after revoke on store = %+v, want none", storeClean)
	}
	hubClean, err := admin.OwnershipCheck(ctx, pool, admin.OwnershipOptions{NodeGroup: "hub"})
	if err != nil {
		t.Fatalf("OwnershipCheck(hub) after revoke: %v", err)
	}
	if len(hubClean) != 0 {
		t.Fatalf("issues after revoke on hub = %+v, want none", hubClean)
	}
}

func TestAdminOwnership_OwnerNotHubsync(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	ownershipEnsureRole(t, ctx, pool, `CREATE ROLE hubsync`)
	ownershipEnsureRole(t, ctx, pool, `CREATE ROLE app_rw`)

	stmts := []string{
		`CREATE TABLE public.product (id int PRIMARY KEY)`,
		`ALTER TABLE public.product OWNER TO app_rw`,
		`INSERT INTO hs_channel (channel) VALUES ('catalog')`,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		 VALUES ('public.product', 'catalog', 'row', ARRAY['id'])`,
		`INSERT INTO hs_route (table_name, from_group, to_group)
		 VALUES ('public.product', 'hub', 'store')`,
	}
	for _, s := range stmts {
		ownershipExec(t, ctx, pool, s)
	}

	issues, err := admin.OwnershipCheck(ctx, pool, admin.OwnershipOptions{NodeGroup: "store"})
	if err != nil {
		t.Fatalf("OwnershipCheck: %v", err)
	}
	if len(issues) != 1 {
		t.Fatalf("issues = %+v, want exactly one owner_not_hubsync", issues)
	}
	got := issues[0]
	if got.Table != "public.product" || got.Kind != admin.OwnershipKindOwnerNotHubsync || got.Role != "app_rw" {
		t.Fatalf("issue = %+v, want owner_not_hubsync for public.product owned by app_rw", got)
	}
}

func TestAdminOwnership_NoRouteInfo(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	ownershipEnsureRole(t, ctx, pool, `CREATE ROLE hubsync`)

	stmts := []string{
		`CREATE TABLE public.unrouted (id int PRIMARY KEY)`,
		`INSERT INTO hs_channel (channel) VALUES ('catalog')`,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		 VALUES ('public.unrouted', 'catalog', 'row', ARRAY['id'])`,
	}
	for _, s := range stmts {
		ownershipExec(t, ctx, pool, s)
	}

	issues, err := admin.OwnershipCheck(ctx, pool, admin.OwnershipOptions{NodeGroup: "store"})
	if err != nil {
		t.Fatalf("OwnershipCheck: %v", err)
	}
	if len(issues) != 1 || issues[0].Table != "public.unrouted" ||
		issues[0].Kind != admin.OwnershipKindNoRoute {
		t.Fatalf("issues = %+v, want one no_route info for public.unrouted", issues)
	}
}

func TestAdminOwnership_QuotedTableNames(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	ownershipEnsureRole(t, ctx, pool, `CREATE ROLE hubsync`)
	ownershipEnsureRole(t, ctx, pool, `CREATE ROLE app_rw`)

	stmts := []string{
		`CREATE SCHEMA IF NOT EXISTS "select"`,
		`CREATE TABLE "select"."order" (id int PRIMARY KEY)`,
		`CREATE TABLE public."Mixed Case" (id int PRIMARY KEY)`,
		`ALTER TABLE "select"."order" OWNER TO hubsync`,
		`ALTER TABLE public."Mixed Case" OWNER TO hubsync`,
		`GRANT INSERT, UPDATE, DELETE, TRUNCATE ON "select"."order", public."Mixed Case" TO app_rw`,
		`INSERT INTO hs_channel (channel) VALUES ('catalog')`,
		`INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES
			('public.Mixed Case', 'catalog', 'row', ARRAY['id']),
			('select.order', 'catalog', 'row', ARRAY['id'])`,
		`INSERT INTO hs_route (table_name, from_group, to_group) VALUES
			('public.Mixed Case', 'hub', 'store'),
			('select.order', 'hub', 'store')`,
	}
	for _, s := range stmts {
		ownershipExec(t, ctx, pool, s)
	}

	want := append(writeIssuesFor("public.Mixed Case", "app_rw"), writeIssuesFor("select.order", "app_rw")...)
	for _, opts := range []admin.OwnershipOptions{
		{NodeGroup: "store"},
		{NodeGroup: "store", AppRoles: []string{"app_rw"}},
	} {
		issues, err := admin.OwnershipCheck(ctx, pool, opts)
		if err != nil {
			t.Fatalf("OwnershipCheck(%+v): %v", opts, err)
		}
		assertOwnershipIssues(t, issues, want)
	}
}

func TestAdminOwnership_UnknownExplicitRoleRejected(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	_, err := admin.OwnershipCheck(ctx, pool, admin.OwnershipOptions{
		NodeGroup: "store",
		AppRoles:  []string{"no_such_role_for_ownership"},
	})
	if !errors.Is(err, admin.ErrOwnershipUnknownRole) {
		t.Fatalf("OwnershipCheck unknown role err = %v, want ErrOwnershipUnknownRole", err)
	}
}
