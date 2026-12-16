//go:build integration

package admin_test

import (
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
)

func syncPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	return testutil.NewMigratedDB(t, "hub")
}

func syncParse(t *testing.T, yaml string) *syncconf.File {
	t.Helper()
	f, err := syncconf.Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("syncconf.Parse: %v", err)
	}
	return f
}

func syncVersion(t *testing.T, pool *pgxpool.Pool) int64 {
	t.Helper()
	var v int64
	err := pool.QueryRow(context.Background(),
		`SELECT coalesce((SELECT value::bigint FROM hs_meta WHERE key = 'config_version'), 0)`).Scan(&v)
	if err != nil {
		t.Fatalf("read config_version: %v", err)
	}
	return v
}

func syncHash(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var h string
	err := pool.QueryRow(context.Background(),
		`SELECT coalesce((SELECT value FROM hs_meta WHERE key = 'config_hash'), '')`).Scan(&h)
	if err != nil {
		t.Fatalf("read config_hash: %v", err)
	}
	return h
}

func syncCounts(t *testing.T, pool *pgxpool.Pool) (channels, tables, routes int) {
	t.Helper()
	err := pool.QueryRow(context.Background(),
		`SELECT (SELECT count(*) FROM hs_channel),
		        (SELECT count(*) FROM hs_table),
		        (SELECT count(*) FROM hs_route)`).Scan(&channels, &tables, &routes)
	if err != nil {
		t.Fatalf("count sync rows: %v", err)
	}
	return channels, tables, routes
}

func syncReadCurrent(t *testing.T, pool *pgxpool.Pool) syncconf.Desired {
	t.Helper()
	cur, err := admin.ReadCurrent(context.Background(), pool)
	if err != nil {
		t.Fatalf("ReadCurrent: %v", err)
	}
	return cur
}

func TestAdminSync_Apply_DeployFile(t *testing.T) {
	pool := syncPool(t)
	ctx := context.Background()
	plancheckLoadSQL(t, pool, "../../deploy/seed/schema_hub.sql")

	raw, err := os.ReadFile("../../deploy/sync.yaml")
	if err != nil {
		t.Fatalf("read deploy/sync.yaml: %v", err)
	}
	f, err := syncconf.Parse(raw)
	if err != nil {
		t.Fatalf("parse deploy/sync.yaml: %v", err)
	}
	desired := f.Normalize()

	res, err := admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("Apply deploy/sync.yaml: %v", err)
	}
	wantAdded := len(desired.Channels) + len(desired.Tables) + len(desired.Routes)
	if res.NoChange {
		t.Errorf("Apply NoChange = true, want false")
	}
	if res.ConfigVersion != 1 {
		t.Errorf("ConfigVersion = %d, want 1", res.ConfigVersion)
	}
	if res.Added != wantAdded || res.Modified != 0 || res.Removed != 0 {
		t.Errorf("counts = +%d ~%d -%d, want +%d ~0 -0", res.Added, res.Modified, res.Removed, wantAdded)
	}

	cur := syncReadCurrent(t, pool)
	if !reflect.DeepEqual(cur, desired) {
		t.Errorf("ReadCurrent = %+v, want Normalize = %+v", cur, desired)
	}
	if v := syncVersion(t, pool); v != 1 {
		t.Errorf("config_version = %d, want 1", v)
	}
	if h := syncHash(t, pool); h != desired.Hash() {
		t.Errorf("config_hash = %q, want %q", h, desired.Hash())
	}
	if ch, tb, rt := syncCounts(t, pool); ch != len(desired.Channels) || tb != len(desired.Tables) || rt != len(desired.Routes) {
		t.Errorf("row counts = %d/%d/%d, want %d/%d/%d",
			ch, tb, rt, len(desired.Channels), len(desired.Tables), len(desired.Routes))
	}

	plan, err := admin.Plan(ctx, pool, f)
	if err != nil {
		t.Fatalf("Plan after apply: %v", err)
	}
	if len(plan.Changes) != 0 || plan.NeedsConfirm || plan.Blocked {
		t.Errorf("Plan after apply = %+v, want no changes", plan)
	}

	res2, err := admin.Apply(ctx, pool, f, admin.ApplyOptions{Confirm: false})
	if err != nil {
		t.Fatalf("re-apply deploy/sync.yaml: %v", err)
	}
	if !res2.NoChange || res2.ConfigVersion != 1 || res2.Added != 0 || res2.Modified != 0 || res2.Removed != 0 {
		t.Errorf("re-apply result = %+v, want NoChange at version 1", res2)
	}
	if v := syncVersion(t, pool); v != 1 {
		t.Errorf("config_version after no-op = %d, want 1", v)
	}

	// Change one channel priority: no risk, applies without --confirm.
	f2, err := syncconf.Parse(raw)
	if err != nil {
		t.Fatalf("parse deploy/sync.yaml again: %v", err)
	}
	cs := f2.Channels["catalog"]
	priority := 11
	cs.Priority = &priority
	f2.Channels["catalog"] = cs

	res3, err := admin.Apply(ctx, pool, f2, admin.ApplyOptions{Confirm: false})
	if err != nil {
		t.Fatalf("Apply priority change: %v", err)
	}
	if res3.NoChange || res3.ConfigVersion != 2 || res3.Modified != 1 || res3.Added != 0 || res3.Removed != 0 {
		t.Errorf("priority apply result = %+v, want modified 1 at version 2", res3)
	}
	if v := syncVersion(t, pool); v != 2 {
		t.Errorf("config_version after priority change = %d, want 2", v)
	}
	cur = syncReadCurrent(t, pool)
	var found bool
	for _, c := range cur.Channels {
		if c.Channel == "catalog" {
			found = true
			if c.Priority != 11 {
				t.Errorf("catalog priority = %d, want 11", c.Priority)
			}
		}
	}
	if !found {
		t.Errorf("catalog channel missing after priority change")
	}
	if h := syncHash(t, pool); h != f2.Normalize().Hash() {
		t.Errorf("config_hash after priority change = %q, want %q", h, f2.Normalize().Hash())
	}
}

func TestAdminSync_Apply_RouteConfirmAndBackfill(t *testing.T) {
	pool := syncPool(t)
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public.a (id int PRIMARY KEY)`)

	base := `version: 1
channels:
  c: {}
tables:
  public.a:
    channel: c
routes:
  - tables: [public.a]
    flows: [store->hub]
`
	cfg1 := syncParse(t, base)
	res, err := admin.Apply(ctx, pool, cfg1, admin.ApplyOptions{Confirm: false})
	if err != nil {
		t.Fatalf("Apply base config: %v", err)
	}
	if res.ConfigVersion != 1 {
		t.Fatalf("ConfigVersion = %d, want 1", res.ConfigVersion)
	}

	cfg2 := syncParse(t, `version: 1
channels:
  c: {}
tables:
  public.a:
    channel: c
routes:
  - tables: [public.a]
    flows: [store->hub, hub->store]
`)
	plan, err := admin.Plan(ctx, pool, cfg2)
	if err != nil {
		t.Fatalf("Plan route add: %v", err)
	}
	if !plan.NeedsConfirm || plan.Blocked {
		t.Errorf("Plan NeedsConfirm/Blocked = %v/%v, want true/false", plan.NeedsConfirm, plan.Blocked)
	}
	wantBackfill := "hubsync admin backfill --table public.a --node store"
	if len(plan.Backfills) != 1 || plan.Backfills[0] != wantBackfill {
		t.Errorf("Plan.Backfills = %v, want [%q]", plan.Backfills, wantBackfill)
	}

	_, err = admin.Apply(ctx, pool, cfg2, admin.ApplyOptions{Confirm: false})
	if !errors.Is(err, admin.ErrNeedsConfirm) {
		t.Fatalf("Apply without confirm err = %v, want ErrNeedsConfirm", err)
	}
	if ch, tb, rt := syncCounts(t, pool); ch != 1 || tb != 1 || rt != 1 {
		t.Errorf("counts after unconfirmed apply = %d/%d/%d, want 1/1/1", ch, tb, rt)
	}
	if v := syncVersion(t, pool); v != 1 {
		t.Errorf("config_version after unconfirmed apply = %d, want 1", v)
	}
	if cur := syncReadCurrent(t, pool); len(cur.Routes) != 1 {
		t.Errorf("routes after unconfirmed apply = %d, want 1", len(cur.Routes))
	}

	res, err = admin.Apply(ctx, pool, cfg2, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("Apply with confirm: %v", err)
	}
	if res.NoChange || res.ConfigVersion != 2 || res.Added != 1 {
		t.Errorf("confirmed apply result = %+v, want added 1 at version 2", res)
	}
	if ch, tb, rt := syncCounts(t, pool); ch != 1 || tb != 1 || rt != 2 {
		t.Errorf("counts after confirmed apply = %d/%d/%d, want 1/1/2", ch, tb, rt)
	}
	if v := syncVersion(t, pool); v != 2 {
		t.Errorf("config_version after confirmed apply = %d, want 2", v)
	}
}

func TestAdminSync_Apply_TableChannelBlocked(t *testing.T) {
	pool := syncPool(t)
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public.t (id int PRIMARY KEY)`)

	cfg1 := syncParse(t, `version: 1
channels:
  a: {}
  b: {}
tables:
  public.t:
    channel: a
`)
	if _, err := admin.Apply(ctx, pool, cfg1, admin.ApplyOptions{Confirm: false}); err != nil {
		t.Fatalf("Apply base config: %v", err)
	}

	cfg2 := syncParse(t, `version: 1
channels:
  a: {}
  b: {}
tables:
  public.t:
    channel: b
`)
	plan, err := admin.Plan(ctx, pool, cfg2)
	if err != nil {
		t.Fatalf("Plan channel change: %v", err)
	}
	if !plan.Blocked {
		t.Errorf("Plan.Blocked = false, want true")
	}
	if len(plan.Backfills) != 0 {
		t.Errorf("Plan.Backfills = %v, want none", plan.Backfills)
	}

	_, err = admin.Apply(ctx, pool, cfg2, admin.ApplyOptions{Confirm: true})
	if !errors.Is(err, admin.ErrBlocked) {
		t.Fatalf("Apply with confirm err = %v, want ErrBlocked", err)
	}
	if !strings.Contains(err.Error(), "public.t") {
		t.Errorf("ErrBlocked message = %q, want it to list public.t", err.Error())
	}
	_, err = admin.Apply(ctx, pool, cfg2, admin.ApplyOptions{Confirm: false})
	if !errors.Is(err, admin.ErrBlocked) {
		t.Fatalf("Apply without confirm err = %v, want ErrBlocked", err)
	}
	if v := syncVersion(t, pool); v != 1 {
		t.Errorf("config_version after blocked apply = %d, want 1", v)
	}
	cur := syncReadCurrent(t, pool)
	if len(cur.Tables) != 1 || cur.Tables[0].Channel != "a" {
		t.Errorf("tables after blocked apply = %+v, want public.t in channel a", cur.Tables)
	}
}

func TestAdminSync_Apply_RemoveTableWithRoutesFKOrder(t *testing.T) {
	pool := syncPool(t)
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public.t (id int PRIMARY KEY)`)

	cfg1 := syncParse(t, `version: 1
channels:
  c: {}
tables:
  public.t:
    channel: c
routes:
  - tables: [public.t]
    flows: [store->hub]
`)
	if _, err := admin.Apply(ctx, pool, cfg1, admin.ApplyOptions{Confirm: false}); err != nil {
		t.Fatalf("Apply base config: %v", err)
	}

	cfg2 := syncParse(t, "version: 1\n")
	res, err := admin.Apply(ctx, pool, cfg2, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("Apply removal: %v", err)
	}
	if res.NoChange || res.ConfigVersion != 2 || res.Removed != 3 || res.Added != 0 || res.Modified != 0 {
		t.Errorf("removal result = %+v, want removed 3 at version 2", res)
	}
	if ch, tb, rt := syncCounts(t, pool); ch != 0 || tb != 0 || rt != 0 {
		t.Errorf("counts after removal = %d/%d/%d, want 0/0/0", ch, tb, rt)
	}
	if v := syncVersion(t, pool); v != 2 {
		t.Errorf("config_version after removal = %d, want 2", v)
	}
	cur := syncReadCurrent(t, pool)
	if len(cur.Channels) != 0 || len(cur.Tables) != 0 || len(cur.Routes) != 0 {
		t.Errorf("ReadCurrent after removal = %+v, want empty", cur)
	}
}

func TestAdminSync_Apply_InvalidFileRejectedBeforeWrite(t *testing.T) {
	pool := syncPool(t)
	ctx := context.Background()

	if _, err := syncconf.Parse([]byte("version: 1\nbogus: true\n")); err == nil {
		t.Fatal("Parse unknown field = nil error, want error")
	}

	bad := &syncconf.File{
		Version: 1,
		Channels: map[string]syncconf.ChannelSpec{
			"c": {},
		},
		Tables: map[string]syncconf.TableSpec{
			"public.a": {Channel: "missing"},
		},
	}
	if _, err := admin.Plan(ctx, pool, bad); !errors.Is(err, syncconf.ErrInvalid) {
		t.Errorf("Plan invalid file error = %v, want ErrInvalid", err)
	}
	if _, err := admin.Apply(ctx, pool, bad, admin.ApplyOptions{Confirm: true}); !errors.Is(err, syncconf.ErrInvalid) {
		t.Errorf("Apply invalid file error = %v, want ErrInvalid", err)
	}
	if ch, tb, rt := syncCounts(t, pool); ch != 0 || tb != 0 || rt != 0 {
		t.Errorf("rows written by invalid apply = %d/%d/%d, want 0/0/0", ch, tb, rt)
	}
	if v := syncVersion(t, pool); v != 0 {
		t.Errorf("config_version after invalid apply = %d, want 0", v)
	}
	if h := syncHash(t, pool); h != "" {
		t.Errorf("config_hash after invalid apply = %q, want empty", h)
	}
}

func TestAdminSync_Apply_ConcurrentSerialise(t *testing.T) {
	pool := syncPool(t)
	ctx := context.Background()

	cfgA := syncParse(t, `version: 1
channels:
  c:
    priority: 10
`)
	cfgB := syncParse(t, `version: 1
channels:
  c:
    priority: 20
`)
	configs := [2]*syncconf.File{cfgA, cfgB}
	type result struct {
		res admin.ApplyResult
		err error
	}
	var results [2]result
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range configs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			res, err := admin.Apply(ctx, pool, configs[i], admin.ApplyOptions{Confirm: true})
			results[i] = result{res: res, err: err}
		}(i)
	}
	close(start)
	wg.Wait()

	for i, r := range results {
		if r.err != nil {
			t.Fatalf("concurrent Apply %d error: %v", i, r.err)
		}
		if r.res.NoChange {
			t.Errorf("concurrent Apply %d NoChange = true, want false", i)
		}
	}
	if results[0].res.ConfigVersion == results[1].res.ConfigVersion {
		t.Errorf("both applies returned ConfigVersion %d, want one 1 and one 2", results[0].res.ConfigVersion)
	}
	seen := map[int64]bool{results[0].res.ConfigVersion: true, results[1].res.ConfigVersion: true}
	if !seen[1] || !seen[2] {
		t.Errorf("ConfigVersions = %d,%d, want 1 and 2", results[0].res.ConfigVersion, results[1].res.ConfigVersion)
	}
	if v := syncVersion(t, pool); v != 2 {
		t.Errorf("final config_version = %d, want 2", v)
	}
	cur := syncReadCurrent(t, pool)
	if len(cur.Channels) != 1 {
		t.Fatalf("channels = %d, want 1", len(cur.Channels))
	}
	priority := cur.Channels[0].Priority
	if priority != 10 && priority != 20 {
		t.Errorf("final priority = %d, want 10 or 20", priority)
	}
	wantHash := cfgA.Normalize().Hash()
	if priority == 20 {
		wantHash = cfgB.Normalize().Hash()
	}
	if h := syncHash(t, pool); h != wantHash {
		t.Errorf("final config_hash = %q, want %q (matches final priority %d)", h, wantHash, priority)
	}
}

func TestAdminSync_Apply_MidTxFailureRollsBack(t *testing.T) {
	pool := syncPool(t)
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public.a (id int PRIMARY KEY); CREATE TABLE public.b (id int PRIMARY KEY)`)

	baseline := syncParse(t, `version: 1
channels:
  c: {}
tables:
  public.a:
    channel: c
routes:
  - tables: [public.a]
    flows: [store->hub]
`)
	if _, err := admin.Apply(ctx, pool, baseline, admin.ApplyOptions{Confirm: false}); err != nil {
		t.Fatalf("Apply baseline: %v", err)
	}
	baselineCurrent := syncReadCurrent(t, pool)

	if _, err := pool.Exec(ctx, `
		CREATE FUNCTION hs_sync_test_fail_route() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION 'injected route failure';
		END $$;
		CREATE TRIGGER hs_sync_test_fail_route
		  BEFORE INSERT ON hs_route
		  FOR EACH ROW EXECUTE FUNCTION hs_sync_test_fail_route();`); err != nil {
		t.Fatalf("install failure trigger: %v", err)
	}

	next := syncParse(t, `version: 1
channels:
  c: {}
  d: {}
tables:
  public.a:
    channel: c
  public.b:
    channel: d
routes:
  - tables: [public.a]
    flows: [store->hub]
  - tables: [public.b]
    flows: [store->hub]
`)
	_, err := admin.Apply(ctx, pool, next, admin.ApplyOptions{Confirm: false})
	if err == nil {
		t.Fatal("Apply with injected failure = nil error, want failure")
	}
	if !strings.Contains(err.Error(), "injected route failure") {
		t.Errorf("Apply error = %q, want injected route failure", err.Error())
	}
	if v := syncVersion(t, pool); v != 1 {
		t.Errorf("config_version after failed apply = %d, want 1", v)
	}
	if h := syncHash(t, pool); h != baseline.Normalize().Hash() {
		t.Errorf("config_hash after failed apply = %q, want baseline %q", h, baseline.Normalize().Hash())
	}
	cur := syncReadCurrent(t, pool)
	if !reflect.DeepEqual(cur, baselineCurrent) {
		t.Errorf("ReadCurrent after failed apply = %+v, want baseline %+v", cur, baselineCurrent)
	}
}

func syncPKCols(t *testing.T, pool *pgxpool.Pool, table string) []string {
	t.Helper()
	var cols []string
	err := pool.QueryRow(context.Background(),
		`SELECT pk_cols FROM hs_table WHERE table_name = $1`, table).Scan(&cols)
	if err != nil {
		t.Fatalf("read pk_cols for %s: %v", table, err)
	}
	if cols == nil {
		cols = []string{}
	}
	return cols
}

func TestApply_FillsPKColsFromCatalog(t *testing.T) {
	pool := syncPool(t)
	ctx := context.Background()
	plancheckExec(t, pool, `
		CREATE TABLE public.product (
		  product_id int PRIMARY KEY,
		  name text
		);
		CREATE TABLE public.price (
		  product_id int NOT NULL,
		  store_id int NOT NULL,
		  amount bigint NOT NULL,
		  PRIMARY KEY (store_id, product_id)
		)`)

	cfg := syncParse(t, `version: 1
channels:
  catalog: {}
tables:
  public.product:
    channel: catalog
  public.price:
    channel: catalog
routes:
  - tables: [public.product, public.price]
    flows: [hub->store]
`)
	if _, err := admin.Apply(ctx, pool, cfg, admin.ApplyOptions{Confirm: true}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	if got, want := syncPKCols(t, pool, "public.product"), []string{"product_id"}; !reflect.DeepEqual(got, want) {
		t.Errorf("public.product pk_cols = %v, want %v", got, want)
	}
	if got, want := syncPKCols(t, pool, "public.price"), []string{"store_id", "product_id"}; !reflect.DeepEqual(got, want) {
		t.Errorf("public.price pk_cols = %v, want %v (primary key index order)", got, want)
	}
}

func TestApply_UpdatesPKColsWhenPKChanges(t *testing.T) {
	pool := syncPool(t)
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public.product (product_id int PRIMARY KEY, alt_id int NOT NULL)`)
	cfg := syncParse(t, `version: 1
channels:
  catalog: {}
tables:
  public.product:
    channel: catalog
routes:
  - tables: [public.product]
    flows: [hub->store]
`)
	if _, err := admin.Apply(ctx, pool, cfg, admin.ApplyOptions{Confirm: true}); err != nil {
		t.Fatalf("initial Apply: %v", err)
	}
	if got, want := syncPKCols(t, pool, "public.product"), []string{"product_id"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("initial pk_cols = %v, want %v", got, want)
	}

	plancheckExec(t, pool, `
		ALTER TABLE public.product DROP CONSTRAINT product_pkey;
		ALTER TABLE public.product ADD PRIMARY KEY (alt_id, product_id)`)

	plan, err := admin.Plan(ctx, pool, cfg)
	if err != nil {
		t.Fatalf("Plan after PK change: %v", err)
	}
	if plan.NeedsConfirm || plan.Blocked {
		t.Errorf("Plan after PK change NeedsConfirm/Blocked = %v/%v, want false/false", plan.NeedsConfirm, plan.Blocked)
	}
	var found bool
	for _, c := range plan.Changes {
		if c.Object == "table" && c.Key == "public.product" && c.Field == "pk_cols" {
			found = true
			if c.Risk != "" {
				t.Errorf("pk_cols change risk = %q, want none", c.Risk)
			}
		}
	}
	if !found {
		t.Errorf("Plan changes = %+v, want an informational table public.product pk_cols change", plan.Changes)
	}

	res, err := admin.Apply(ctx, pool, cfg, admin.ApplyOptions{Confirm: true})
	if err != nil {
		t.Fatalf("Apply after PK change: %v", err)
	}
	if res.NoChange {
		t.Errorf("Apply after PK change NoChange = true, want false")
	}
	if got, want := syncPKCols(t, pool, "public.product"), []string{"alt_id", "product_id"}; !reflect.DeepEqual(got, want) {
		t.Errorf("pk_cols after PK change = %v, want %v", got, want)
	}
}

func TestApply_NoPKStatementWarningKeepsEmpty(t *testing.T) {
	pool := syncPool(t)
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public.nopk (id int, name text)`)
	plancheckExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('c')`)
	plancheckExec(t, pool, `
		INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols)
		VALUES ('public.nopk', 'c', 'statement', '{}')`)

	cfg := syncParse(t, `version: 1
channels:
  c: {}
tables:
  public.nopk:
    channel: c
    capture: statement
routes:
  - tables: [public.nopk]
    flows: [store->hub]
`)
	plan, err := admin.Plan(ctx, pool, cfg)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var sawPKMissing bool
	for _, p := range plan.Problems {
		if p.Code == "pk_missing" && p.Table == "public.nopk" {
			sawPKMissing = true
		}
	}
	if !sawPKMissing {
		t.Errorf("Plan problems = %+v, want pk_missing for public.nopk", plan.Problems)
	}
	for _, c := range plan.Changes {
		if c.Field == "pk_cols" {
			t.Errorf("unexpected pk_cols change for table without PK: %+v", c)
		}
	}

	_, err = admin.Apply(ctx, pool, cfg, admin.ApplyOptions{Confirm: true})
	if err != nil && !errors.Is(err, admin.ErrPlanErrors) {
		t.Fatalf("Apply error = %v, want nil or ErrPlanErrors", err)
	}
	if got := syncPKCols(t, pool, "public.nopk"); len(got) != 0 {
		t.Errorf("pk_cols for table without PK = %v, want empty", got)
	}
}

func TestApply_ThenCaptureInstallWorksWithoutManualUpdate(t *testing.T) {
	pool := syncPool(t)
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public.product (product_id int PRIMARY KEY, name text)`)

	cfg := syncParse(t, `version: 1
channels:
  catalog: {}
tables:
  public.product:
    channel: catalog
routes:
  - tables: [public.product]
    flows: [hub->store]
`)
	if _, err := admin.Apply(ctx, pool, cfg, admin.ApplyOptions{Confirm: true}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	inst := admin.NewCaptureInstaller(pool)
	if err := inst.Install(ctx, "public.product"); err != nil {
		t.Fatalf("capture install after Apply: %v", err)
	}
	plancheckExec(t, pool, `INSERT INTO public.product (product_id, name) VALUES (7, 'widget')`)

	var op, channel, pkProductID, rowName string
	err := pool.QueryRow(ctx, `
		SELECT op, channel, pk->>'product_id', row_data->>'name'
		  FROM hs_outbox
		 WHERE table_name = 'public.product'`).Scan(&op, &channel, &pkProductID, &rowName)
	if err != nil {
		t.Fatalf("read captured hs_outbox row: %v", err)
	}
	if op != "I" || channel != "catalog" || pkProductID != "7" || rowName != "widget" {
		t.Errorf("captured outbox row = op=%q channel=%q pk.product_id=%q name=%q, want I/catalog/7/widget",
			op, channel, pkProductID, rowName)
	}
}

func TestApply_ThenBackfillWorks(t *testing.T) {
	pool := syncPool(t)
	ctx := context.Background()
	plancheckExec(t, pool, `CREATE TABLE public.product (product_id int PRIMARY KEY, name text)`)
	plancheckExec(t, pool, `INSERT INTO public.product (product_id, name) VALUES (1, 'a'), (2, 'b')`)

	cfg := syncParse(t, `version: 1
channels:
  catalog: {}
tables:
  public.product:
    channel: catalog
routes:
  - tables: [public.product]
    flows: [hub->store]
`)
	if _, err := admin.Apply(ctx, pool, cfg, admin.ApplyOptions{Confirm: true}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	res, err := admin.Backfill(ctx, pool, admin.BackfillOptions{Table: "public.product"})
	if err != nil {
		t.Fatalf("Backfill after Apply: %v", err)
	}
	if res.Rows != 2 || res.Chunks != 1 {
		t.Fatalf("Backfill result = %+v, want Rows=2 Chunks=1", res)
	}
	var n int
	var pkIDs string
	err = pool.QueryRow(ctx, `
		SELECT count(*), coalesce(string_agg(pk->>'product_id', ',' ORDER BY pk->>'product_id'), '')
		  FROM hs_outbox
		 WHERE table_name = 'public.product' AND op = 'I'`).Scan(&n, &pkIDs)
	if err != nil {
		t.Fatalf("read backfilled outbox: %v", err)
	}
	if n != 2 || pkIDs != "1,2" {
		t.Errorf("backfilled outbox rows = %d pk ids %q, want 2 and \"1,2\"", n, pkIDs)
	}
}
