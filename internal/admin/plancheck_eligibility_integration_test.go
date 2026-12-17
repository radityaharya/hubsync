//go:build integration

package admin_test

import (
	"context"
	"sort"
	"strings"
	"testing"

	"hubsync/internal/admin"
	"hubsync/internal/testutil"
)

// eligibilityFixture has one table per D-035 case plus tables that must stay
// silent.
const eligibilityFixture = `
CREATE TABLE public.ok_bigint (id bigint PRIMARY KEY);
CREATE TABLE public.ok_jsonb (k jsonb PRIMARY KEY);
CREATE TABLE public.ok_composite (site int, local_id uuid, PRIMARY KEY (site, local_id));
CREATE UNLOGGED TABLE public.u_cache (id int PRIMARY KEY, data text);
CREATE TABLE public.inh_par (id int PRIMARY KEY, v text);
CREATE TABLE public.inh_kid (extra int) INHERITS (public.inh_par);
CREATE TABLE public.inh_kid_pk (extra int) INHERITS (public.inh_par);
ALTER TABLE public.inh_kid_pk ADD PRIMARY KEY (id);
CREATE TABLE public.pk_tstz (at timestamptz PRIMARY KEY);
CREATE TABLE public.pk_ts (at timestamp PRIMARY KEY);
CREATE TABLE public.pk_f4 (x float4 PRIMARY KEY);
CREATE TABLE public.pk_f8 (x float8 PRIMARY KEY);
CREATE TABLE public.pk_money (m money PRIMARY KEY);
CREATE DOMAIN public.stamp AS timestamptz;
CREATE DOMAIN public.stamp2 AS public.stamp;
CREATE TABLE public.pk_domain (d public.stamp2 PRIMARY KEY);
CREATE DOMAIN public.code AS text;
CREATE TABLE public.ok_domain (c public.code PRIMARY KEY);
CREATE TABLE public.pk_mixed (id int, at timestamptz, x double precision, PRIMARY KEY (id, at, x));
CREATE UNLOGGED TABLE public.u_inh_par (id int PRIMARY KEY);
CREATE TABLE public.u_inh_kid () INHERITS (public.u_inh_par);
CREATE TABLE public.parted (id int PRIMARY KEY) PARTITION BY RANGE (id);
CREATE TABLE public.parted_1 PARTITION OF public.parted FOR VALUES FROM (0) TO (100);
`

func TestD035_CheckEligibility(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()
	plancheckExec(t, pool, eligibilityFixture)

	all := []string{
		"public.ok_bigint", "public.ok_jsonb", "public.ok_composite", "public.u_cache", "public.inh_par",
		"public.inh_kid", "public.inh_kid_pk", "public.pk_tstz", "public.pk_ts", "public.pk_f4", "public.pk_f8",
		"public.pk_money", "public.pk_domain", "public.ok_domain", "public.pk_mixed", "public.u_inh_par",
		"public.u_inh_kid", "public.parted", "public.parted_1", "public.missing",
		"ok_bigint", // unqualified duplicate of the first table
	}
	got, err := admin.CheckEligibility(ctx, pool, all)
	if err != nil {
		t.Fatalf("CheckEligibility: %v", err)
	}
	byTable := map[string][]admin.Problem{}
	for _, p := range got {
		byTable[p.Table] = append(byTable[p.Table], p)
		if p.Severity != admin.SeverityWarning {
			t.Errorf("%s: severity %q, want warning", p.Table, p.Severity)
		}
		if strings.Contains(p.String(), "\n") {
			t.Errorf("%s: warning spans several lines: %q", p.Table, p.String())
		}
	}
	want := map[string][]string{
		"public.u_cache":    {"table_unlogged"},
		"public.inh_par":    {"table_inheritance_parent"},
		"public.inh_kid":    {"table_inheritance_child"},
		"public.inh_kid_pk": {"table_inheritance_child"},
		"public.pk_tstz":    {"pk_type_not_canonical"},
		"public.pk_ts":      {"pk_type_not_canonical"},
		"public.pk_f4":      {"pk_type_not_canonical"},
		"public.pk_f8":      {"pk_type_not_canonical"},
		"public.pk_money":   {"pk_type_not_canonical"},
		"public.pk_domain":  {"pk_type_not_canonical"},
		"public.pk_mixed":   {"pk_type_not_canonical"},
		"public.u_inh_par":  {"table_inheritance_parent", "table_unlogged"},
		"public.u_inh_kid":  {"table_inheritance_child"},
	}
	for table, codes := range want {
		var have []string
		for _, p := range byTable[table] {
			have = append(have, p.Code)
		}
		sort.Strings(have)
		if strings.Join(have, ",") != strings.Join(codes, ",") {
			t.Errorf("%s: codes %v, want %v", table, have, codes)
		}
	}
	for table := range byTable {
		if _, ok := want[table]; !ok {
			t.Errorf("unexpected warnings for %s: %v", table, byTable[table])
		}
	}

	// The message names the column and the type, including a domain.
	msgs := map[string][]string{
		"public.pk_tstz":   {"at (timestamp with time zone)", "public.pk_tstz"},
		"public.pk_domain": {"d (stamp2)"},
		"public.pk_mixed":  {"at (timestamp with time zone)", "x (double precision)"},
		"public.u_cache":   {"UNLOGGED", "SET LOGGED"},
		"public.inh_kid":   {"public.inh_par"},
	}
	for table, subs := range msgs {
		line := byTable[table][0].String()
		for _, sub := range subs {
			if !strings.Contains(line, sub) {
				t.Errorf("%s: %q lacks %q", table, line, sub)
			}
		}
	}
	if strings.Contains(byTable["public.pk_mixed"][0].Message, "id (") {
		t.Errorf("pk_mixed names the canonical column id: %q", byTable["public.pk_mixed"][0].Message)
	}
}

// The warnings never replace or hide the existing rejections: a partitioned
// parent and a partition child still get CheckDesired's table_partitioned
// error and no eligibility warning; an inheritance child without its own key
// still gets pk_missing.
func TestD035_ExistingRejectionsUnchanged(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()
	plancheckExec(t, pool, eligibilityFixture)

	desired := plancheckDesired(t, `version: 1
channels:
  c: {}
tables:
  public.inh_kid:
    channel: c
  public.parted:
    channel: c
  public.parted_1:
    channel: c
routes:
  - tables: [public.inh_kid, public.parted, public.parted_1]
    flows: [store->hub]
`)
	problems, err := admin.CheckDesired(ctx, pool, desired)
	if err != nil {
		t.Fatalf("CheckDesired: %v", err)
	}
	errs := map[string]string{}
	for _, p := range problems {
		if p.Severity == admin.SeverityError {
			errs[p.Table] = p.Code
		}
	}
	for table, code := range map[string]string{
		"public.parted":   "table_partitioned",
		"public.parted_1": "table_partitioned",
		"public.inh_kid":  "pk_missing",
	} {
		if errs[table] != code {
			t.Errorf("%s: error %q, want %q (errors %v)", table, errs[table], code, errs)
		}
	}
	warns, err := admin.CheckEligibility(ctx, pool, []string{"public.parted", "public.parted_1"})
	if err != nil {
		t.Fatalf("CheckEligibility: %v", err)
	}
	if len(warns) != 0 {
		t.Errorf("warnings for partitioned tables = %v, want none", warns)
	}
}

// admin.Plan carries the D-035 eligibility warnings in PlanResult.Problems,
// once each, as SeverityWarning, so every caller (CLI and console) gets them.
func TestD035_PlanCarriesEligibilityWarningsOnce(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()
	plancheckExec(t, pool, `
CREATE UNLOGGED TABLE public.plan_u (id int PRIMARY KEY);
CREATE TABLE public.plan_ev (at timestamptz PRIMARY KEY);`)
	f := syncParse(t, `version: 1
channels:
  c: {}
tables:
  public.plan_u:
    channel: c
  public.plan_ev:
    channel: c
routes:
  - tables: [public.plan_u, public.plan_ev]
    flows: [store->hub]
`)
	res, err := admin.Plan(ctx, pool, f)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	counts := map[string]int{}
	for _, p := range res.Problems {
		key := p.Table + " " + p.Code
		counts[key]++
		if p.Severity != admin.SeverityWarning {
			t.Errorf("%s: severity %q, want warning", key, p.Severity)
		}
	}
	for _, want := range []string{"public.plan_u table_unlogged", "public.plan_ev pk_type_not_canonical"} {
		if counts[want] != 1 {
			t.Errorf("%s: count = %d, want 1 (problems %v)", want, counts[want], res.Problems)
		}
	}
	for _, p := range res.Problems {
		if p.Severity == admin.SeverityError {
			t.Errorf("unexpected error problem: %s", p)
		}
	}
}

// The warnings never replace or hide the existing rejections: a partitioned
// parent and a partition child still get CheckDesired's table_partitioned
// error and no eligibility warning; an inheritance child without its own key
// still gets pk_missing.
// capture triggers. UNLOGGED is not covered here: its claim (the table is
// emptied by crash recovery while hs_outbox survives) needs a server crash; the
// manual run is recorded in docs/integration.md.
func TestD035_WarningClaimsHold(t *testing.T) {
	pool := testutil.NewMigratedDB(t, "hub")
	ctx := context.Background()
	captureExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('c')`)
	plancheckExec(t, pool, `
CREATE TABLE public.par (id int PRIMARY KEY, v text);
CREATE TABLE public.kid (extra int) INHERITS (public.par);
CREATE TABLE public.ev (at timestamptz PRIMARY KEY, v text);`)
	for _, tbl := range []struct{ name, pk string }{{"public.par", "id"}, {"public.ev", "at"}} {
		captureExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES ($1, 'c', 'row', ARRAY[$2]::text[])`, tbl.name, tbl.pk)
		if err := admin.NewCaptureInstaller(pool).Install(ctx, tbl.name); err != nil {
			t.Fatalf("Install %s: %v", tbl.name, err)
		}
	}
	count := func(table string) int {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_outbox WHERE table_name = $1`, table).Scan(&n); err != nil {
			t.Fatalf("count outbox: %v", err)
		}
		return n
	}

	// Inheritance: a row stored in the child is invisible to the parent's trigger,
	// also when the statement names the parent.
	captureExec(t, pool, `INSERT INTO public.par VALUES (1, 'parent row')`)
	captureExec(t, pool, `INSERT INTO public.kid VALUES (2, 'child row', 9)`)
	captureExec(t, pool, `UPDATE public.par SET v = 'changed'`) // touches both rows
	if got := count("public.par"); got != 2 {
		t.Errorf("outbox rows for public.par = %d, want 2 (insert and update of the parent's own row only)", got)
	}
	if got := count("public.kid"); got != 0 {
		t.Errorf("outbox rows for public.kid = %d, want 0", got)
	}

	// Timestamp keys: the spelling of the same instant follows the session.
	spell := func(tz string) string {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("acquire: %v", err)
		}
		defer conn.Release()
		var pk string
		if _, err := conn.Exec(ctx, `SELECT set_config('timezone', $1, false)`, tz); err != nil {
			t.Fatalf("set timezone: %v", err)
		}
		if _, err := conn.Exec(ctx, `DELETE FROM hs_outbox WHERE table_name = 'public.ev'`); err != nil {
			t.Fatalf("clear outbox: %v", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO public.ev VALUES ('2024-01-01 10:00:00+00', 'x') ON CONFLICT (at) DO UPDATE SET v = 'y'`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		if err := conn.QueryRow(ctx, `SELECT pk::text FROM hs_outbox WHERE table_name = 'public.ev'`).Scan(&pk); err != nil {
			t.Fatalf("read pk: %v", err)
		}
		return pk
	}
	utc, tokyo := spell("UTC"), spell("Asia/Tokyo")
	if utc == tokyo || !strings.Contains(utc, "+00:00") || !strings.Contains(tokyo, "+09:00") {
		t.Errorf("same instant spelled %s and %s, want two different spellings", utc, tokyo)
	}
}
