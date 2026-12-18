//go:build integration && bench

package bench_test

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	applyingRows   = 50_000
	applyingRounds = 7
)

// inlineApplyingSQL is the pre-00009 hs_applying body: the session flag only,
// no role check. It is the floor the current function is compared with.
const inlineApplyingSQL = `CREATE OR REPLACE FUNCTION hs_applying() RETURNS boolean LANGUAGE sql STABLE AS $$
  SELECT coalesce(current_setting('hubsync.applying', true), '') = 'on'
$$`

// tableLookupApplyingSQL is the 00009 body that read hs_meta.applying_role on
// every call; migration 00011 replaced it.
const tableLookupApplyingSQL = `CREATE OR REPLACE FUNCTION hs_applying() RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE
  apply_role text;
BEGIN
  IF coalesce(current_setting('hubsync.applying', true), '') <> 'on' THEN
    RETURN false;
  END IF;
  SELECT value INTO apply_role FROM hs_meta WHERE key = 'applying_role';
  IF apply_role IS NULL OR apply_role = '' THEN
    RETURN true;
  END IF;
  RETURN current_user = apply_role;
END $$`

// applyingMaxVsInline is the CI guardrail: the installed, role-checked
// hs_applying() may cost at most this much more per applied row than the
// flag-only check. The 00009 table lookup was about 9x on the GitHub runner.
const applyingMaxVsInline = 1.5

// TestApplyingOverhead_HubApplyPath measures what the role-checked
// hs_applying() costs on the hub apply path. The applier writes with
// hubsync.applying='on', so each applied row fires the capture and hs_touch
// triggers, which call hs_applying() and return. Each round inserts
// applyingRows rows in one transaction, as the applier does, into a bare
// table and into a captured table under three hs_applying bodies: the
// installed one (migration 00011), the 00009 table lookup and the flag-only
// check. Rounds alternate the variants so host load affects them alike. It
// fails when the installed function costs more than applyingMaxVsInline times
// the flag-only check.
func TestApplyingOverhead_HubApplyPath(t *testing.T) {
	ctx := context.Background()
	pool := newBenchPool(t, 0)
	settings, err := postgresSettings(ctx, pool)
	if err != nil {
		t.Fatalf("postgres settings: %v", err)
	}
	t.Logf("pg settings: %s", settings)
	var role string
	if err := pool.QueryRow(ctx, `SELECT value FROM hs_meta WHERE key = 'applying_role'`).Scan(&role); err != nil {
		t.Fatalf("applying_role: %v (want it set, so the role lookup runs)", err)
	}
	var installedDef string
	if err := pool.QueryRow(ctx, `SELECT pg_get_functiondef('hs_applying()'::regprocedure)`).Scan(&installedDef); err != nil {
		t.Fatalf("read hs_applying: %v", err)
	}

	for _, ddl := range []string{
		`CREATE TABLE public.ap_bare (id bigint PRIMARY KEY, v text NOT NULL, n int NOT NULL,
			updated_at timestamptz NOT NULL DEFAULT now(), updated_by text NOT NULL DEFAULT '')`,
		`CREATE TABLE public.ap_cap (id bigint PRIMARY KEY, v text NOT NULL, n int NOT NULL,
			updated_at timestamptz NOT NULL DEFAULT now(), updated_by text NOT NULL DEFAULT '')`,
		`CREATE TRIGGER hs_cap_row AFTER INSERT OR UPDATE OR DELETE ON public.ap_cap
			FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading', 'id')`,
		`CREATE TRIGGER hs_touch BEFORE INSERT OR UPDATE ON public.ap_cap
			FOR EACH ROW EXECUTE FUNCTION hs_touch()`,
	} {
		if _, err := pool.Exec(ctx, ddl); err != nil {
			t.Fatalf("setup %q: %v", ddl, err)
		}
	}

	variants := []struct {
		name  string
		table string
		def   string
	}{
		{"bare", "public.ap_bare", ""},
		{"installed", "public.ap_cap", installedDef},
		{"table_lookup", "public.ap_cap", tableLookupApplyingSQL},
		{"inline", "public.ap_cap", inlineApplyingSQL},
	}
	times := make(map[string][]time.Duration)
	for round := 0; round < applyingRounds; round++ {
		for _, v := range variants {
			if v.def != "" {
				if _, err := pool.Exec(ctx, v.def); err != nil {
					t.Fatalf("install hs_applying for %s: %v", v.name, err)
				}
			}
			d, err := applyRound(ctx, pool, v.table)
			if err != nil {
				t.Fatalf("round %d %s: %v", round, v.name, err)
			}
			if round > 0 { // round 0 warms caches
				times[v.name] = append(times[v.name], d)
			}
		}
	}
	if _, err := pool.Exec(ctx, installedDef); err != nil {
		t.Fatalf("restore hs_applying: %v", err)
	}
	var outbox int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM hs_outbox`).Scan(&outbox); err != nil || outbox != 0 {
		t.Fatalf("hs_outbox rows = %d, %v; want 0 (applier writes are not captured)", outbox, err)
	}

	med := func(ds []time.Duration) time.Duration {
		s := append([]time.Duration(nil), ds...)
		sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
		return s[len(s)/2]
	}
	perRow := func(d time.Duration) float64 { return float64(d.Nanoseconds()) / applyingRows }
	bare, inst, lookup, in := med(times["bare"]), med(times["installed"]), med(times["table_lookup"]), med(times["inline"])
	t.Logf("APPLYING_OVERHEAD rows=%d rounds=%d median ns/row: bare=%.0f inline=%.0f installed=%.0f table_lookup=%.0f",
		applyingRows, applyingRounds-1, perRow(bare), perRow(in), perRow(inst), perRow(lookup))
	for _, v := range variants {
		t.Logf("  %s: %v", v.name, times[v.name])
	}
	vsInline := float64(inst) / float64(in)
	perfMetric(t, "hs_applying_vs_flag_only", vsInline, "x", lowerIsBetter, true)
	perfMetric(t, "hs_applying_apply_ns_per_row", perRow(inst), "ns/row", lowerIsBetter, false)
	perfMetric(t, "hs_applying_saved_vs_00009", float64(lookup)/float64(inst), "x", higherIsBetter, false)
	if vsInline > applyingMaxVsInline {
		t.Fatalf("installed hs_applying() apply path %.0f ns/row is %.2fx the flag-only check (%.0f ns/row), guardrail %.1fx",
			perRow(inst), vsInline, perRow(in), applyingMaxVsInline)
	}
}

// applyRound inserts applyingRows rows into table in one transaction with
// hubsync.applying on, then truncates the table outside the timing.
func applyRound(ctx context.Context, pool *pgxpool.Pool, table string) (time.Duration, error) {
	start := time.Now()
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(
		`INSERT INTO %s (id, v, n, updated_at, updated_by)
		 SELECT g, 'value-' || g, g %% 97, '2026-12-18 00:00:00+00', 'store1' FROM generate_series(1, $1) g`, table),
		applyingRows); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	d := time.Since(start)
	tx2, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx2.Rollback(ctx) }()
	if _, err := tx2.Exec(ctx, `SELECT set_config('hubsync.applying', 'on', true)`); err != nil {
		return 0, err
	}
	if _, err := tx2.Exec(ctx, `DELETE FROM `+table); err != nil {
		return 0, err
	}
	return d, tx2.Commit(ctx)
}
