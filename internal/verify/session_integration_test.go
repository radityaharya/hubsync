//go:build integration

package verify_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/testutil"
	"hubsync/internal/verify"
)

func sessionPool(t *testing.T, dsn string, gucs map[string]string) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	for k, v := range gucs {
		cfg.ConnConfig.RuntimeParams[k] = v
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("open session pool: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(context.Background()); err != nil {
		t.Fatalf("ping session pool: %v", err)
	}
	return pool
}

func sessionSetting(t *testing.T, pool *pgxpool.Pool, name string) string {
	t.Helper()
	var value string
	if err := pool.QueryRow(context.Background(), "SELECT current_setting($1)", name).Scan(&value); err != nil {
		t.Fatalf("current_setting(%s): %v", name, err)
	}
	return value
}

func renderedTimestamp(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var value string
	if err := pool.QueryRow(context.Background(),
		`SELECT to_jsonb('2026-01-02 03:04:05.123456+00'::timestamptz)::text`).Scan(&value); err != nil {
		t.Fatalf("render timestamptz: %v", err)
	}
	return value
}

// TestM4Verify_SessionRenderingDoesNotCreateFalseDiff: to_jsonb() and ::text
// render timestamptz, date, interval, float, bytea and money using session
// GUCs. Compare must pin those GUCs in both transactions so identical rows
// (including a timestamptz primary key) hash the same when hub and node
// sessions default to different settings.
func TestM4Verify_SessionRenderingDoesNotCreateFalseDiff(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()

	execBoth(t, hub, node, `CREATE TABLE public.tz_keys (
		at timestamptz PRIMARY KEY,
		v text NOT NULL
	)`)
	execBoth(t, hub, node, `CREATE TABLE public.tz_values (
		id int PRIMARY KEY,
		at timestamptz NOT NULL,
		day date NOT NULL,
		span interval NOT NULL,
		raw bytea NOT NULL,
		x float8 NOT NULL,
		m money NOT NULL
	)`)
	execBoth(t, hub, node, `INSERT INTO public.tz_keys (at, v) VALUES
		('2026-01-02 03:04:05.123456+00', 'new year'),
		('2026-06-15 12:34:56.000001+00', 'summer'),
		('1969-12-31 23:59:59+00', 'before epoch'),
		('1999-12-31 18:00:00-05', 'offset input')`)
	execBoth(t, hub, node, `INSERT INTO public.tz_values (id, at, day, span, raw, x, m) VALUES
		(1, '2026-01-02 03:04:05.123456+00', '2026-01-02',
		 '1 year 2 months 3 days 04:05:06.789', '\x00ff10'::bytea,
		 1.2345678901234567::float8, '12.34'::money),
		(2, '2026-07-01 00:00:00+00', '2026-07-01',
		 '-5 days 12:00:00', '\xdeadbeef'::bytea,
		 -0.0000001::float8, '99.99'::money)`)

	hubSession := sessionPool(t, testutil.DSN(t, hub), map[string]string{
		"TimeZone":           "UTC",
		"DateStyle":          "ISO, MDY",
		"IntervalStyle":      "postgres",
		"extra_float_digits": "1",
		"bytea_output":       "hex",
		"lc_monetary":        "C",
	})
	nodeSession := sessionPool(t, testutil.DSN(t, node), map[string]string{
		"TimeZone":           "Asia/Jakarta",
		"DateStyle":          "SQL, DMY",
		"IntervalStyle":      "sql_standard",
		"extra_float_digits": "0",
		"bytea_output":       "escape",
		"lc_monetary":        "C",
	})

	if got := sessionSetting(t, hubSession, "TimeZone"); got != "UTC" {
		t.Fatalf("hub TimeZone = %q, want UTC", got)
	}
	if got := sessionSetting(t, nodeSession, "TimeZone"); got != "Asia/Jakarta" {
		t.Fatalf("node TimeZone = %q, want Asia/Jakarta", got)
	}
	hubRendered := renderedTimestamp(t, hubSession)
	nodeRendered := renderedTimestamp(t, nodeSession)
	if hubRendered == nodeRendered {
		t.Fatalf("test sessions render timestamptz identically (%s); session setup failed", hubRendered)
	}

	tables := []string{"public.tz_keys", "public.tz_values"}
	rep, err := verify.Compare(ctx, hubSession, nodeSession, verify.Options{
		Tables: tables,
		Ranges: 8,
	})
	if err != nil {
		t.Fatalf("Compare across differing session settings: %v", err)
	}
	if !rep.Equal() {
		t.Fatalf("Compare across differing session settings = %+v, want equal", rep)
	}
	wantRows := map[string]int64{"public.tz_keys": 4, "public.tz_values": 2}
	for _, tr := range rep.Tables {
		if tr.RowsA != wantRows[tr.Table] || tr.RowsB != wantRows[tr.Table] {
			t.Errorf("%s rows = %d/%d, want %d/%d", tr.Table, tr.RowsA, tr.RowsB,
				wantRows[tr.Table], wantRows[tr.Table])
		}
	}

	// A real change must still be reported, with the canonical UTC rendering
	// of the timestamptz primary key.
	if _, err := node.Exec(ctx,
		`UPDATE public.tz_values SET span = span + interval '1 second' WHERE id = 2`); err != nil {
		t.Fatalf("update tz_values: %v", err)
	}
	if _, err := node.Exec(ctx,
		`UPDATE public.tz_keys SET v = 'changed' WHERE at = '2026-01-02 03:04:05.123456+00'`); err != nil {
		t.Fatalf("update tz_keys: %v", err)
	}
	rep, err = verify.Compare(ctx, hubSession, nodeSession, verify.Options{
		Tables: tables,
		Ranges: 8,
	})
	if err != nil {
		t.Fatalf("Compare after real change: %v", err)
	}
	if rep.Equal() {
		t.Fatalf("Compare after real change = equal, want differences")
	}
	for _, tr := range rep.Tables {
		if tr.Equal || len(tr.Keys) != 1 || tr.Keys[0].Reason != verify.ReasonChanged {
			t.Errorf("%s report after change = %+v, want one changed key", tr.Table, tr)
			continue
		}
		switch tr.Table {
		case "public.tz_values":
			if !strings.Contains(string(tr.Keys[0].PK), `"id": 2`) {
				t.Errorf("tz_values changed key = %s, want id 2", tr.Keys[0].PK)
			}
		case "public.tz_keys":
			if !strings.Contains(string(tr.Keys[0].PK), "2026-01-02T03:04:05.123456+00:00") {
				t.Errorf("tz_keys changed key = %s, want canonical UTC timestamp", tr.Keys[0].PK)
			}
		}
	}
}
