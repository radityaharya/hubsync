//go:build integration

package apply_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
	"hubsync/internal/db"
	"hubsync/internal/testutil"
)

// applyPoolStandardStringsOff reopens the test database through a new pool
// whose connections inherit standard_conforming_strings=off from a
// database-level default.
func applyPoolStandardStringsOff(t *testing.T, base *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	var dbName string
	if err := base.QueryRow(ctx, `SELECT current_database()`).Scan(&dbName); err != nil {
		t.Fatalf("current_database: %v", err)
	}
	if _, err := base.Exec(ctx, `ALTER DATABASE `+pgx.Identifier{dbName}.Sanitize()+
		` SET standard_conforming_strings = 'off'`); err != nil {
		t.Fatalf("set database standard_conforming_strings: %v", err)
	}
	pool, err := db.NewPool(ctx, testutil.DSN(t, base), db.PoolOptions{})
	if err != nil {
		t.Fatalf("open off-default pool: %v", err)
	}
	t.Cleanup(pool.Close)
	var setting string
	if err := pool.QueryRow(ctx, `SHOW standard_conforming_strings`).Scan(&setting); err != nil {
		t.Fatalf("show standard_conforming_strings: %v", err)
	}
	if setting != "off" {
		t.Fatalf("standard_conforming_strings = %q, want off on new pool", setting)
	}
	return pool
}

// TestTAPPLY_StandardStringsOffBackslashColumn: generated fast/sequential
// upsert and delete SQL embeds column names as single-quoted string literals
// (fidelityColExpr / PKColExpr). With a session or database default of
// standard_conforming_strings=off, a legal identifier ending in a backslash
// parsed as an escaped quote and failed; the apply transaction must pin it on.
func TestTAPPLY_StandardStringsOffBackslashColumn(t *testing.T) {
	ctx := context.Background()
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			base := setupDB(t)
			mustExec(t, base, `CREATE TABLE app.bs_keys (
				"k\" text PRIMARY KEY, v text, j jsonb)`)
			registerTable(t, base, "app.bs_keys", "trading", `k\`)
			pool := applyPoolStandardStringsOff(t, base)
			a := newApplier(t, pool, func(o *apply.Options) { o.ForceSequential = p.force })

			steps := []struct {
				id       uuid.UUID
				op       string
				pk, row  string
				wantRows int
				wantV    string
			}{
				{id: batchID1, op: "I", pk: `{"k\\":"v1"}`, row: `{"k\\":"v1","v":"one","j":{"a":1}}`, wantRows: 1, wantV: "one"},
				{id: batchID2, op: "U", pk: `{"k\\":"v1"}`, row: `{"k\\":"v1","v":"two","j":{"a":2}}`, wantRows: 1, wantV: "two"},
				{id: batchID3, op: "D", pk: `{"k\\":"v1"}`, row: `{"k\\":"v1","v":"two","j":{"a":2}}`, wantRows: 0},
			}
			for i, step := range steps {
				c := int64(i + 1)
				body := encodeBatch(t, header(step.id, c-1, c, 1, 1),
					batchRow{c: c, seq: 1, table: "app.bs_keys", op: step.op, pk: step.pk, row: step.row})
				res, err := applyBatch(t, a, body)
				if err != nil || res != apply.Applied {
					t.Fatalf("step %d (%s) apply = (%q, %v), want applied", i+1, step.op, res, err)
				}
				if got := mustCount(t, pool, `SELECT count(*) FROM app.bs_keys`); got != step.wantRows {
					t.Fatalf("step %d (%s) rows = %d, want %d", i+1, step.op, got, step.wantRows)
				}
				if step.wantV != "" {
					var v string
					if err := pool.QueryRow(ctx, `SELECT v FROM app.bs_keys`).Scan(&v); err != nil {
						t.Fatalf("step %d read v: %v", i+1, err)
					}
					if v != step.wantV {
						t.Fatalf("step %d v = %q, want %q", i+1, v, step.wantV)
					}
				}
			}
		})
	}
}
