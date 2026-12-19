//go:build integration

package apply_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/apply"
)

func setupLWWRelayTable(t *testing.T, createSQL, table string) *pgxpool.Pool {
	t.Helper()
	pool := setupDB(t)
	mustExec(t, pool, createSQL)
	registerTable(t, pool, table, "trading", "id")
	mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww) VALUES ($1, 'store', 'hub', true)`, table)
	mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww) VALUES ($1, 'store', 'store', true)`, table)
	return pool
}

func newRelayApplier(t *testing.T, pool *pgxpool.Pool, force bool) *apply.Applier {
	t.Helper()
	return newApplier(t, pool, func(o *apply.Options) {
		o.Relay = true
		o.ForceSequential = force
	})
}

func TestApply_RelayLWW_RollingSchemaDefaultOmitted(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupLWWRelayTable(t, `CREATE TABLE app.lww_roll (
				id text PRIMARY KEY,
				val text,
				updated_at timestamptz NOT NULL,
				updated_by text NOT NULL
			)`, "app.lww_roll")
			// Simulate rolling schema upgrade on the hub: column added with DEFAULT.
			mustExec(t, pool, `ALTER TABLE app.lww_roll ADD COLUMN extra text NOT NULL DEFAULT 'hub-default'`)
			// Seed an older row so we verify winning UPDATE as well as winning INSERT.
			mustExec(t, pool, `INSERT INTO app.lww_roll (id, val, updated_at, updated_by)
				VALUES ('r1', 'old', '2026-01-01T00:00:00Z', 'store2')`)

			a := newRelayApplier(t, pool, p.force)
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, origin: "store1", table: "app.lww_roll", op: "U",
					pk:  `{"id":"r1"}`,
					row: `{"id":"r1","val":"new","updated_at":"2026-01-02T00:00:00Z","updated_by":"store1"}`},
				batchRow{c: 1, seq: 2, origin: "store1", table: "app.lww_roll", op: "I",
					pk:  `{"id":"r2"}`,
					row: `{"id":"r2","val":"fresh","updated_at":"2026-01-02T00:00:00Z","updated_by":"store1"}`})

			for _, id := range []string{"r1", "r2"} {
				origin := advScalar(t, pool, `SELECT origin FROM hs_outbox WHERE table_name = 'app.lww_roll' AND pk->>'id' = $1`, id)
				if origin != "store1" {
					t.Errorf("id=%s relayed origin = %q, want store1", id, origin)
				}
				extra := advScalar(t, pool, `SELECT row_data->>'extra' FROM hs_outbox WHERE table_name = 'app.lww_roll' AND pk->>'id' = $1`, id)
				if extra != "hub-default" {
					t.Errorf("id=%s relayed row_data->>'extra' = %q, want hub-default", id, extra)
				}
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM hs_outbox WHERE table_name = 'app.lww_roll'`); got != 2 {
				t.Fatalf("hs_outbox rows = %d, want 2", got)
			}
		})
	}
}

func TestApply_RelayLWW_GeneratedStoredColumn(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupLWWRelayTable(t, `CREATE TABLE app.lww_gen (
				id text PRIMARY KEY,
				a int NOT NULL,
				b int GENERATED ALWAYS AS (a * 2) STORED,
				updated_at timestamptz NOT NULL,
				updated_by text NOT NULL
			)`, "app.lww_gen")
			mustExec(t, pool, `INSERT INTO app.lww_gen (id, a, updated_at, updated_by)
				VALUES ('g1', 1, '2026-01-01T00:00:00Z', 'store2')`)

			a := newRelayApplier(t, pool, p.force)
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, origin: "store1", table: "app.lww_gen", op: "U",
					pk:  `{"id":"g1"}`,
					row: `{"id":"g1","a":5,"updated_at":"2026-01-02T00:00:00Z","updated_by":"store1"}`},
				batchRow{c: 1, seq: 2, origin: "store1", table: "app.lww_gen", op: "I",
					pk:  `{"id":"g2"}`,
					row: `{"id":"g2","a":7,"updated_at":"2026-01-02T00:00:00Z","updated_by":"store1"}`})

			for _, tc := range []struct {
				id   string
				want string
			}{{"g1", "10"}, {"g2", "14"}} {
				origin := advScalar(t, pool, `SELECT origin FROM hs_outbox WHERE table_name = 'app.lww_gen' AND pk->>'id' = $1`, tc.id)
				if origin != "store1" {
					t.Errorf("id=%s relayed origin = %q, want store1", tc.id, origin)
				}
				b := advScalar(t, pool, `SELECT row_data->>'b' FROM hs_outbox WHERE table_name = 'app.lww_gen' AND pk->>'id' = $1`, tc.id)
				if b != tc.want {
					t.Errorf("id=%s relayed row_data->>'b' = %q, want %s", tc.id, b, tc.want)
				}
			}
		})
	}
}

func TestApply_RelayLWW_GeneratedIdentityColumnOmitted(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupLWWRelayTable(t, `CREATE TABLE app.lww_ident (
				id text PRIMARY KEY,
				seq_no int GENERATED ALWAYS AS IDENTITY,
				val text,
				updated_at timestamptz NOT NULL,
				updated_by text NOT NULL
			)`, "app.lww_ident")
			mustExec(t, pool, `INSERT INTO app.lww_ident (id, val, updated_at, updated_by)
				VALUES ('i1', 'old', '2026-01-01T00:00:00Z', 'store2')`)

			a := newRelayApplier(t, pool, p.force)
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, origin: "store1", table: "app.lww_ident", op: "U",
					pk:  `{"id":"i1"}`,
					row: `{"id":"i1","val":"new","updated_at":"2026-01-02T00:00:00Z","updated_by":"store1"}`},
				batchRow{c: 1, seq: 2, origin: "store1", table: "app.lww_ident", op: "I",
					pk:  `{"id":"i2"}`,
					row: `{"id":"i2","val":"fresh","updated_at":"2026-01-02T00:00:00Z","updated_by":"store1"}`})

			for _, id := range []string{"i1", "i2"} {
				origin := advScalar(t, pool, `SELECT origin FROM hs_outbox WHERE table_name = 'app.lww_ident' AND pk->>'id' = $1`, id)
				if origin != "store1" {
					t.Errorf("id=%s relayed origin = %q, want store1", id, origin)
				}
				seqNo := advScalar(t, pool, `SELECT row_data->>'seq_no' FROM hs_outbox WHERE table_name = 'app.lww_ident' AND pk->>'id' = $1`, id)
				if seqNo == "<NULL>" || seqNo == "" {
					t.Errorf("id=%s relayed row_data->>'seq_no' = %q, want generated integer", id, seqNo)
				}
			}
		})
	}
}

func TestApply_RelayLWW_SameVersionTieRelaysHubWinner(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupLWWRelayTable(t, `CREATE TABLE app.lww_tie (
				id text PRIMARY KEY,
				val text,
				updated_at timestamptz NOT NULL,
				updated_by text NOT NULL
			)`, "app.lww_tie")
			mustExec(t, pool, `INSERT INTO app.lww_tie (id, val, updated_at, updated_by) VALUES
				('t1', 'hub-val', '2026-01-02T00:00:00Z', 'store1'),
				('t2', 'hub-nonnull', '2026-01-02T00:00:00Z', 'store1')`)

			a := newRelayApplier(t, pool, p.force)
			advMustApply(t, a,
				// Same version, different non-null writable column.
				batchRow{c: 1, seq: 1, origin: "store1", table: "app.lww_tie", op: "U",
					pk:  `{"id":"t1"}`,
					row: `{"id":"t1","val":"spoke-val","updated_at":"2026-01-02T00:00:00Z","updated_by":"store1"}`},
				// Same version, explicit JSON null vs hub non-null.
				batchRow{c: 1, seq: 2, origin: "store1", table: "app.lww_tie", op: "U",
					pk:  `{"id":"t2"}`,
					row: `{"id":"t2","val":null,"updated_at":"2026-01-02T00:00:00Z","updated_by":"store1"}`})

			origin1 := advScalar(t, pool, `SELECT origin FROM hs_outbox WHERE table_name = 'app.lww_tie' AND pk->>'id' = 't1'`)
			if origin1 != "hub" {
				t.Errorf("t1 (different val) relayed origin = %q, want hub", origin1)
			}
			val1 := advScalar(t, pool, `SELECT row_data->>'val' FROM hs_outbox WHERE table_name = 'app.lww_tie' AND pk->>'id' = 't1'`)
			if val1 != "hub-val" {
				t.Errorf("t1 relayed row_data->>'val' = %q, want hub-val", val1)
			}

			origin2 := advScalar(t, pool, `SELECT origin FROM hs_outbox WHERE table_name = 'app.lww_tie' AND pk->>'id' = 't2'`)
			if origin2 != "hub" {
				t.Errorf("t2 (explicit null) relayed origin = %q, want hub", origin2)
			}
			val2 := advScalar(t, pool, `SELECT row_data->>'val' FROM hs_outbox WHERE table_name = 'app.lww_tie' AND pk->>'id' = 't2'`)
			if val2 != "hub-nonnull" {
				t.Errorf("t2 relayed row_data->>'val' = %q, want hub-nonnull", val2)
			}
		})
	}
}
