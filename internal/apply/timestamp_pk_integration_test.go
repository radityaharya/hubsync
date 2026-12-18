//go:build integration

package apply_test

import (
	"testing"

	"hubsync/internal/apply"
)

// A key column whose jsonb text differs between sessions (timestamptz offsets,
// float8 digits) is still one key. The sequential path decodes the key and was
// always right; the collapse statements of the fast path, LWW and relay used to
// group by the text. Every case runs on both paths and must agree.

const (
	tsUTC   = "2026-01-01T00:00:00+00:00"
	tsPlus1 = "2026-01-01T01:00:00+01:00"
	tsTokyo = "2026-01-01T09:00:00+09:00"
)

func TestAdvTimestampPK_InsertThenUpdateSpelledDifferently(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.tsk (ts timestamptz PRIMARY KEY, v text)`)
			registerTable(t, pool, "app.tsk", "trading", "ts")
			a := advApplier(t, pool, p.force)
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, table: "app.tsk", op: "I", pk: `{"ts":"` + tsUTC + `"}`, row: `{"ts":"` + tsUTC + `","v":"a"}`},
				batchRow{c: 2, seq: 1, table: "app.tsk", op: "U", pk: `{"ts":"` + tsPlus1 + `"}`, row: `{"ts":"` + tsPlus1 + `","v":"b"}`},
				batchRow{c: 3, seq: 1, table: "app.tsk", op: "U", pk: `{"ts":"` + tsTokyo + `"}`, row: `{"ts":"` + tsTokyo + `","v":"c"}`})
			if got := advScalar(t, pool, `SELECT count(*)||':'||min(v) FROM app.tsk`); got != "1:c" {
				t.Fatalf("rows = %s, want the last change of the one key (1:c)", got)
			}
		})
	}
}

func TestAdvTimestampPK_DeleteThenInsertSpelledDifferently(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.tsk (ts timestamptz PRIMARY KEY, v text, w text DEFAULT 'dflt')`)
			registerTable(t, pool, "app.tsk", "trading", "ts")
			mustExec(t, pool, `INSERT INTO app.tsk (ts, v, w) VALUES ('2026-01-01T00:00:00Z', 'old', 'kept?')`)
			a := advApplier(t, pool, p.force)
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, table: "app.tsk", op: "D", pk: `{"ts":"` + tsPlus1 + `"}`, row: `{"ts":"` + tsPlus1 + `","v":"old"}`},
				batchRow{c: 2, seq: 1, table: "app.tsk", op: "I", pk: `{"ts":"` + tsUTC + `"}`, row: `{"ts":"` + tsUTC + `","v":"new"}`})
			if got := advScalar(t, pool, `SELECT count(*)||':'||min(v)||':'||min(w) FROM app.tsk`); got != "1:new:dflt" {
				t.Fatalf("rows = %s, want the row recreated from defaults (1:new:dflt)", got)
			}
		})
	}
}

func TestAdvTimestampPK_CompositeKeySpelledDifferently(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.tsc (site int, ts timestamptz, v text, PRIMARY KEY (site, ts))`)
			registerTable(t, pool, "app.tsc", "trading", "site", "ts")
			a := advApplier(t, pool, p.force)
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, table: "app.tsc", op: "I", pk: `{"site":1,"ts":"` + tsUTC + `"}`, row: `{"site":1,"ts":"` + tsUTC + `","v":"a"}`},
				batchRow{c: 1, seq: 2, table: "app.tsc", op: "I", pk: `{"site":2,"ts":"` + tsUTC + `"}`, row: `{"site":2,"ts":"` + tsUTC + `","v":"x"}`},
				batchRow{c: 2, seq: 1, table: "app.tsc", op: "U", pk: `{"site":1,"ts":"` + tsTokyo + `"}`, row: `{"site":1,"ts":"` + tsTokyo + `","v":"b"}`})
			if got := advScalar(t, pool, `SELECT string_agg(site||':'||v, ',' ORDER BY site) FROM app.tsc`); got != "1:b,2:x" {
				t.Fatalf("rows = %s, want 1:b,2:x", got)
			}
		})
	}
}

func TestAdvFloatPK_SpelledDifferently(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.fk (f float8 PRIMARY KEY, v text)`)
			registerTable(t, pool, "app.fk", "trading", "f")
			a := advApplier(t, pool, p.force)
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, table: "app.fk", op: "I", pk: `{"f":0.1}`, row: `{"f":0.1,"v":"a"}`},
				batchRow{c: 2, seq: 1, table: "app.fk", op: "U", pk: `{"f":0.10000000000000001}`, row: `{"f":0.10000000000000001,"v":"b"}`})
			if got := advScalar(t, pool, `SELECT count(*)||':'||min(v) FROM app.fk`); got != "1:b" {
				t.Fatalf("rows = %s, want 1:b", got)
			}
		})
	}
}

func TestAdvTimestampPK_LWWSpelledDifferently(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.tsl (ts timestamptz PRIMARY KEY, v text,
				updated_at timestamptz NOT NULL, updated_by text NOT NULL)`)
			registerTable(t, pool, "app.tsl", "trading", "ts")
			mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww) VALUES ('app.tsl','store','hub',true)`)
			a := advApplier(t, pool, p.force)
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, table: "app.tsl", op: "I", pk: `{"ts":"` + tsUTC + `"}`,
					row: `{"ts":"` + tsUTC + `","v":"old","updated_at":"2026-02-01T00:00:00Z","updated_by":"s1"}`},
				batchRow{c: 2, seq: 1, table: "app.tsl", op: "U", pk: `{"ts":"` + tsPlus1 + `"}`,
					row: `{"ts":"` + tsPlus1 + `","v":"new","updated_at":"2026-03-01T00:00:00Z","updated_by":"s2"}`})
			if got := advScalar(t, pool, `SELECT count(*)||':'||min(v)||':'||min(updated_by) FROM app.tsl`); got != "1:new:s2" {
				t.Fatalf("rows = %s, want the greater version of the one key (1:new:s2)", got)
			}
			// The older version arrives later under another spelling and loses.
			advMustApply(t, a,
				batchRow{c: 3, seq: 1, table: "app.tsl", op: "U", pk: `{"ts":"` + tsTokyo + `"}`,
					row: `{"ts":"` + tsTokyo + `","v":"stale","updated_at":"2026-01-15T00:00:00Z","updated_by":"s3"}`})
			if got := advScalar(t, pool, `SELECT count(*)||':'||min(v) FROM app.tsl`); got != "1:new" {
				t.Fatalf("after stale write = %s, want 1:new", got)
			}
		})
	}
}

func TestAdvTimestampPK_RelayCollapsesSpellings(t *testing.T) {
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.tsr (ts timestamptz PRIMARY KEY, v text)`)
			registerTable(t, pool, "app.tsr", "trading", "ts")
			addRelayRoute(t, pool, "app.tsr")
			addStoreToHubRoute(t, pool, "app.tsr")
			a := newApplier(t, pool, func(o *apply.Options) {
				o.Relay = true
				o.ForceSequential = p.force
			})
			advMustApply(t, a,
				batchRow{c: 1, seq: 1, origin: "store1", table: "app.tsr", op: "I", pk: `{"ts":"` + tsUTC + `"}`, row: `{"ts":"` + tsUTC + `","v":"a"}`},
				batchRow{c: 2, seq: 1, origin: "store1", table: "app.tsr", op: "U", pk: `{"ts":"` + tsPlus1 + `"}`, row: `{"ts":"` + tsPlus1 + `","v":"b"}`})
			if got := advScalar(t, pool, `SELECT count(*)||':'||min(op)||':'||min(row_data->>'v') FROM hs_outbox`); got != "1:U:b" {
				t.Fatalf("relayed rows = %s, want one collapsed update (1:U:b)", got)
			}
		})
	}
}
