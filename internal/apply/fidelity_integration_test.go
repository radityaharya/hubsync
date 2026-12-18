//go:build integration

package apply_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"hubsync/internal/apply"

	"github.com/jackc/pgx/v5/pgxpool"
)

func fidelityKey(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var key string
	if err := pool.QueryRow(context.Background(), `SELECT hs_fx_key()`).Scan(&key); err != nil {
		t.Fatalf("hs_fx_key: %v", err)
	}
	return key
}

// TestTAPPLY_FidelityBothPaths: D-037 item 3 receive side. A marker row (scalar
// jsonb JSON null, jsonb[] element 'null', float -0, XML declaration) applies
// to the exact values on both the fast and sequential paths, while rows
// without the marker (an old agent's batch) still apply.
func TestTAPPLY_FidelityBothPaths(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		forceSeq bool
		wantPath string
	}{
		{name: "fast", forceSeq: false, wantPath: "fast"},
		{name: "sequential", forceSeq: true, wantPath: "sequential"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.fidelity (
				id int PRIMARY KEY, j jsonb, ja jsonb[], f8 float8, f4 float4, x xml, note text)`)
			registerTable(t, pool, "app.fidelity", "trading", "id")
			key := fidelityKey(t, pool)
			keyJSON := strconv.Quote(key)

			row1 := fmt.Sprintf(`{"id":1,"j":null,"ja":"{\"null\"}","f8":"-0","f4":"-0","x":"<?xml version=\"1.0\"?><r>&amp;</r>","note":"marker",%s:{"j":"null"}}`, keyJSON)
			row2 := `{"id":2,"j":{"a":1},"ja":[],"f8":0,"f4":0,"x":"<r/>","note":"old-format"}`
			row3 := `{"id":3,"j":null,"ja":[],"f8":0,"f4":0,"x":"<r/>","note":"old-null"}`
			a := newApplier(t, pool, func(o *apply.Options) { o.ForceSequential = tc.forceSeq })
			body := encodeBatch(t, header(batchID1, 0, 1, 1, 3),
				batchRow{c: 1, seq: 1, table: "app.fidelity", op: "I", pk: `{"id":1}`, row: row1},
				batchRow{c: 1, seq: 2, table: "app.fidelity", op: "I", pk: `{"id":2}`, row: row2},
				batchRow{c: 1, seq: 3, table: "app.fidelity", op: "I", pk: `{"id":3}`, row: row3})
			res, err := applyBatch(t, a, body)
			if err != nil || res != apply.Applied {
				t.Fatalf("apply batch1 = (%q, %v), want applied", res, err)
			}
			if got := a.LastPath(); got != tc.wantPath {
				t.Errorf("path = %q, want %q (marker key must not split key sets)", got, tc.wantPath)
			}
			var (
				jIsNull       bool
				jType, jText  string
				ja, f8, f4, x string
				note          string
			)
			if err := pool.QueryRow(ctx, `SELECT j IS NULL, jsonb_typeof(j), j::text, ja::text, f8::text, f4::text, x::text, note
				FROM app.fidelity WHERE id = 1`).Scan(&jIsNull, &jType, &jText, &ja, &f8, &f4, &x, &note); err != nil {
				t.Fatalf("read row 1: %v", err)
			}
			if jIsNull || jType != "null" || jText != "null" {
				t.Errorf("row 1 j = isNull=%v type=%q text=%q, want JSON null literal", jIsNull, jType, jText)
			}
			if ja != `{"null"}` {
				t.Errorf("row 1 ja = %q, want {\"null\"}", ja)
			}
			if f8 != "-0" || f4 != "-0" {
				t.Errorf("row 1 floats f8=%q f4=%q, want -0", f8, f4)
			}
			if x != `<?xml version="1.0"?><r>&amp;</r>` {
				t.Errorf("row 1 x = %q, want declaration preserved", x)
			}
			if note != "marker" {
				t.Errorf("row 1 note = %q", note)
			}
			// Old-format row without a marker still applies; a JSON null without
			// the marker keeps the old meaning (SQL NULL).
			var oldNote string
			var oldJIsNull bool
			if err := pool.QueryRow(ctx, `SELECT note, j IS NULL FROM app.fidelity WHERE id = 2`).Scan(&oldNote, &oldJIsNull); err != nil || oldNote != "old-format" || oldJIsNull {
				t.Errorf("old-format row 2 = note %q jIsNull %v err %v", oldNote, oldJIsNull, err)
			}
			var oldNullIsNull bool
			if err := pool.QueryRow(ctx, `SELECT j IS NULL FROM app.fidelity WHERE id = 3`).Scan(&oldNullIsNull); err != nil || !oldNullIsNull {
				t.Errorf("old-format row 3 jIsNull = %v err %v, want true", oldNullIsNull, err)
			}

			// Update with a marker also produces the JSON null literal.
			upd := fmt.Sprintf(`{"id":1,"j":null,"ja":"{\"null\"}","f8":"-0","f4":"-0","x":"<?xml version=\"1.0\"?><r>&amp;</r>","note":"updated",%s:{"j":"null"}}`, keyJSON)
			body2 := encodeBatch(t, header(batchID2, 1, 2, 1, 1),
				batchRow{c: 2, seq: 1, table: "app.fidelity", op: "U", pk: `{"id":1}`, row: upd})
			if res, err := applyBatch(t, a, body2); err != nil || res != apply.Applied {
				t.Fatalf("apply update = (%q, %v), want applied", res, err)
			}
			if err := pool.QueryRow(ctx, `SELECT jsonb_typeof(j), note FROM app.fidelity WHERE id = 1`).Scan(&jType, &note); err != nil {
				t.Fatalf("read updated row: %v", err)
			}
			if jType != "null" || note != "updated" {
				t.Errorf("updated row = type %q note %q, want null/updated", jType, note)
			}
		})
	}
}

// TestTAPPLY_OldFormatBatchApplies: a batch written by an old agent has no
// fidelity marker at all; a new hub must still apply it unchanged on both
// paths (backward compatibility, D-037 item 3).
func TestTAPPLY_OldFormatBatchApplies(t *testing.T) {
	for _, tc := range []struct {
		name     string
		forceSeq bool
	}{
		{name: "fast", forceSeq: false},
		{name: "sequential", forceSeq: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.oldfmt (id int PRIMARY KEY, j jsonb, f8 float8, note text)`)
			registerTable(t, pool, "app.oldfmt", "trading", "id")
			a := newApplier(t, pool, func(o *apply.Options) { o.ForceSequential = tc.forceSeq })
			body := encodeBatch(t, header(batchID1, 0, 1, 1, 2),
				batchRow{c: 1, seq: 1, table: "app.oldfmt", op: "I", pk: `{"id":1}`, row: `{"id":1,"j":{"a":1},"f8":0,"note":"old"}`},
				batchRow{c: 1, seq: 2, table: "app.oldfmt", op: "I", pk: `{"id":2}`, row: `{"id":2,"j":null,"f8":0,"note":"old-null"}`})
			if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
				t.Fatalf("old-format batch = (%q, %v), want applied", res, err)
			}
			var note string
			var jText string
			if err := pool.QueryRow(context.Background(), `SELECT note, j::text FROM app.oldfmt WHERE id = 1`).Scan(&note, &jText); err != nil || note != "old" || jText != `{"a": 1}` {
				t.Errorf("row 1 = note %q j %q err %v", note, jText, err)
			}
			var isNull bool
			if err := pool.QueryRow(context.Background(), `SELECT j IS NULL FROM app.oldfmt WHERE id = 2`).Scan(&isNull); err != nil || !isNull {
				t.Errorf("old-format JSON null without marker: j IS NULL = %v err %v, want true (old meaning)", isNull, err)
			}
		})
	}
}

// TestTAPPLY_FidelityLWW: the marker is applied inside the LWW upsert, so an
// incoming win sets JSON null, an incoming loss leaves the local row alone,
// and a tie keeps the local SQL NULL.
func TestTAPPLY_FidelityLWW(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		forceSeq bool
	}{{"fast", false}, {"sequential", true}} {
		t.Run(tc.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.fxlww (
				id int PRIMARY KEY, j jsonb, updated_at timestamptz NOT NULL, updated_by text NOT NULL)`)
			registerTable(t, pool, "app.fxlww", "trading", "id")
			mustExec(t, pool, `INSERT INTO hs_route (table_name, from_group, to_group, lww)
				VALUES ('app.fxlww', 'store', 'hub', true)`)
			mustExec(t, pool, `INSERT INTO app.fxlww VALUES
				(2, '{"local":2}'::jsonb, '2026-01-01 00:00:02+00', 'a'),
				(3, NULL, '2026-01-01 00:00:02+00', 'a')`)
			key := fidelityKey(t, pool)
			keyJSON := strconv.Quote(key)
			mk := func(id int, at, by string) string {
				return fmt.Sprintf(`{"id":%d,"j":null,"updated_at":%q,"updated_by":%q,%s:{"j":"null"}}`,
					id, at, by, keyJSON)
			}
			a := newApplier(t, pool, func(o *apply.Options) { o.ForceSequential = tc.forceSeq })
			body := encodeBatch(t, header(batchID1, 0, 1, 1, 4),
				batchRow{c: 1, seq: 1, table: "app.fxlww", op: "I", pk: `{"id":1}`, row: mk(1, "2026-01-01T00:00:03Z", "a")},
				batchRow{c: 1, seq: 2, table: "app.fxlww", op: "U", pk: `{"id":2}`, row: mk(2, "2026-01-01T00:00:01Z", "a")},
				batchRow{c: 1, seq: 3, table: "app.fxlww", op: "U", pk: `{"id":3}`, row: mk(3, "2026-01-01T00:00:02Z", "a")},
				batchRow{c: 1, seq: 4, table: "app.fxlww", op: "I", pk: `{"id":4}`, row: mk(4, "2026-01-01T00:00:03Z", "b")})
			if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
				t.Fatalf("apply = (%q, %v), want applied", res, err)
			}
			var typ string
			if err := pool.QueryRow(ctx, `SELECT jsonb_typeof(j) FROM app.fxlww WHERE id = 1`).Scan(&typ); err != nil || typ != "null" {
				t.Errorf("new row 1 j type = %q err %v, want null", typ, err)
			}
			if err := pool.QueryRow(ctx, `SELECT j::text FROM app.fxlww WHERE id = 2`).Scan(&typ); err != nil || !strings.Contains(typ, "local") {
				t.Errorf("losing row 2 j = %q err %v, want local value", typ, err)
			}
			var isNull bool
			if err := pool.QueryRow(ctx, `SELECT j IS NULL FROM app.fxlww WHERE id = 3`).Scan(&isNull); err != nil || !isNull {
				t.Errorf("tie row 3 j is SQL null = %v err %v, want true", isNull, err)
			}
			if err := pool.QueryRow(ctx, `SELECT jsonb_typeof(j) FROM app.fxlww WHERE id = 4`).Scan(&typ); err != nil || typ != "null" {
				t.Errorf("new row 4 j type = %q err %v, want null", typ, err)
			}
		})
	}
}

// TestTAPPLY_FidelityDeleteRowDataWithMarkerBothPaths: capture now emits the
// value-fidelity marker and inline replacements in DELETE row_data as well as
// in INSERT/UPDATE rows. The apply paths validate columns on the whole staged
// row but delete by pk, so a delete carrying the marker must apply cleanly on
// both paths and remove the row (row_data is used for filters/origin, not
// upsert).
func TestTAPPLY_FidelityDeleteRowDataWithMarkerBothPaths(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		forceSeq bool
		wantPath string
	}{
		{name: "fast", forceSeq: false, wantPath: "fast"},
		{name: "sequential", forceSeq: true, wantPath: "sequential"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.fidelity_del (
				id int PRIMARY KEY, j jsonb, f8 float8, x xml)`)
			registerTable(t, pool, "app.fidelity_del", "trading", "id")
			key := fidelityKey(t, pool)
			row := fmt.Sprintf(`{"id":1,"j":null,"f8":"-0","x":"<?xml version=\"1.0\"?><r/>",%s:{"j":"null"}}`, strconv.Quote(key))
			a := newApplier(t, pool, func(o *apply.Options) { o.ForceSequential = tc.forceSeq })
			body := encodeBatch(t, header(batchID1, 0, 1, 1, 1),
				batchRow{c: 1, seq: 1, table: "app.fidelity_del", op: "I", pk: `{"id":1}`, row: row})
			if res, err := applyBatch(t, a, body); err != nil || res != apply.Applied {
				t.Fatalf("apply insert = (%q, %v), want applied", res, err)
			}
			if got := a.LastPath(); got != tc.wantPath {
				t.Errorf("insert path = %q, want %q", got, tc.wantPath)
			}
			del := encodeBatch(t, header(batchID2, 1, 2, 1, 1),
				batchRow{c: 2, seq: 1, table: "app.fidelity_del", op: "D", pk: `{"id":1}`, row: row})
			if res, err := applyBatch(t, a, del); err != nil || res != apply.Applied {
				t.Fatalf("apply delete with fidelity marker = (%q, %v), want applied", res, err)
			}
			if got := a.LastPath(); got != tc.wantPath {
				t.Errorf("delete path = %q, want %q", got, tc.wantPath)
			}
			var n int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM app.fidelity_del`).Scan(&n); err != nil {
				t.Fatalf("count rows: %v", err)
			}
			if n != 0 {
				t.Errorf("rows after delete = %d, want 0", n)
			}
		})
	}
}
