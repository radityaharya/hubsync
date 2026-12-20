//go:build integration

package apply_test

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

// The fast path updates existing rows and inserts the rest in two steps; the
// sequential path runs INSERT ... ON CONFLICT DO UPDATE. They must leave the
// same rows when the table has logic that tells the two apart: a BEFORE INSERT
// trigger (the upsert fires it for a row that already exists), a BEFORE UPDATE
// trigger that moves the key, and a CHECK on a key column that an equal but
// differently spelled key value fails.
func TestAdvSplitUpsert_MatchesOnConflictSemantics(t *testing.T) {
	cases := []struct {
		name  string
		ddl   []string
		table string
		first string
		next  string
		state string
	}{
		{
			name: "before_insert_trigger_fires_for_existing_row",
			ddl: []string{
				`CREATE TABLE app.su_ins (id int PRIMARY KEY, v text)`,
				`CREATE FUNCTION app.su_upper() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := upper(NEW.v); RETURN NEW; END $$`,
				`CREATE TRIGGER su_upper BEFORE INSERT ON app.su_ins FOR EACH ROW EXECUTE FUNCTION app.su_upper()`,
			},
			table: "app.su_ins",
			first: `{"id":1,"v":"a"}`,
			next:  `{"id":1,"v":"b"}`,
			state: `SELECT coalesce(string_agg(id || ':' || v, ',' ORDER BY id), '') FROM app.su_ins`,
		},
		{
			name: "before_update_trigger_moves_the_key",
			ddl: []string{
				`CREATE TABLE app.su_upd (id int PRIMARY KEY, v text)`,
				`CREATE FUNCTION app.su_move() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.id := OLD.id + 100; RETURN NEW; END $$`,
				`CREATE TRIGGER su_move BEFORE UPDATE ON app.su_upd FOR EACH ROW EXECUTE FUNCTION app.su_move()`,
			},
			table: "app.su_upd",
			first: `{"id":1,"v":"a"}`,
			next:  `{"id":1,"v":"b"}`,
			state: `SELECT coalesce(string_agg(id || ':' || v, ',' ORDER BY id), '') FROM app.su_upd`,
		},
		{
			name: "check_on_key_rejects_equal_spelling",
			ddl: []string{
				`CREATE TABLE app.su_chk (k numeric PRIMARY KEY CHECK (scale(k) = 1), v text)`,
			},
			table: "app.su_chk",
			first: `{"k":1.0,"v":"a"}`,
			next:  `{"k":1.00,"v":"b"}`,
			state: `SELECT coalesce(string_agg(k::text || ':' || v, ',' ORDER BY k), '') FROM app.su_chk`,
		},
		{
			name: "before_insert_trigger_on_a_partition",
			ddl: []string{
				`CREATE TABLE app.su_part (id int, v text, PRIMARY KEY (id)) PARTITION BY RANGE (id)`,
				`CREATE TABLE app.su_part_1 PARTITION OF app.su_part FOR VALUES FROM (0) TO (1000)`,
				`CREATE FUNCTION app.su_part_upper() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := upper(NEW.v); RETURN NEW; END $$`,
				`CREATE TRIGGER su_part_upper BEFORE INSERT ON app.su_part_1 FOR EACH ROW EXECUTE FUNCTION app.su_part_upper()`,
			},
			table: "app.su_part",
			first: `{"id":1,"v":"a"}`,
			next:  `{"id":1,"v":"b"}`,
			state: `SELECT coalesce(string_agg(id || ':' || v, ',' ORDER BY id), '') FROM app.su_part`,
		},
		{
			name: "check_on_a_column_generated_from_the_key",
			ddl: []string{
				`CREATE TABLE app.su_gen (k numeric PRIMARY KEY, s int GENERATED ALWAYS AS (scale(k)) STORED CHECK (s = 1), v text)`,
			},
			table: "app.su_gen",
			first: `{"k":1.0,"v":"a"}`,
			next:  `{"k":1.00,"v":"b"}`,
			state: `SELECT coalesce(string_agg(k::text || ':' || v, ',' ORDER BY k), '') FROM app.su_gen`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outcome := map[string]string{}
			for _, p := range advPaths {
				pool := setupDB(t)
				for _, q := range tc.ddl {
					mustExec(t, pool, q)
				}
				pkCol := "id"
				if tc.table == "app.su_chk" || tc.table == "app.su_gen" {
					pkCol = "k"
				}
				registerTable(t, pool, tc.table, "trading", pkCol)
				a := advApplier(t, pool, p.force)
				pk := func(row string) string {
					if pkCol == "k" {
						return map[string]string{`{"k":1.0,"v":"a"}`: `{"k":1.0}`, `{"k":1.00,"v":"b"}`: `{"k":1.00}`}[row]
					}
					return `{"id":1}`
				}
				advMustApply(t, a, batchRow{c: 1, seq: 1, table: tc.table, op: "I", pk: pk(tc.first), row: tc.first})
				res, err := advApply(t, a, batchRow{c: 2, seq: 1, table: tc.table, op: "U", pk: pk(tc.next), row: tc.next})
				outcome[p.name] = fmt.Sprintf("%s | %v | %s", res, err != nil, advScalar(t, pool, tc.state))
			}
			var ref string
			for i, p := range advPaths {
				if i == 0 {
					ref = outcome[p.name]
					continue
				}
				if outcome[p.name] != ref {
					t.Errorf("%s = %q, %s = %q: the two paths must leave the same rows", advPaths[0].name, ref, p.name, outcome[p.name])
				}
			}
			t.Logf("outcomes: %v", outcome)
		})
	}
}

// An AFTER row trigger sees the rows in the order the statement writes them:
// the upsert writes them in batch order, the split updates every existing row
// before it inserts any new one.
func TestAdvSplitUpsert_AfterTriggerSeesBatchOrder(t *testing.T) {
	var outcomes []string
	for _, p := range advPaths {
		pool := setupDB(t)
		mustExec(t, pool, `CREATE TABLE app.su_after (id int PRIMARY KEY, v text)`)
		mustExec(t, pool, `CREATE TABLE app.su_after_log (n serial, what text)`)
		mustExec(t, pool, `CREATE FUNCTION app.su_after_log() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO app.su_after_log (what) VALUES (TG_OP || ':' || NEW.id); RETURN NULL; END $$`)
		registerTable(t, pool, "app.su_after", "trading", "id")
		mustExec(t, pool, `CREATE TRIGGER su_after_ai AFTER INSERT OR UPDATE ON app.su_after FOR EACH ROW EXECUTE FUNCTION app.su_after_log()`)
		a := advApplier(t, pool, p.force)
		advMustApply(t, a, batchRow{c: 1, seq: 1, table: "app.su_after", op: "I", pk: `{"id":1}`, row: `{"id":1,"v":"a"}`})
		mustExec(t, pool, `TRUNCATE app.su_after_log`)
		advMustApply(t, a,
			batchRow{c: 2, seq: 1, table: "app.su_after", op: "I", pk: `{"id":2}`, row: `{"id":2,"v":"x"}`},
			batchRow{c: 3, seq: 1, table: "app.su_after", op: "U", pk: `{"id":1}`, row: `{"id":1,"v":"b"}`},
		)
		outcomes = append(outcomes, advScalar(t, pool, `SELECT string_agg(what, ',' ORDER BY n) FROM app.su_after_log`))
	}
	if outcomes[0] != outcomes[1] {
		t.Errorf("fast = %q, sequential = %q: an AFTER trigger must see the same order on both paths", outcomes[0], outcomes[1])
	}
}

// Hubsync's own capture trigger (an AFTER row trigger on every capturing table)
// must not turn the split off: it records each row on its own and does not care
// about the order. A relay hub's tables all carry it.
func TestAdvSplitUnsafe_CaptureTriggerAloneStaysSplittable(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.su_cap (id int PRIMARY KEY, v text)`)
	mustExec(t, pool, `CREATE TRIGGER hs_cap_su_cap AFTER INSERT OR UPDATE OR DELETE ON app.su_cap
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('trading', 'id')`)
	sqlText, err := os.ReadFile("../../sql/apply_split_unsafe.sql")
	if err != nil {
		t.Fatalf("read sql: %v", err)
	}
	if got := advScalar(t, pool, "SELECT x::text FROM ("+strings.NewReplacer("$1", "'app'", "$2", "'su_cap'").Replace(string(sqlText))+"\n) x(x)"); got != "false" {
		t.Fatalf("split unsafe = %s for a table with only the capture trigger, want false", got)
	}
}
