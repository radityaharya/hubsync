//go:build integration

package chaos

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/admin"
	"hubsync/internal/syncconf"
)

func yq(s string) string {
	return `"` + strings.ReplaceAll(strings.ReplaceAll(s, `\`, `\\`), `"`, `\"`) + `"`
}

// syncYAMLFor writes a sync.yaml whose keys are YAML-quoted, one channel.
func syncYAMLFor(mode string, tables ...string) string {
	var b strings.Builder
	b.WriteString("version: 1\nchannels:\n  trading:\n    priority: 20\ntables:\n")
	qs := make([]string, len(tables))
	for i, tb := range tables {
		qs[i] = yq(tb)
		fmt.Fprintf(&b, "  %s:\n    channel: trading\n    capture: %s\n", qs[i], mode)
	}
	b.WriteString("routes:\n  - tables: [" + strings.Join(qs, ", ") + "]\n    flows: [store->hub]\n")
	return b.String()
}

func ident(schema, name string) string { return pgx.Identifier{schema, name}.Sanitize() }

type tableName struct{ schema, rel string }

func (n tableName) canon() string { return n.schema + "." + n.rel }

func TestChaosHostileIdentifiers(t *testing.T) {
	t.Parallel()
	names := []tableName{
		{"public", "Mixed Case"},
		{"public", "with space"},
		{"public", "ünï😀code"},
		{"public", "select"},
		{"public", "user"},
		{"public", "order"},
		{"public", "table"},
		{"public", "UPPER"},
		{"public", "a'b"},
		{"public", `back\slash`},
		{"public", "a,b"},
		{"public", "$dollar"},
		{"public", strings.Repeat("x", 63)},
		{"my schema", "t"},
		{"Select", "From"},
		{"схема", "таблица"},
	}
	for _, mode := range []string{"row", "statement"} {
		for _, n := range names {
			t.Run(mode+"/"+n.canon(), func(t *testing.T) {
				t.Parallel()
				r := newRig(t, 1)
				if n.schema != "public" {
					r.ddl(`CREATE SCHEMA ` + pgx.Identifier{n.schema}.Sanitize())
				}
				r.ddl(`CREATE TABLE ` + ident(n.schema, n.rel) + ` (
					"Mixed Col" int NOT NULL, "select" text, "ünï" text, "with space" jsonb, "a'b" int, "a,b" int, "$d" int, "x.y" int, "q""uote" int,
					"cnt" int, "new_rows" int, "old_rows" int, "NEW" int, "OLD" int, "channel" text, "seq" int,
					PRIMARY KEY ("Mixed Col", "select"))`)
				r.applySync(syncYAMLFor(mode, n.canon()))
				if got := queryStr(t, r.hub.Pool, `SELECT table_name FROM hs_table`); got != n.canon() {
					t.Fatalf("hs_table.table_name = %q, want canonical %q", got, n.canon())
				}
				sp := r.spoke().Pool
				tbl := ident(n.schema, n.rel)
				mustExec(t, sp, `INSERT INTO `+tbl+` VALUES (1,'a','😀','{"k":1}',1,2,3,4,5,6,7,8,9,10,'c',11),(2,'b',NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL),(3,'c','x','[]',1,1,1,1,1,1,1,1,1,1,'z',1)`)
				r.converge(40*time.Second, verifyOpts{})
				mustExec(t, sp, `UPDATE `+tbl+` SET "ünï" = 'upd', "x.y" = 99 WHERE "Mixed Col" <= 2`)
				mustExec(t, sp, `DELETE FROM `+tbl+` WHERE "Mixed Col" = 3`)
				r.converge(40*time.Second, verifyOpts{})
				r.waitStrict(10*time.Second, tbl, `"Mixed Col"`)
				r.assertNothingStuck()
				// the hub outbox must carry the canonical unquoted name
				if q := queryStr(t, sp, `SELECT string_agg(DISTINCT table_name, ',') FROM hs_outbox`); q != n.canon() {
					t.Fatalf("hs_outbox.table_name = %q, want %q", q, n.canon())
				}
			})
		}
	}
}

// A column named like the statement-mode transition alias (n on insert and
// update, o on update and delete): the generated trigger runs to_jsonb(n),
// which PostgreSQL resolves to the column, not the row.
func TestChaosColumnNamedLikeTransitionAlias(t *testing.T) {
	t.Parallel()
	for _, col := range []string{"n", "o"} {
		for _, mode := range []string{"row", "statement"} {
			t.Run(mode+"/column_"+col, func(t *testing.T) {
				t.Parallel()
				if mode == "statement" {
					if col == "n" {
						bug(t, "statement-mode capture of a table with a column named n: the INSERT trigger runs to_jsonb(n), which binds the column and not the transition row, so hs_outbox.row_data holds a scalar; the push then loops forever with 'wire: row payload must be a JSON object', the batch stays 'sent' with attempts=0 (never failed, never blocked), nothing reaches the hub, and 'capture install' does not reject the table")
					} else {
						bug(t, "statement-mode capture of a table with a column named o: the INSERT syncs, but the application's own UPDATE is rejected by the capture trigger with 'column reference \"o\" is ambiguous (SQLSTATE 42702)' (JOIN old_rows o clashes with the column), and 'capture install' does not reject the table")
					}
				}
				r := newRig(t, 1)
				r.ddl(`CREATE TABLE public.hv (id int PRIMARY KEY, ` + col + ` int, v text)`)
				r.applySync(syncYAML(mode, "public.hv"))
				sp := r.spoke().Pool
				mustExec(t, sp, `INSERT INTO public.hv VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')`)
				r.converge(30*time.Second, verifyOpts{})
				mustExec(t, sp, `UPDATE public.hv SET v = 'u', `+col+` = `+col+` + 1 WHERE id < 3`)
				mustExec(t, sp, `DELETE FROM public.hv WHERE id = 3`)
				r.converge(30*time.Second, verifyOpts{})
				r.assertNothingStuck()
			})
		}
	}
}

// Names the canonical spelling cannot carry are rejected with a clear error
// by sync.yaml parsing, admin plan/apply and capture install, never a crash.
func TestChaosRejectedIdentifiers(t *testing.T) {
	t.Parallel()
	type rej struct {
		desc, schema, rel string
		wantParts         []string // substrings every error must contain
		noInstall         bool     // capture install has no rule for it (only sync.yaml rejects)
	}
	cases := []rej{
		{"dot in table", "public", "a.b", []string{"dot"}, false},
		{"dot in schema", "my.schema", "t", []string{"dot"}, false},
		{"double quote in table", "public", `a"b`, []string{"double quote"}, false},
		{"double quote in schema", `s"q`, "t", []string{"double quote"}, false},
		{"only a quote", "public", `"`, []string{"double quote"}, false},
		{"dot and quote", "public", `a."b`, []string{"double quote"}, false},
		{"control character in table", "public", "tab\tname", []string{"control character"}, true},
	}
	r := newRig(t, 1)
	for _, c := range cases {
		t.Run(c.desc, func(t *testing.T) {
			canon := c.schema + "." + c.rel

			// 1. sync.yaml: Parse (what admin plan and apply run first)
			_, err := syncconf.Parse([]byte(syncYAMLFor("row", canon)))
			if err == nil {
				t.Fatalf("syncconf.Parse accepted %q", canon)
			}
			for _, w := range c.wantParts {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("Parse error for %q lacks %q: %v", canon, w, err)
				}
			}
			if !strings.Contains(err.Error(), canon) && !strings.Contains(err.Error(), fmt.Sprintf("%q", canon)) {
				t.Errorf("Parse error does not name the table %q: %v", canon, err)
			}

			// 2. a real table with that name exists and was hand-registered in
			// hs_table: capture install must refuse it with the same clarity.
			if c.schema != "public" {
				mustExec(t, r.spoke().Pool, `CREATE SCHEMA IF NOT EXISTS `+pgx.Identifier{c.schema}.Sanitize())
			}
			mustExec(t, r.spoke().Pool, `CREATE TABLE IF NOT EXISTS `+ident(c.schema, c.rel)+` (id int PRIMARY KEY)`)
			mustExec(t, r.spoke().Pool, `INSERT INTO hs_channel (channel) VALUES ('trading') ON CONFLICT DO NOTHING`)
			mustExec(t, r.spoke().Pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES ($1, 'trading', 'row', ARRAY['id'])`, canon)
			err = admin.NewCaptureInstaller(r.spoke().Pool).Install(ctxBG(), canon)
			if c.noInstall {
				t.Logf("Parse: %v", firstLine(syncErr(canon)))
				t.Logf("capture install of %q (no rule, not rejected): %v", canon, err)
				_ = admin.NewCaptureInstaller(r.spoke().Pool).Remove(ctxBG(), canon)
				mustExec(t, r.spoke().Pool, `DELETE FROM hs_table WHERE table_name = $1`, canon)
				return
			}
			if err == nil {
				t.Fatalf("capture install accepted %q", canon)
			}
			for _, w := range c.wantParts {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("capture install error for %q lacks %q: %v", canon, w, err)
				}
			}
			t.Logf("Parse: %v", firstLine(syncErr(canon)))
			t.Logf("capture install: %v", err)
			mustExec(t, r.spoke().Pool, `DELETE FROM hs_table WHERE table_name = $1`, canon)
		})
	}
	t.Run("capture_install_all_survives_a_bad_row", func(t *testing.T) {
		sp := r.spoke().Pool
		mustExec(t, sp, `CREATE TABLE public.ok_one (id int PRIMARY KEY)`)
		mustExec(t, sp, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES ('public.ok_one','trading','row',ARRAY['id']), ('public.a.b','trading','row',ARRAY['id'])`)
		// --all: Install per table; the bad one must fail with an error, not panic
		inst := admin.NewCaptureInstaller(sp)
		if err := inst.Install(ctxBG(), "public.a.b"); err == nil {
			t.Fatal("install public.a.b succeeded")
		}
		if err := inst.Install(ctxBG(), "public.ok_one"); err != nil {
			t.Fatalf("install of a good table after a bad one: %v", err)
		}
		if _, err := inst.Verify(ctxBG()); err != nil {
			t.Logf("capture verify with a hand-inserted bad hs_table row: %v", err)
		}
	})
	t.Run("plan_and_apply_reject_with_error", func(t *testing.T) {
		f, err := syncconf.Parse([]byte(syncYAMLFor("row", "public.a.b")))
		if f != nil || err == nil {
			t.Fatalf("Parse: f=%v err=%v", f, err)
		}
		// Plan/Apply take a *File; Parse refuses to make one, so there is
		// nothing to plan. A File built by hand is still validated.
		hand := &syncconf.File{Version: 1,
			Channels: map[string]syncconf.ChannelSpec{"trading": {}},
			Tables:   map[string]syncconf.TableSpec{`public."x"`: {Channel: "trading", Capture: "row"}},
			Routes:   []syncconf.RouteSpec{{Tables: []string{`public."x"`}, Flows: []syncconf.Flow{"store->hub"}}}}
		if _, err := admin.Plan(ctxBG(), r.hub.Pool, hand); err == nil || !strings.Contains(err.Error(), "double quote") {
			t.Fatalf("Plan with hand-built bad file: %v", err)
		}
		if _, err := admin.Apply(ctxBG(), r.hub.Pool, hand, admin.ApplyOptions{Confirm: true}); err == nil || !strings.Contains(err.Error(), "double quote") {
			t.Fatalf("Apply with hand-built bad file: %v", err)
		}
	})
}

func syncErr(canon string) error {
	_, err := syncconf.Parse([]byte(syncYAMLFor("row", canon)))
	return err
}

func firstLine(err error) string {
	if err == nil {
		return "<nil>"
	}
	s := err.Error()
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	return s
}
