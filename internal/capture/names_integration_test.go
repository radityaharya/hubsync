//go:build integration

package capture_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/admin"
	"hubsync/internal/capture"
	"hubsync/internal/syncconf"
	"hubsync/internal/testutil"
)

// namesTable is one table whose name needs quoting as SQL. Canonical is the
// one spelling stored everywhere: <schema>.<relname>, unquoted (D-028 item 5).
type namesTable struct {
	schema, name string
}

func (n namesTable) canonical() string { return n.schema + "." + n.name }
func (n namesTable) ident() string     { return pgx.Identifier{n.schema, n.name}.Sanitize() }

var namesTables = []namesTable{
	{"public", "order"},      // reserved word
	{"public", "user"},       // reserved word
	{"public", "Mixed Case"}, // upper case and a space
	{"public", "T\u00e4ble \u00fcnic\u00f6de \u65e5\u672c"}, // non-ASCII
	{"select", "order"},      // reserved schema and table
	{"select", "Mixed Case"}, // reserved schema, odd table
}

const namesChannel = "names"

func namesExec(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func namesCreate(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	namesExec(t, pool, `CREATE SCHEMA IF NOT EXISTS "select"`)
	for _, tb := range namesTables {
		// the primary key column and a value column are reserved words too
		namesExec(t, pool, fmt.Sprintf(`CREATE TABLE %s ("user" int PRIMARY KEY, "select" text, "Mixed Col" text)`, tb.ident()))
	}
}

func namesYAML(mode string) string {
	var b strings.Builder
	b.WriteString("version: 1\nchannels:\n  " + namesChannel + ":\n    priority: 20\ntables:\n")
	for _, tb := range namesTables {
		fmt.Fprintf(&b, "  %q:\n    channel: %s\n    capture: %s\n", tb.canonical(), namesChannel, mode)
	}
	b.WriteString("routes:\n  - tables: [")
	for i, tb := range namesTables {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%q", tb.canonical())
	}
	b.WriteString("]\n    flows: [store->hub]\n")
	return b.String()
}

// namesDigest returns the row count and an md5 over the rows in key order.
func namesDigest(t *testing.T, pool *pgxpool.Pool, tb namesTable) (int64, string) {
	t.Helper()
	var n int64
	var sum string
	q := fmt.Sprintf(`SELECT count(*), coalesce(md5(string_agg(to_jsonb(x)::text, '|' ORDER BY x."user")), '') FROM %s x`, tb.ident())
	if err := pool.QueryRow(context.Background(), q).Scan(&n, &sum); err != nil {
		t.Fatalf("digest %s: %v", tb.canonical(), err)
	}
	return n, sum
}

func namesWait(t *testing.T, timeout time.Duration, what string, cond func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ok, err := cond()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: not done within %s", what, timeout)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// namesWaitEqual waits until the hub acknowledged every committed spoke
// transaction and all tables are identical on the spoke and the hub.
func namesWaitEqual(t *testing.T, stage string, h *testutil.Hub, spoke *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	namesWait(t, 60*time.Second, stage+": hub acknowledged spoke commits", func() (bool, error) {
		var maxNo, acked int64
		if err := spoke.QueryRow(ctx, `SELECT coalesce(max(commit_no), 0) FROM hs_txn
			WHERE channel = $1 AND commit_no IS NOT NULL`, namesChannel).Scan(&maxNo); err != nil {
			return false, err
		}
		if err := spoke.QueryRow(ctx, `SELECT coalesce((SELECT acked_no FROM hs_cursor
			WHERE peer = 'hub' AND channel = $1), 0)`, namesChannel).Scan(&acked); err != nil {
			return false, err
		}
		return maxNo > 0 && acked >= maxNo, nil
	})
	for _, tb := range namesTables {
		namesWait(t, 30*time.Second, stage+": "+tb.canonical()+" equal on spoke and hub", func() (bool, error) {
			sn, ss := namesDigest(t, spoke, tb)
			hn, hs := namesDigest(t, h.Pool, tb)
			return sn == hn && ss == hs, nil
		})
	}
}

// TestCaptureNames_D028_QuotedNamesEndToEnd: tables whose names need quoting
// work end to end in both capture modes: capture install (agent and explicit),
// insert/update/delete on the spoke, push to the hub, apply on the hub,
// row equality, capture verify clean, and one canonical unquoted spelling in
// hs_table, hs_outbox and the wire rows.
func TestCaptureNames_D028_QuotedNamesEndToEnd(t *testing.T) {
	for _, mode := range []string{"row", "statement"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			h := testutil.StartHub(t)
			agents := testutil.StartAgents(t, h, 1, testutil.WithAgentPollInterval(50*time.Millisecond))
			a := agents[0]
			spoke := a.Pool

			namesCreate(t, h.Pool)
			namesCreate(t, spoke)

			f, err := syncconf.Parse([]byte(namesYAML(mode)))
			if err != nil {
				t.Fatalf("syncconf.Parse: %v", err)
			}
			res, err := admin.Apply(ctx, h.Pool, f, admin.ApplyOptions{Confirm: true})
			if err != nil {
				t.Fatalf("admin.Apply: %v", err)
			}
			namesExec(t, h.Pool, `UPDATE hs_node SET status = 'active' WHERE node_id = $1`, a.NodeID)

			// hs_table holds the canonical unquoted names.
			for _, tb := range namesTables {
				var pk []string
				if err := h.Pool.QueryRow(ctx, `SELECT pk_cols FROM hs_table WHERE table_name = $1`, tb.canonical()).Scan(&pk); err != nil {
					t.Fatalf("hs_table row for %q: %v", tb.canonical(), err)
				}
				if len(pk) != 1 || pk[0] != "user" {
					t.Fatalf("hs_table pk_cols for %q = %v, want [user]", tb.canonical(), pk)
				}
			}

			namesWait(t, 30*time.Second, "spoke config version", func() (bool, error) {
				var v int64
				err := spoke.QueryRow(ctx, `SELECT coalesce((SELECT value::bigint FROM hs_meta WHERE key = 'config_version'), 0)`).Scan(&v)
				return v == res.ConfigVersion, err
			})
			namesWait(t, 30*time.Second, "agent installed capture on every table", func() (bool, error) {
				drifts, err := admin.NewCaptureInstaller(spoke).Verify(ctx)
				return err == nil && len(drifts) == 0, nil
			})

			// capture install on both nodes, explicitly and twice: idempotent.
			for _, pool := range []*pgxpool.Pool{h.Pool, spoke} {
				inst := admin.NewCaptureInstaller(pool)
				for round := 0; round < 2; round++ {
					for _, tb := range namesTables {
						if err := inst.Install(ctx, tb.canonical()); err != nil {
							t.Fatalf("capture install %q (round %d): %v", tb.canonical(), round, err)
						}
					}
				}
				drifts, err := inst.Verify(ctx)
				if err != nil {
					t.Fatalf("capture verify: %v", err)
				}
				if len(drifts) != 0 {
					t.Fatalf("capture verify after install = %+v, want clean", drifts)
				}
			}

			// insert
			for i, tb := range namesTables {
				namesExec(t, spoke, fmt.Sprintf(`INSERT INTO %s ("user", "select", "Mixed Col") SELECT g, 'v' || g, 'm' || g FROM generate_series(%d, %d) g`,
					tb.ident(), i*10+1, i*10+3))
			}
			namesWaitEqual(t, "after insert", h, spoke)

			// update (non-key) and, in row mode, a key change
			for i, tb := range namesTables {
				namesExec(t, spoke, fmt.Sprintf(`UPDATE %s SET "select" = 'upd', "Mixed Col" = NULL WHERE "user" = %d`, tb.ident(), i*10+2))
				if mode == "row" {
					namesExec(t, spoke, fmt.Sprintf(`UPDATE %s SET "user" = %d WHERE "user" = %d`, tb.ident(), i*10+9, i*10+3))
				}
			}
			namesWaitEqual(t, "after update", h, spoke)

			// delete
			for i, tb := range namesTables {
				namesExec(t, spoke, fmt.Sprintf(`DELETE FROM %s WHERE "user" = %d`, tb.ident(), i*10+1))
			}
			namesWaitEqual(t, "after delete", h, spoke)

			// final state really exercised every operation
			for i, tb := range namesTables {
				var n int64
				if err := h.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s WHERE "user" = %d`, tb.ident(), i*10+1)).Scan(&n); err != nil || n != 0 {
					t.Fatalf("%s: deleted row still on hub (n=%d err=%v)", tb.canonical(), n, err)
				}
				var sel string
				if err := h.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT "select" FROM %s WHERE "user" = %d`, tb.ident(), i*10+2)).Scan(&sel); err != nil || sel != "upd" {
					t.Fatalf("%s: updated row on hub = %q, err=%v", tb.canonical(), sel, err)
				}
			}

			// one canonical spelling in the outbox: no quote characters.
			rows, err := spoke.Query(ctx, `SELECT DISTINCT table_name FROM hs_outbox`)
			if err != nil {
				t.Fatalf("read outbox table names: %v", err)
			}
			got := map[string]bool{}
			for rows.Next() {
				var n string
				if err := rows.Scan(&n); err != nil {
					t.Fatalf("scan: %v", err)
				}
				got[n] = true
			}
			rows.Close()
			for _, tb := range namesTables {
				if !got[tb.canonical()] {
					t.Errorf("spoke hs_outbox has no rows named %q; got %v", tb.canonical(), got)
				}
			}
			for n := range got {
				if strings.Contains(n, `"`) {
					t.Errorf("hs_outbox.table_name %q is quoted", n)
				}
			}

			for _, pool := range []*pgxpool.Pool{h.Pool, spoke} {
				drifts, err := admin.NewCaptureInstaller(pool).Verify(ctx)
				if err != nil || len(drifts) != 0 {
					t.Fatalf("capture verify at end = %+v, %v; want clean", drifts, err)
				}
			}
		})
	}
}

// TestCaptureNames_D028_AmbiguousNamesRejected: a double quote or dot in the
// schema or relation name is ambiguous in the canonical spelling; it is
// rejected with an error naming the table at the generator, at sync.yaml
// validation and at capture install.
func TestCaptureNames_D028_AmbiguousNamesRejected(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "hub")
	for _, tb := range []namesTable{{"public", `with"quote`}, {"public", "with.dot"}} {
		namesExec(t, pool, fmt.Sprintf(`CREATE TABLE %s (id int PRIMARY KEY)`, tb.ident()))

		_, err := capture.Install(capture.Table{Schema: tb.schema, Name: tb.name, Channel: "c", PKCols: []string{"id"}, Mode: "row"})
		if !errors.Is(err, capture.ErrAmbiguousName) || !namesMentions(err, tb) {
			t.Errorf("capture.Install(%q) = %v, want ErrAmbiguousName naming the table", tb.canonical(), err)
		}

		y := fmt.Sprintf("version: 1\nchannels:\n  c: {}\ntables:\n  %s:\n    channel: c\n", "'"+tb.canonical()+"'")
		_, err = syncconf.Parse([]byte(y))
		if !errors.Is(err, syncconf.ErrInvalid) || !namesMentions(err, tb) {
			t.Errorf("syncconf.Parse(%q) = %v, want ErrInvalid naming the table", tb.canonical(), err)
		}

		// even if a row got into hs_table some other way, install refuses
		namesExec(t, pool, `INSERT INTO hs_channel (channel) VALUES ('c') ON CONFLICT DO NOTHING`)
		namesExec(t, pool, `INSERT INTO hs_table (table_name, channel, capture_mode, pk_cols) VALUES ($1, 'c', 'row', ARRAY['id'])`, tb.canonical())
		err = admin.NewCaptureInstaller(pool).Install(ctx, tb.canonical())
		if !namesMentions(err, tb) {
			t.Errorf("capture install %q = %v, want an error naming the table", tb.canonical(), err)
		}
		namesExec(t, pool, `DELETE FROM hs_table WHERE table_name = $1`, tb.canonical())
	}
}

// TestCaptureNames_D028_InstalledRowFunctionCanonical: the hs_capture_row
// installed by migration 00006 writes the canonical name on a database whose
// row triggers were created before the fix (same trigger, new function body).
func TestCaptureNames_D028_InstalledRowFunctionCanonical(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewMigratedDB(t, "store1")
	namesExec(t, pool, `CREATE TABLE public."order" (id int PRIMARY KEY)`)
	namesExec(t, pool, `CREATE TRIGGER hs_cap_row AFTER INSERT OR UPDATE OR DELETE ON public."order"
		FOR EACH ROW EXECUTE FUNCTION hs_capture_row('c', 'id')`)
	namesExec(t, pool, `INSERT INTO public."order" VALUES (1)`)
	var name string
	if err := pool.QueryRow(ctx, `SELECT table_name FROM hs_outbox`).Scan(&name); err != nil {
		t.Fatal(err)
	}
	if name != "public.order" {
		t.Fatalf("hs_outbox.table_name = %q, want public.order", name)
	}
}

// namesMentions reports whether err names the table, either verbatim or in
// Go-quoted form.
func namesMentions(err error, tb namesTable) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	quoted := fmt.Sprintf("%q", tb.canonical())
	return strings.Contains(msg, tb.canonical()) || strings.Contains(msg, quoted[1:len(quoted)-1])
}
