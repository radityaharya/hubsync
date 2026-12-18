//go:build integration

package verify_test

import (
	"context"
	"strings"
	"testing"

	"hubsync/internal/testutil"
	"hubsync/internal/verify"
)

func TestM4Verify_CleanCaseSimple(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	execBoth(t, hub, node, `CREATE TABLE public.clean_items (id int PRIMARY KEY, v text)`)
	execBoth(t, hub, node, `INSERT INTO public.clean_items VALUES (1, 'a'), (2, NULL), (3, 'c')`)

	rep, err := verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.clean_items"},
	})
	if err != nil {
		t.Fatalf("Compare: %v", err)
	}
	if !rep.Equal() || len(rep.Tables) != 1 {
		t.Fatalf("Compare = %+v, want one equal table", rep)
	}
	tr := rep.Tables[0]
	if !tr.Equal || tr.Error != "" || len(tr.Ranges) != 0 || len(tr.Keys) != 0 {
		t.Errorf("table report = %+v, want clean equal", tr)
	}
	if tr.RowsA != 3 || tr.RowsB != 3 {
		t.Errorf("rows = %d/%d, want 3/3", tr.RowsA, tr.RowsB)
	}
}

func TestM4Verify_PrimaryKeyMismatchAndMissingBoth(t *testing.T) {
	t.Run("primary key differs", func(t *testing.T) {
		hub, node := newPair(t)
		ctx := context.Background()
		execBoth(t, hub, node, `CREATE TABLE public.pkdiff (id int NOT NULL, v text NOT NULL)`)
		if _, err := hub.Exec(ctx, `ALTER TABLE public.pkdiff ADD PRIMARY KEY (id)`); err != nil {
			t.Fatalf("hub pk: %v", err)
		}
		if _, err := node.Exec(ctx, `ALTER TABLE public.pkdiff ADD PRIMARY KEY (id, v)`); err != nil {
			t.Fatalf("node pk: %v", err)
		}
		rep, err := verify.Compare(ctx, hub, node, verify.Options{
			Tables: []string{"public.pkdiff"},
			Ranges: 4,
		})
		if err != nil {
			t.Fatalf("Compare: %v", err)
		}
		if rep.Equal() {
			t.Fatal("Compare = equal, want primary key difference")
		}
		tr := rep.Tables[0]
		if tr.Error == "" || tr.Equal {
			t.Fatalf("table report = %+v, want Error and Equal false", tr)
		}
		if !strings.Contains(tr.Error, "primary key differs") ||
			!strings.Contains(tr.Error, "hub [id]") ||
			!strings.Contains(tr.Error, "node [id v]") {
			t.Errorf("Error = %q, want hub [id] vs node [id v]", tr.Error)
		}
	})

	t.Run("missing on both", func(t *testing.T) {
		hub, node := newPair(t)
		ctx := context.Background()
		rep, err := verify.Compare(ctx, hub, node, verify.Options{
			Tables: []string{"public.nowhere"},
			Ranges: 4,
		})
		if err != nil {
			t.Fatalf("Compare: %v", err)
		}
		tr := rep.Tables[0]
		if tr.Error != "table does not exist on both hub and node" || tr.Equal {
			t.Errorf("table report = %+v, want both-missing error", tr)
		}
	})
}

func TestM4Verify_NonOrdinaryRelationAndNoPK(t *testing.T) {
	t.Run("view on both sides", func(t *testing.T) {
		hub, node := newPair(t)
		ctx := context.Background()
		execBoth(t, hub, node, `CREATE TABLE public.base (id int PRIMARY KEY)`)
		execBoth(t, hub, node, `CREATE VIEW public.v_base AS SELECT id FROM public.base`)
		rep, err := verify.Compare(ctx, hub, node, verify.Options{
			Tables: []string{"public.v_base"},
			Ranges: 2,
		})
		if err != nil {
			t.Fatalf("Compare view: %v", err)
		}
		tr := rep.Tables[0]
		if tr.Equal || !strings.Contains(tr.Error, "not an ordinary table") {
			t.Errorf("view report = %+v, want not-an-ordinary-table error", tr)
		}
	})

	t.Run("table without primary key", func(t *testing.T) {
		hub, node := newPair(t)
		ctx := context.Background()
		execBoth(t, hub, node, `CREATE TABLE public.nopk (id int, v text)`)
		rep, err := verify.Compare(ctx, hub, node, verify.Options{
			Tables: []string{"public.nopk"},
			Ranges: 2,
		})
		if err != nil {
			t.Fatalf("Compare no pk: %v", err)
		}
		tr := rep.Tables[0]
		if tr.Equal || !strings.Contains(tr.Error, "has no primary key") {
			t.Errorf("no-pk report = %+v, want has-no-primary-key error", tr)
		}
	})
}

func TestM4Verify_FallbackWithoutHSTable(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	execBoth(t, hub, node, `CREATE TABLE public.fallback_items (id int PRIMARY KEY, v text)`)
	execBoth(t, hub, node, `INSERT INTO public.fallback_items VALUES (1, 'x'), (2, 'y')`)
	// Remove hs_table so loadTableMeta must fall back to the pg_index catalog.
	execBoth(t, hub, node, `DROP TABLE hs_table CASCADE`)

	rep, err := verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.fallback_items"},
		Ranges: 4,
	})
	if err != nil {
		t.Fatalf("Compare without hs_table: %v", err)
	}
	if !rep.Equal() {
		t.Fatalf("Compare without hs_table = %+v, want equal", rep)
	}
	if rep.Tables[0].RowsA != 2 || rep.Tables[0].RowsB != 2 {
		t.Errorf("rows = %d/%d, want 2/2", rep.Tables[0].RowsA, rep.Tables[0].RowsB)
	}
}

func TestM4Verify_WhereSQLFailureReturnsError(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	execBoth(t, hub, node, `CREATE TABLE public.items (id int PRIMARY KEY, v text)`)
	execBoth(t, hub, node, `INSERT INTO public.items VALUES (1, 'a')`)

	rep, err := verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.items"},
		Ranges: 2,
		Where:  "t.no_such_column = 1",
	})
	if err == nil {
		t.Fatalf("Compare bad where = %+v, nil; want error", rep)
	}
	if !strings.Contains(err.Error(), "public.items") || !strings.Contains(err.Error(), "hub") {
		t.Errorf("Compare bad where err = %v, want table and hub context", err)
	}
}

func TestM4Verify_KeyPaginationAndDiffCap(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	execBoth(t, hub, node, `CREATE TABLE public.keys (id int PRIMARY KEY, v text)`)
	// 1005 common rows cross the 1000-row key page boundary.
	execBoth(t, hub, node, `INSERT INTO public.keys
		SELECT g, 'v' FROM generate_series(1, 1005) g`)
	// 20 hub-only and 20 node-only keys, interleaved so both reasons appear in
	// the capped result.
	if _, err := hub.Exec(ctx, `INSERT INTO public.keys
		SELECT g, 'hub' FROM generate_series(1006, 1045, 2) g`); err != nil {
		t.Fatalf("insert hub extras: %v", err)
	}
	if _, err := node.Exec(ctx, `INSERT INTO public.keys
		SELECT g, 'node' FROM generate_series(1007, 1045, 2) g`); err != nil {
		t.Fatalf("insert node extras: %v", err)
	}

	rep, err := verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.keys"},
		Ranges: 1,
	})
	if err != nil {
		t.Fatalf("Compare keys: %v", err)
	}
	tr := rep.Tables[0]
	if tr.RowsA != 1025 || tr.RowsB != 1025 {
		t.Fatalf("rows = %d/%d, want 1025/1025", tr.RowsA, tr.RowsB)
	}
	if len(tr.Ranges) != 1 {
		t.Fatalf("ranges = %+v, want 1 mismatch", tr.Ranges)
	}
	if len(tr.Keys) != verify.MaxDifferingKeys {
		t.Fatalf("len(Keys) = %d, want capped %d", len(tr.Keys), verify.MaxDifferingKeys)
	}
	reasons := map[string]int{}
	for _, k := range tr.Keys {
		reasons[k.Reason]++
	}
	if reasons[verify.ReasonOnlyHub] == 0 || reasons[verify.ReasonOnlyNode] == 0 {
		t.Errorf("key reasons = %v, want both only_hub and only_node in capped list", reasons)
	}
	if strings.Contains(string(tr.Keys[0].PK), "1006") == false {
		t.Errorf("first differing key = %s, want first extra id 1006", tr.Keys[0].PK)
	}
}

// A legal table name can contain the literal text verify uses as SQL template
// placeholders. Substitution must not rescan the inserted identifier (which
// silently compared a different table and could hide drift).
func TestM4Verify_PlaceholderTextInIdentifiers(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	// The decoy table is equal on both sides, while the requested table differs.
	execBoth(t, hub, node, `CREATE TABLE public.odd (id int PRIMARY KEY, v text)`)
	execBoth(t, hub, node, `CREATE TABLE "public"."odd/*where*/" (id int PRIMARY KEY, v text)`)
	execBoth(t, hub, node, `INSERT INTO public.odd VALUES (1, 'same')`)
	if _, err := hub.Exec(ctx, `INSERT INTO "public"."odd/*where*/" VALUES (1, 'hub')`); err != nil {
		t.Fatalf("insert hub odd: %v", err)
	}
	if _, err := node.Exec(ctx, `INSERT INTO "public"."odd/*where*/" VALUES (1, 'node')`); err != nil {
		t.Fatalf("insert node odd: %v", err)
	}

	rep, err := verify.Compare(ctx, hub, node, verify.Options{
		Tables: []string{"public.odd/*where*/"},
		Ranges: 4,
	})
	if err != nil {
		t.Fatalf("Compare placeholder-named table: %v", err)
	}
	if len(rep.Tables) != 1 || rep.Tables[0].Table != "public.odd/*where*/" {
		t.Fatalf("report = %+v, want public.odd/*where*/", rep)
	}
	if rep.Equal() {
		t.Fatalf("Compare placeholder-named table = equal (compared decoy?), want changed key: %+v", rep)
	}
	if tr := rep.Tables[0]; tr.RowsA != 1 || tr.RowsB != 1 || len(tr.Keys) != 1 || tr.Keys[0].Reason != verify.ReasonChanged {
		t.Fatalf("table report = %+v, want one changed key", tr)
	}
}

// A legal primary-key column name can contain a backslash. Verify must parse
// its generated SQL string literal the same way regardless of either session's
// standard_conforming_strings default.
func TestM4Verify_BackslashKeyColumnWithNonstandardStrings(t *testing.T) {
	hub, node := newPair(t)
	ctx := context.Background()
	const ddl = `CREATE TABLE public.bs_keys ("a\b" int PRIMARY KEY, v text)`
	execBoth(t, hub, node, ddl)
	execBoth(t, hub, node, `INSERT INTO public.bs_keys VALUES (1, 'same')`)

	hubSession := sessionPool(t, testutil.DSN(t, hub), map[string]string{
		"standard_conforming_strings": "on",
	})
	nodeSession := sessionPool(t, testutil.DSN(t, node), map[string]string{
		"standard_conforming_strings": "off",
	})
	rep, err := verify.Compare(ctx, hubSession, nodeSession, verify.Options{
		Tables: []string{"public.bs_keys"},
		Ranges: 4,
	})
	if err != nil {
		t.Fatalf("Compare backslash key column: %v", err)
	}
	if !rep.Equal() || rep.Tables[0].RowsA != 1 || rep.Tables[0].RowsB != 1 {
		t.Fatalf("Compare backslash key column = %+v, want equal row", rep)
	}
}
