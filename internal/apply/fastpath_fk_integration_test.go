//go:build integration

package apply_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"hubsync/internal/wire"
)

func TestFastPathFK_CascadeReparentThenDelete(t *testing.T) {
	// 3-level ON DELETE CASCADE hierarchy: parent -> child -> grandchild.
	// Origin reparents child(10) from parent(1) to parent(2), then deletes
	// parent(1). Untouched grandchild(100) must survive.
	rows := []batchRow{
		{c: 1, seq: 1, table: "app.child", op: "U", pk: `{"id":10}`, row: `{"id":10,"parent_id":2,"name":"c10"}`},
		{c: 2, seq: 1, table: "app.parent", op: "D", pk: `{"id":1}`, row: `{"id":1,"name":"p1"}`},
	}

	var refParent, refChild, refGrand string
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.parent (id int PRIMARY KEY, name text NOT NULL)`)
			mustExec(t, pool, `CREATE TABLE app.child (
				id int PRIMARY KEY,
				parent_id int NOT NULL REFERENCES app.parent(id) ON DELETE CASCADE,
				name text NOT NULL
			)`)
			mustExec(t, pool, `CREATE TABLE app.grandchild (
				id int PRIMARY KEY,
				child_id int NOT NULL REFERENCES app.child(id) ON DELETE CASCADE,
				name text NOT NULL
			)`)
			registerTable(t, pool, "app.parent", "trading", "id")
			registerTable(t, pool, "app.child", "trading", "id")
			registerTable(t, pool, "app.grandchild", "trading", "id")

			mustExec(t, pool, `INSERT INTO app.parent (id, name) VALUES (1, 'p1'), (2, 'p2')`)
			mustExec(t, pool, `INSERT INTO app.child (id, parent_id, name) VALUES (10, 1, 'c10')`)
			mustExec(t, pool, `INSERT INTO app.grandchild (id, child_id, name) VALUES (100, 10, 'g100')`)

			a := advApplier(t, pool, p.force)
			advMustApply(t, a, rows...)

			if got := a.LastPath(); got != "sequential" {
				t.Fatalf("LastPath() = %q, want sequential", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.grandchild WHERE id = 100 AND child_id = 10`); got != 1 {
				t.Fatalf("grandchild(100) count = %d, want 1 (cascaded away by fast-path delete-before-upsert)", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.child WHERE id = 10 AND parent_id = 2`); got != 1 {
				t.Fatalf("child(10) reparented count = %d, want 1", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.parent WHERE id = 1`); got != 0 {
				t.Fatalf("parent(1) count = %d, want 0", got)
			}

			_, pSum := tableDigest(t, pool, "app.parent", "id")
			_, cSum := tableDigest(t, pool, "app.child", "id")
			_, gSum := tableDigest(t, pool, "app.grandchild", "id")
			if p.name == "fast" {
				refParent, refChild, refGrand = pSum, cSum, gSum
			} else if pSum != refParent || cSum != refChild || gSum != refGrand {
				t.Fatalf("state mismatch fast=(%s,%s,%s) sequential=(%s,%s,%s)",
					refParent, refChild, refGrand, pSum, cSum, gSum)
			}
		})
	}
}

func TestFastPathFK_CascadeDeleteThenReinsertParent(t *testing.T) {
	// Origin updates child(10), deletes parent(1) (cascading child(10)), then
	// reinserts parent(1) in the same batch. Fast-path delete-before-upsert
	// deletes parent(1) first, reinserts parent(1), then upserts child(10) back.
	rows := []batchRow{
		{c: 1, seq: 1, table: "app.child", op: "U", pk: `{"id":10}`, row: `{"id":10,"parent_id":1,"name":"updated"}`},
		{c: 2, seq: 1, table: "app.parent", op: "D", pk: `{"id":1}`, row: `{"id":1,"name":"old"}`},
		{c: 3, seq: 1, table: "app.parent", op: "I", pk: `{"id":1}`, row: `{"id":1,"name":"reborn"}`},
	}

	var refParent, refChild string
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.parent (id int PRIMARY KEY, name text NOT NULL)`)
			mustExec(t, pool, `CREATE TABLE app.child (
				id int PRIMARY KEY,
				parent_id int NOT NULL REFERENCES app.parent(id) ON DELETE CASCADE,
				name text NOT NULL
			)`)
			registerTable(t, pool, "app.parent", "trading", "id")
			registerTable(t, pool, "app.child", "trading", "id")

			mustExec(t, pool, `INSERT INTO app.parent (id, name) VALUES (1, 'old')`)
			mustExec(t, pool, `INSERT INTO app.child (id, parent_id, name) VALUES (10, 1, 'initial')`)

			a := advApplier(t, pool, p.force)
			advMustApply(t, a, rows...)

			if got := a.LastPath(); got != "sequential" {
				t.Fatalf("LastPath() = %q, want sequential", got)
			}
			if got := advScalar(t, pool, `SELECT name FROM app.parent WHERE id = 1`); got != "reborn" {
				t.Fatalf("parent(1).name = %q, want reborn", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.child`); got != 0 {
				t.Fatalf("child count = %d, want 0", got)
			}

			_, pSum := tableDigest(t, pool, "app.parent", "id")
			_, cSum := tableDigest(t, pool, "app.child", "id")
			if p.name == "fast" {
				refParent, refChild = pSum, cSum
			} else if pSum != refParent || cSum != refChild {
				t.Fatalf("state mismatch fast=(%s,%s) sequential=(%s,%s)",
					refParent, refChild, pSum, cSum)
			}
		})
	}
}

func TestFastPathFK_SetNullReparentThenDelete(t *testing.T) {
	// ON DELETE SET NULL fires immediately on DELETE. Reparenting child(10)
	// (status='active', requiring non-null parent_id) before deleting parent(1)
	// fails CHECK on delete-before-upsert, while untouched sibling child(11)
	// (status='orphan') should be set to NULL identically on both paths.
	rows := []batchRow{
		{c: 1, seq: 1, table: "app.child", op: "U", pk: `{"id":10}`, row: `{"id":10,"parent_id":2,"status":"active"}`},
		{c: 2, seq: 1, table: "app.parent", op: "D", pk: `{"id":1}`, row: `{"id":1,"name":"p1"}`},
	}

	var refParent, refChild string
	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.parent (id int PRIMARY KEY, name text NOT NULL)`)
			mustExec(t, pool, `CREATE TABLE app.child (
				id int PRIMARY KEY,
				parent_id int REFERENCES app.parent(id) ON DELETE SET NULL,
				status text NOT NULL,
				CHECK (parent_id IS NOT NULL OR status = 'orphan')
			)`)
			registerTable(t, pool, "app.parent", "trading", "id")
			registerTable(t, pool, "app.child", "trading", "id")

			mustExec(t, pool, `INSERT INTO app.parent (id, name) VALUES (1, 'p1'), (2, 'p2')`)
			mustExec(t, pool, `INSERT INTO app.child (id, parent_id, status) VALUES (10, 1, 'active'), (11, 1, 'orphan')`)

			a := advApplier(t, pool, p.force)
			advMustApply(t, a, rows...)

			if got := a.LastPath(); got != "sequential" {
				t.Fatalf("LastPath() = %q, want sequential", got)
			}
			if got := advScalar(t, pool, `SELECT parent_id::text FROM app.child WHERE id = 10`); got != "2" {
				t.Fatalf("child(10).parent_id = %q, want 2", got)
			}
			if got := advScalar(t, pool, `SELECT parent_id::text FROM app.child WHERE id = 11`); got != "<NULL>" {
				t.Fatalf("child(11).parent_id = %q, want <NULL>", got)
			}

			_, pSum := tableDigest(t, pool, "app.parent", "id")
			_, cSum := tableDigest(t, pool, "app.child", "id")
			if p.name == "fast" {
				refParent, refChild = pSum, cSum
			} else if pSum != refParent || cSum != refChild {
				t.Fatalf("state mismatch fast=(%s,%s) sequential=(%s,%s)",
					refParent, refChild, pSum, cSum)
			}
		})
	}
}

func TestFastPathFK_Restrict(t *testing.T) {
	t.Run("reparent_then_delete", func(t *testing.T) {
		rows := []batchRow{
			{c: 1, seq: 1, table: "app.child", op: "U", pk: `{"id":10}`, row: `{"id":10,"parent_id":2}`},
			{c: 2, seq: 1, table: "app.parent", op: "D", pk: `{"id":1}`, row: `{"id":1,"name":"p1"}`},
		}
		for _, p := range advPaths {
			t.Run(p.name, func(t *testing.T) {
				pool := setupDB(t)
				mustExec(t, pool, `CREATE TABLE app.parent (id int PRIMARY KEY, name text NOT NULL)`)
				mustExec(t, pool, `CREATE TABLE app.child (
					id int PRIMARY KEY,
					parent_id int NOT NULL REFERENCES app.parent(id) ON DELETE RESTRICT
				)`)
				registerTable(t, pool, "app.parent", "trading", "id")
				registerTable(t, pool, "app.child", "trading", "id")

				mustExec(t, pool, `INSERT INTO app.parent (id, name) VALUES (1, 'p1'), (2, 'p2')`)
				mustExec(t, pool, `INSERT INTO app.child (id, parent_id) VALUES (10, 1)`)

				a := advApplier(t, pool, p.force)
				advMustApply(t, a, rows...)

				if got := a.LastPath(); got != "sequential" {
					t.Fatalf("LastPath() = %q, want sequential", got)
				}
				if got := advScalar(t, pool, `SELECT parent_id::text FROM app.child WHERE id = 10`); got != "2" {
					t.Fatalf("child(10).parent_id = %q, want 2", got)
				}
				if got := mustCount(t, pool, `SELECT count(*) FROM app.parent WHERE id = 1`); got != 0 {
					t.Fatalf("parent(1) count = %d, want 0", got)
				}
			})
		}
	})

	t.Run("delete_child_then_delete_parent", func(t *testing.T) {
		// Commit 1 deletes unreferenced parent(2) so app.a_parent appears before
		// app.z_child in hs_stage's first-appearance table order. Commit 2 then
		// deletes z_child(10) before a_parent(1). Fast-path deletes run per table
		// in staged order and would delete a_parent(1) first, failing with 23503.
		rows := []batchRow{
			{c: 1, seq: 1, table: "app.a_parent", op: "D", pk: `{"id":2}`, row: `{"id":2,"name":"p2"}`},
			{c: 2, seq: 1, table: "app.z_child", op: "D", pk: `{"id":10}`, row: `{"id":10,"parent_id":1}`},
			{c: 2, seq: 2, table: "app.a_parent", op: "D", pk: `{"id":1}`, row: `{"id":1,"name":"p1"}`},
		}
		for _, p := range advPaths {
			t.Run(p.name, func(t *testing.T) {
				pool := setupDB(t)
				mustExec(t, pool, `CREATE TABLE app.a_parent (id int PRIMARY KEY, name text NOT NULL)`)
				mustExec(t, pool, `CREATE TABLE app.z_child (
					id int PRIMARY KEY,
					parent_id int NOT NULL REFERENCES app.a_parent(id) ON DELETE RESTRICT
				)`)
				registerTable(t, pool, "app.a_parent", "trading", "id")
				registerTable(t, pool, "app.z_child", "trading", "id")

				mustExec(t, pool, `INSERT INTO app.a_parent (id, name) VALUES (1, 'p1'), (2, 'p2')`)
				mustExec(t, pool, `INSERT INTO app.z_child (id, parent_id) VALUES (10, 1)`)

				a := advApplier(t, pool, p.force)
				advMustApply(t, a, rows...)

				if got := a.LastPath(); got != "sequential" {
					t.Fatalf("LastPath() = %q, want sequential", got)
				}
				if got := mustCount(t, pool, `SELECT count(*) FROM app.a_parent`); got != 0 {
					t.Fatalf("a_parent count = %d, want 0", got)
				}
				if got := mustCount(t, pool, `SELECT count(*) FROM app.z_child`); got != 0 {
					t.Fatalf("z_child count = %d, want 0", got)
				}
			})
		}
	})
}

func TestFastPathFK_NonDeferrableNoActionInsertOrderFallback(t *testing.T) {
	// Default FK is NO ACTION NOT DEFERRABLE. On an insert-only batch (!hasDelete),
	// app.a_child is staged before app.z_parent, so the fast path hits 23503 and
	// must fall back cleanly to sequential replay.
	rows := []batchRow{
		{c: 1, seq: 1, table: "app.a_child", op: "I", pk: `{"id":10}`, row: `{"id":10,"parent_id":1}`},
		{c: 2, seq: 1, table: "app.z_parent", op: "I", pk: `{"id":2}`, row: `{"id":2,"name":"p2"}`},
		{c: 2, seq: 2, table: "app.a_child", op: "I", pk: `{"id":11}`, row: `{"id":11,"parent_id":2}`},
	}

	for _, p := range advPaths {
		t.Run(p.name, func(t *testing.T) {
			pool := setupDB(t)
			mustExec(t, pool, `CREATE TABLE app.z_parent (id int PRIMARY KEY, name text NOT NULL)`)
			mustExec(t, pool, `CREATE TABLE app.a_child (
				id int PRIMARY KEY,
				parent_id int NOT NULL REFERENCES app.z_parent(id)
			)`)
			registerTable(t, pool, "app.z_parent", "trading", "id")
			registerTable(t, pool, "app.a_child", "trading", "id")

			mustExec(t, pool, `INSERT INTO app.z_parent (id, name) VALUES (1, 'p1')`)

			a := advApplier(t, pool, p.force)
			advMustApply(t, a, rows...)

			wantPath := "fallback"
			if p.force {
				wantPath = "sequential"
			}
			if got := a.LastPath(); got != wantPath {
				t.Fatalf("LastPath() = %q, want %q", got, wantPath)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.z_parent`); got != 2 {
				t.Fatalf("z_parent count = %d, want 2", got)
			}
			if got := mustCount(t, pool, `SELECT count(*) FROM app.a_child`); got != 2 {
				t.Fatalf("a_child count = %d, want 2", got)
			}
		})
	}

	t.Run("invalid_fk_still_fails", func(t *testing.T) {
		pool := setupDB(t)
		mustExec(t, pool, `CREATE TABLE app.z_parent (id int PRIMARY KEY, name text NOT NULL)`)
		mustExec(t, pool, `CREATE TABLE app.a_child (
			id int PRIMARY KEY,
			parent_id int NOT NULL REFERENCES app.z_parent(id)
		)`)
		registerTable(t, pool, "app.z_parent", "trading", "id")
		registerTable(t, pool, "app.a_child", "trading", "id")

		a := advApplier(t, pool, false)
		_, err := advApply(t, a, batchRow{
			c: 1, seq: 1, table: "app.a_child", op: "I", pk: `{"id":99}`, row: `{"id":99,"parent_id":999}`,
		})
		if !errors.Is(err, wire.ErrApplyFailed) {
			t.Fatalf("err = %v, want ErrApplyFailed", err)
		}
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23503" {
			// classifyError wraps the message without keeping PgError in some paths;
			// check the error string as fallback only if PgError is unwrapped away.
			if !strings.Contains(err.Error(), "23503") && !strings.Contains(err.Error(), "foreign key") {
				t.Fatalf("err = %v, want 23503 foreign key violation", err)
			}
		}
		if got := mustCount(t, pool, `SELECT count(*) FROM app.a_child`); got != 0 {
			t.Fatalf("a_child count = %d, want 0", got)
		}
		if _, err := pool.Exec(context.Background(), `SELECT 1`); err != nil {
			t.Fatalf("pool health check: %v", err)
		}
	})
}

func TestFastPathFK_NoUnnecessarySequentialFallback(t *testing.T) {
	pool := setupDB(t)
	mustExec(t, pool, `CREATE TABLE app.parent (id int PRIMARY KEY, name text NOT NULL)`)
	mustExec(t, pool, `CREATE TABLE app.child (
		id int PRIMARY KEY,
		parent_id int NOT NULL REFERENCES app.parent(id) ON DELETE CASCADE,
		val text NOT NULL
	)`)
	registerTable(t, pool, "app.parent", "trading", "id")
	registerTable(t, pool, "app.child", "trading", "id")

	a := advApplier(t, pool, false)

	// Insert/update-only batch on parent + child (!hasDelete): must stay on fast path.
	advMustApply(t, a,
		batchRow{c: 1, seq: 1, table: "app.parent", op: "I", pk: `{"id":1}`, row: `{"id":1,"name":"p1"}`},
		batchRow{c: 1, seq: 2, table: "app.child", op: "I", pk: `{"id":10}`, row: `{"id":10,"parent_id":1,"val":"v1"}`},
		batchRow{c: 2, seq: 1, table: "app.parent", op: "U", pk: `{"id":1}`, row: `{"id":1,"name":"p1-upd"}`},
	)
	if got := a.LastPath(); got != "fast" {
		t.Fatalf("insert/update-only LastPath() = %q, want fast", got)
	}

	// Delete on leaf table only (no incoming FKs): must stay on fast path.
	advMustApply(t, a,
		batchRow{c: 3, seq: 1, table: "app.child", op: "D", pk: `{"id":10}`, row: `{"id":10,"parent_id":1,"val":"v1"}`},
	)
	if got := a.LastPath(); got != "fast" {
		t.Fatalf("leaf delete LastPath() = %q, want fast", got)
	}

	// Update on parent + delete on leaf child (no delete on parent): must stay on fast path.
	advMustApply(t, a,
		batchRow{c: 4, seq: 1, table: "app.parent", op: "I", pk: `{"id":2}`, row: `{"id":2,"name":"p2"}`},
		batchRow{c: 4, seq: 2, table: "app.child", op: "I", pk: `{"id":11}`, row: `{"id":11,"parent_id":2,"val":"v2"}`},
		batchRow{c: 5, seq: 1, table: "app.parent", op: "U", pk: `{"id":2}`, row: `{"id":2,"name":"p2-upd"}`},
		batchRow{c: 5, seq: 2, table: "app.child", op: "D", pk: `{"id":11}`, row: `{"id":11,"parent_id":2,"val":"v2"}`},
	)
	if got := a.LastPath(); got != "fast" {
		t.Fatalf("parent upsert + leaf delete LastPath() = %q, want fast", got)
	}
}
