//go:build integration

package capture_test

import (
	"context"
	"strings"
	"testing"

	"hubsync/internal/testutil"
)

// TestStatementModeCascadeOnUpdateForeignKey records the PostgreSQL semantics
// behind admin plan's statement_mode_pk_cascade check. An ON UPDATE CASCADE
// foreign key fires an UPDATE statement on the referencing child table when
// the referenced parent key changes; the direction that can change a
// statement-mode primary key is therefore an outgoing cascade whose referencing
// columns overlap the child's primary key.
func TestStatementModeCascadeOnUpdateForeignKey(t *testing.T) {
	t.Run("child primary-key column cascade raises and rolls back", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		ctx := context.Background()
		mustExec(t, pool, `CREATE TABLE public.parent (id int PRIMARY KEY)`)
		createSyncedTable(t, pool, "public.child", tradingChannel, "statement",
			`CREATE TABLE public.child (
			   parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE CASCADE DEFERRABLE INITIALLY IMMEDIATE,
			   line_no int NOT NULL,
			   qty int NOT NULL,
			   PRIMARY KEY (parent_id, line_no)
			 )`, "parent_id", "line_no")
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (1, 10, 5)`)
		clearCapture(t, pool)

		_, err := pool.Exec(ctx, `UPDATE public.parent SET id = 2 WHERE id = 1`)
		if err == nil || !strings.Contains(err.Error(), "primary key of public.child cannot change in statement mode") {
			t.Fatalf("parent key update err = %v, want statement-mode primary key exception", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.parent WHERE id = 1`); n != 1 {
			t.Errorf("parent row count after rollback = %d, want 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE parent_id = 1 AND line_no = 10`); n != 1 {
			t.Errorf("child row count after rollback = %d, want 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
			t.Errorf("hs_outbox rows after rollback = %d, want 0", n)
		}
	})

	t.Run("child non-key column cascade is captured as an update", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		ctx := context.Background()
		mustExec(t, pool, `CREATE TABLE public.parent (id int PRIMARY KEY)`)
		createSyncedTable(t, pool, "public.child", tradingChannel, "statement",
			`CREATE TABLE public.child (
			   id int PRIMARY KEY,
			   parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE CASCADE DEFERRABLE INITIALLY IMMEDIATE,
			   qty int NOT NULL
			 )`, "id")
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (10, 1, 5)`)
		clearCapture(t, pool)

		if _, err := pool.Exec(ctx, `UPDATE public.parent SET id = 2 WHERE id = 1`); err != nil {
			t.Fatalf("parent key update with non-key cascade: %v", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE id = 10 AND parent_id = 2`); n != 1 {
			t.Fatalf("cascaded child rows = %d, want 1 with parent_id 2", n)
		}
		rows := captureOutboxRows(t, pool, "public.child")
		if len(rows) != 1 {
			t.Fatalf("captured outbox rows = %d (%+v), want 1 update", len(rows), rows)
		}
		if rows[0].Op != "U" {
			t.Errorf("captured op = %q, want U", rows[0].Op)
		}
		if got := canonJSON(t, rows[0].PK); got != `{"id":10}` {
			t.Errorf("captured pk = %s, want unchanged key", got)
		}
		if got := canonJSON(t, rows[0].RowData); got != `{"id":10,"parent_id":2,"qty":5}` {
			t.Errorf("captured row_data = %s, want updated parent_id", got)
		}
	})

	t.Run("incoming cascade on statement-mode parent raises from parent trigger", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		ctx := context.Background()
		createSyncedTable(t, pool, "public.parent", tradingChannel, "statement",
			`CREATE TABLE public.parent (id int PRIMARY KEY)`, "id")
		mustExec(t, pool, `CREATE TABLE public.child (
		   id int PRIMARY KEY,
		   parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE CASCADE DEFERRABLE INITIALLY IMMEDIATE
		 )`)
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (10, 1)`)
		clearCapture(t, pool)

		_, err := pool.Exec(ctx, `UPDATE public.parent SET id = 2 WHERE id = 1`)
		if err == nil || !strings.Contains(err.Error(), "primary key of public.parent cannot change in statement mode") {
			t.Fatalf("parent key update err = %v, want statement-mode primary key exception", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE parent_id = 1`); n != 1 {
			t.Errorf("child rows after rollback = %d, want 1 with parent_id 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
			t.Errorf("hs_outbox rows after rollback = %d, want 0", n)
		}
	})
}

// TestStatementModeForeignKeyActions pins the PostgreSQL referential actions
// behind admin plan's statement_mode_pk_cascade check. ON UPDATE SET NULL and
// ON DELETE SET NULL fail the primary key's NOT NULL constraint; ON UPDATE SET
// DEFAULT and ON DELETE SET DEFAULT update the child and raise from the
// statement-mode primary-key guard. When the referencing columns do not
// overlap the primary key, the child update is captured normally; ON DELETE
// CASCADE deletes rows and is captured as deletes. ON DELETE SET NULL with a
// column list only touches the listed columns (PostgreSQL 15+).
func TestStatementModeForeignKeyActions(t *testing.T) {
	t.Run("on update set null on child primary key fails not null", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		ctx := context.Background()
		mustExec(t, pool, `CREATE TABLE public.parent (id int PRIMARY KEY)`)
		createSyncedTable(t, pool, "public.child", tradingChannel, "statement",
			`CREATE TABLE public.child (
			   parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE SET NULL DEFERRABLE INITIALLY IMMEDIATE,
			   line_no int NOT NULL,
			   qty int NOT NULL,
			   PRIMARY KEY (parent_id, line_no)
			 )`, "parent_id", "line_no")
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (1, 10, 5)`)
		clearCapture(t, pool)

		_, err := pool.Exec(ctx, `UPDATE public.parent SET id = 2 WHERE id = 1`)
		if err == nil || !strings.Contains(err.Error(), "violates not-null constraint") {
			t.Fatalf("parent key update err = %v, want not-null violation", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.parent WHERE id = 1`); n != 1 {
			t.Errorf("parent row count after rollback = %d, want 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE parent_id = 1 AND line_no = 10`); n != 1 {
			t.Errorf("child row count after rollback = %d, want 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
			t.Errorf("hs_outbox rows after rollback = %d, want 0", n)
		}
	})

	t.Run("on update set default on child primary key raises statement-mode guard", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		ctx := context.Background()
		mustExec(t, pool, `CREATE TABLE public.parent (id int PRIMARY KEY)`)
		createSyncedTable(t, pool, "public.child", tradingChannel, "statement",
			`CREATE TABLE public.child (
			   parent_id int DEFAULT 2 CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE SET DEFAULT DEFERRABLE INITIALLY IMMEDIATE,
			   line_no int NOT NULL,
			   qty int NOT NULL,
			   PRIMARY KEY (parent_id, line_no)
			 )`, "parent_id", "line_no")
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1), (2)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (1, 10, 5)`)
		clearCapture(t, pool)

		_, err := pool.Exec(ctx, `UPDATE public.parent SET id = 3 WHERE id = 1`)
		if err == nil || !strings.Contains(err.Error(), "primary key of public.child cannot change in statement mode") {
			t.Fatalf("parent key update err = %v, want statement-mode primary key exception", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.parent WHERE id = 1`); n != 1 {
			t.Errorf("parent row count after rollback = %d, want 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE parent_id = 1 AND line_no = 10`); n != 1 {
			t.Errorf("child row count after rollback = %d, want 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
			t.Errorf("hs_outbox rows after rollback = %d, want 0", n)
		}
	})

	t.Run("on delete set null on child primary key fails not null", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		ctx := context.Background()
		mustExec(t, pool, `CREATE TABLE public.parent (id int PRIMARY KEY)`)
		createSyncedTable(t, pool, "public.child", tradingChannel, "statement",
			`CREATE TABLE public.child (
			   parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON DELETE SET NULL DEFERRABLE INITIALLY IMMEDIATE,
			   line_no int NOT NULL,
			   qty int NOT NULL,
			   PRIMARY KEY (parent_id, line_no)
			 )`, "parent_id", "line_no")
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (1, 10, 5)`)
		clearCapture(t, pool)

		_, err := pool.Exec(ctx, `DELETE FROM public.parent WHERE id = 1`)
		if err == nil || !strings.Contains(err.Error(), "violates not-null constraint") {
			t.Fatalf("parent delete err = %v, want not-null violation", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.parent WHERE id = 1`); n != 1 {
			t.Errorf("parent row count after rollback = %d, want 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE parent_id = 1 AND line_no = 10`); n != 1 {
			t.Errorf("child row count after rollback = %d, want 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
			t.Errorf("hs_outbox rows after rollback = %d, want 0", n)
		}
	})

	t.Run("on delete set default on child primary key raises statement-mode guard", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		ctx := context.Background()
		mustExec(t, pool, `CREATE TABLE public.parent (id int PRIMARY KEY)`)
		createSyncedTable(t, pool, "public.child", tradingChannel, "statement",
			`CREATE TABLE public.child (
			   parent_id int DEFAULT 2 CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON DELETE SET DEFAULT DEFERRABLE INITIALLY IMMEDIATE,
			   line_no int NOT NULL,
			   qty int NOT NULL,
			   PRIMARY KEY (parent_id, line_no)
			 )`, "parent_id", "line_no")
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1), (2)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (1, 10, 5)`)
		clearCapture(t, pool)

		_, err := pool.Exec(ctx, `DELETE FROM public.parent WHERE id = 1`)
		if err == nil || !strings.Contains(err.Error(), "primary key of public.child cannot change in statement mode") {
			t.Fatalf("parent delete err = %v, want statement-mode primary key exception", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.parent WHERE id = 1`); n != 1 {
			t.Errorf("parent row count after rollback = %d, want 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE parent_id = 1 AND line_no = 10`); n != 1 {
			t.Errorf("child row count after rollback = %d, want 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
			t.Errorf("hs_outbox rows after rollback = %d, want 0", n)
		}
	})

	t.Run("on update set default outside primary key is captured as an update", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		ctx := context.Background()
		mustExec(t, pool, `CREATE TABLE public.parent (id int PRIMARY KEY)`)
		createSyncedTable(t, pool, "public.child", tradingChannel, "statement",
			`CREATE TABLE public.child (
			   id int PRIMARY KEY,
			   parent_id int DEFAULT 2 CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE SET DEFAULT DEFERRABLE INITIALLY IMMEDIATE,
			   qty int NOT NULL
			 )`, "id")
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1), (2)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (10, 1, 5)`)
		clearCapture(t, pool)

		if _, err := pool.Exec(ctx, `UPDATE public.parent SET id = 3 WHERE id = 1`); err != nil {
			t.Fatalf("parent key update with non-key set default: %v", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE id = 10 AND parent_id = 2 AND qty = 5`); n != 1 {
			t.Fatalf("child with parent_id 2 = %d, want 1", n)
		}
		rows := captureOutboxRows(t, pool, "public.child")
		if len(rows) != 1 || rows[0].Op != "U" {
			t.Fatalf("captured rows = %+v, want one update", rows)
		}
		if got := canonJSON(t, rows[0].PK); got != `{"id":10}` {
			t.Errorf("captured pk = %s, want unchanged key", got)
		}
		if got := canonJSON(t, rows[0].RowData); got != `{"id":10,"parent_id":2,"qty":5}` {
			t.Errorf("captured row_data = %s, want parent_id 2", got)
		}
	})

	t.Run("on update set null outside primary key is captured as an update", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		ctx := context.Background()
		mustExec(t, pool, `CREATE TABLE public.parent (id int PRIMARY KEY)`)
		createSyncedTable(t, pool, "public.child", tradingChannel, "statement",
			`CREATE TABLE public.child (
			   id int PRIMARY KEY,
			   parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON UPDATE SET NULL DEFERRABLE INITIALLY IMMEDIATE,
			   qty int NOT NULL
			 )`, "id")
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (10, 1, 5)`)
		clearCapture(t, pool)

		if _, err := pool.Exec(ctx, `UPDATE public.parent SET id = 2 WHERE id = 1`); err != nil {
			t.Fatalf("parent key update with non-key set null: %v", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE id = 10 AND parent_id IS NULL`); n != 1 {
			t.Fatalf("child with null parent_id = %d, want 1", n)
		}
		rows := captureOutboxRows(t, pool, "public.child")
		if len(rows) != 1 || rows[0].Op != "U" {
			t.Fatalf("captured rows = %+v, want one update", rows)
		}
		if got := canonJSON(t, rows[0].PK); got != `{"id":10}` {
			t.Errorf("captured pk = %s, want unchanged key", got)
		}
		if got := canonJSON(t, rows[0].RowData); got != `{"id":10,"parent_id":null,"qty":5}` {
			t.Errorf("captured row_data = %s, want null parent_id", got)
		}
	})

	t.Run("on delete set null outside primary key is captured as an update", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		ctx := context.Background()
		mustExec(t, pool, `CREATE TABLE public.parent (id int PRIMARY KEY)`)
		createSyncedTable(t, pool, "public.child", tradingChannel, "statement",
			`CREATE TABLE public.child (
			   id int PRIMARY KEY,
			   parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON DELETE SET NULL DEFERRABLE INITIALLY IMMEDIATE,
			   qty int NOT NULL
			 )`, "id")
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (10, 1, 5)`)
		clearCapture(t, pool)

		if _, err := pool.Exec(ctx, `DELETE FROM public.parent WHERE id = 1`); err != nil {
			t.Fatalf("parent delete with non-key set null: %v", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE id = 10 AND parent_id IS NULL`); n != 1 {
			t.Fatalf("child with null parent_id = %d, want 1", n)
		}
		rows := captureOutboxRows(t, pool, "public.child")
		if len(rows) != 1 || rows[0].Op != "U" {
			t.Fatalf("captured rows = %+v, want one update", rows)
		}
		if got := canonJSON(t, rows[0].PK); got != `{"id":10}` {
			t.Errorf("captured pk = %s, want unchanged key", got)
		}
		if got := canonJSON(t, rows[0].RowData); got != `{"id":10,"parent_id":null,"qty":5}` {
			t.Errorf("captured row_data = %s, want null parent_id", got)
		}
	})

	t.Run("on delete set default outside primary key is captured as an update", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		ctx := context.Background()
		mustExec(t, pool, `CREATE TABLE public.parent (id int PRIMARY KEY)`)
		createSyncedTable(t, pool, "public.child", tradingChannel, "statement",
			`CREATE TABLE public.child (
			   id int PRIMARY KEY,
			   parent_id int DEFAULT 2 CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON DELETE SET DEFAULT DEFERRABLE INITIALLY IMMEDIATE,
			   qty int NOT NULL
			 )`, "id")
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1), (2)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (10, 1, 5)`)
		clearCapture(t, pool)

		if _, err := pool.Exec(ctx, `DELETE FROM public.parent WHERE id = 1`); err != nil {
			t.Fatalf("parent delete with non-key set default: %v", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE id = 10 AND parent_id = 2`); n != 1 {
			t.Fatalf("child with parent_id 2 = %d, want 1", n)
		}
		rows := captureOutboxRows(t, pool, "public.child")
		if len(rows) != 1 || rows[0].Op != "U" {
			t.Fatalf("captured rows = %+v, want one update", rows)
		}
		if got := canonJSON(t, rows[0].PK); got != `{"id":10}` {
			t.Errorf("captured pk = %s, want unchanged key", got)
		}
		if got := canonJSON(t, rows[0].RowData); got != `{"id":10,"parent_id":2,"qty":5}` {
			t.Errorf("captured row_data = %s, want parent_id 2", got)
		}
	})

	t.Run("on delete cascade on child primary key captures deletes", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		ctx := context.Background()
		mustExec(t, pool, `CREATE TABLE public.parent (id int PRIMARY KEY)`)
		createSyncedTable(t, pool, "public.child", tradingChannel, "statement",
			`CREATE TABLE public.child (
			   parent_id int CONSTRAINT child_parent_fk REFERENCES public.parent(id) ON DELETE CASCADE DEFERRABLE INITIALLY IMMEDIATE,
			   line_no int NOT NULL,
			   qty int NOT NULL,
			   PRIMARY KEY (parent_id, line_no)
			 )`, "parent_id", "line_no")
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (1, 10, 5)`)
		clearCapture(t, pool)

		if _, err := pool.Exec(ctx, `DELETE FROM public.parent WHERE id = 1`); err != nil {
			t.Fatalf("parent delete with cascade: %v", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child`); n != 0 {
			t.Fatalf("child rows after cascade = %d, want 0", n)
		}
		rows := captureOutboxRows(t, pool, "public.child")
		if len(rows) != 1 || rows[0].Op != "D" {
			t.Fatalf("captured rows = %+v, want one delete", rows)
		}
		if got := canonJSON(t, rows[0].PK); got != `{"line_no":10,"parent_id":1}` {
			t.Errorf("captured pk = %s, want deleted key", got)
		}
		if got := canonJSON(t, rows[0].RowData); got != `{"line_no":10,"parent_id":1,"qty":5}` {
			t.Errorf("captured row_data = %s, want deleted row", got)
		}
	})

	t.Run("on delete set null column list excluding primary key is captured as an update", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		if v := queryInt(t, pool, `SELECT current_setting('server_version_num')::int`); v < 150000 {
			t.Skipf("requires PostgreSQL 15 for SET NULL column lists, got server_version_num %d", v)
		}
		ctx := context.Background()
		mustExec(t, pool, `CREATE TABLE public.parent (id1 int, id2 int, PRIMARY KEY (id1, id2))`)
		createSyncedTable(t, pool, "public.child", tradingChannel, "statement",
			`CREATE TABLE public.child (
			   k int NOT NULL,
			   id1 int,
			   id2 int NOT NULL,
			   qty int NOT NULL,
			   CONSTRAINT child_parent_fk FOREIGN KEY (id1, id2) REFERENCES public.parent(id1, id2) ON DELETE SET NULL (id1) DEFERRABLE INITIALLY IMMEDIATE,
			   PRIMARY KEY (k, id2)
			 )`, "k", "id2")
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1, 2)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (10, 1, 2, 5)`)
		clearCapture(t, pool)

		if _, err := pool.Exec(ctx, `DELETE FROM public.parent WHERE id1 = 1 AND id2 = 2`); err != nil {
			t.Fatalf("parent delete with column-list set null: %v", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE k = 10 AND id1 IS NULL AND id2 = 2`); n != 1 {
			t.Fatalf("child with null id1 = %d, want 1", n)
		}
		rows := captureOutboxRows(t, pool, "public.child")
		if len(rows) != 1 || rows[0].Op != "U" {
			t.Fatalf("captured rows = %+v, want one update", rows)
		}
		if got := canonJSON(t, rows[0].PK); got != `{"id2":2,"k":10}` {
			t.Errorf("captured pk = %s, want unchanged key", got)
		}
		if got := canonJSON(t, rows[0].RowData); got != `{"id1":null,"id2":2,"k":10,"qty":5}` {
			t.Errorf("captured row_data = %s, want null id1", got)
		}
	})

	t.Run("on delete set null column list including primary key fails not null", func(t *testing.T) {
		pool := testutil.NewMigratedDB(t, testNodeID)
		if v := queryInt(t, pool, `SELECT current_setting('server_version_num')::int`); v < 150000 {
			t.Skipf("requires PostgreSQL 15 for SET NULL column lists, got server_version_num %d", v)
		}
		ctx := context.Background()
		mustExec(t, pool, `CREATE TABLE public.parent (id1 int, id2 int, PRIMARY KEY (id1, id2))`)
		createSyncedTable(t, pool, "public.child", tradingChannel, "statement",
			`CREATE TABLE public.child (
			   k int NOT NULL,
			   id1 int NOT NULL,
			   id2 int NOT NULL,
			   qty int NOT NULL,
			   CONSTRAINT child_parent_fk FOREIGN KEY (id1, id2) REFERENCES public.parent(id1, id2) ON DELETE SET NULL (id2) DEFERRABLE INITIALLY IMMEDIATE,
			   PRIMARY KEY (k, id2)
			 )`, "k", "id2")
		mustExec(t, pool, `INSERT INTO public.parent VALUES (1, 2)`)
		mustExec(t, pool, `INSERT INTO public.child VALUES (10, 1, 2, 5)`)
		clearCapture(t, pool)

		_, err := pool.Exec(ctx, `DELETE FROM public.parent WHERE id1 = 1 AND id2 = 2`)
		if err == nil || !strings.Contains(err.Error(), "violates not-null constraint") {
			t.Fatalf("parent delete err = %v, want not-null violation", err)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.parent WHERE id1 = 1 AND id2 = 2`); n != 1 {
			t.Errorf("parent row count after rollback = %d, want 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM public.child WHERE k = 10 AND id2 = 2`); n != 1 {
			t.Errorf("child row count after rollback = %d, want 1", n)
		}
		if n := queryInt(t, pool, `SELECT count(*) FROM hs_outbox`); n != 0 {
			t.Errorf("hs_outbox rows after rollback = %d, want 0", n)
		}
	})
}
